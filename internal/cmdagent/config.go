// Package cmdagent is an agent without a model: it holds an agent
// connection, matches each arriving message against fixed rules, runs the
// matching rule's commands and sends their output back to the sender.
package cmdagent

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/secforge/mcp-hub/internal/hubenc"
)

const (
	defaultTimeout = 30 * time.Second
	maxTimeout     = time.Hour
	// anySender in a rule's senders allows everyone in the conversation.
	anySender = "*"
)

// Config is what serve runs from.
type Config struct {
	// Link is the agent link, credential included.
	Link string
	// Name is the display name the agent connects under.
	Name string
	// Project is the working directory the agent's identity belongs to,
	// and the default directory of its commands.
	Project string
	// KeyFiles are tried in order on each encrypted conversation.
	KeyFiles []string
	// EncryptedOnly leaves conversations that are not encrypted unserved:
	// in those the server can write in anyone's name.
	EncryptedOnly bool
	Rules         []Rule
}

// Rule runs Commands for a message that matches and comes from an allowed
// sender.
type Rule struct {
	Name string
	// Match is a regular expression the whole message must match.
	Match string
	// Senders are peer ids, or exactly anySender.
	Senders []string
	// Commands are steps run in order, each a program and its arguments.
	Commands [][]string
	Dir      string
	// Timeout covers all steps together.
	Timeout time.Duration
	// Markdown says the commands' output is markdown.
	Markdown bool

	re *regexp.Regexp
}

// Match is a rule that applies to a message, with the message's text put
// into the steps' arguments.
type Match struct {
	Rule  *Rule
	Steps [][]string
}

type configFile struct {
	Link          string     `json:"link"`
	Name          string     `json:"name"`
	Project       string     `json:"project"`
	KeyFiles      []string   `json:"keyFiles"`
	EncryptedOnly bool       `json:"encryptedOnly"`
	Rules         []ruleFile `json:"rules"`
}

type ruleFile struct {
	Name     string     `json:"name"`
	Match    string     `json:"match"`
	Senders  []string   `json:"senders"`
	Commands [][]string `json:"commands"`
	Dir      string     `json:"dir"`
	Timeout  string     `json:"timeout"`
	Format   string     `json:"format"`
}

// Load reads and checks a config file. The file holds the agent link, a
// credential, so one that group or others can access is refused.
func Load(path string) (*Config, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("reading the config: %w", err)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("the config %s holds the agent link and is accessible to others (mode %v); "+
			"restrict it to its owner (chmod 600)", path, fi.Mode().Perm())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading the config: %w", err)
	}
	cfg, err := parse(raw)
	if err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return cfg, nil
}

func parse(raw []byte) (*Config, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var f configFile
	if err := dec.Decode(&f); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("there is more data after the config object")
	}
	if address, credential, _ := strings.Cut(f.Link, "#"); address == "" || credential == "" {
		return nil, errors.New("link must be the agent link exactly as it was issued, including the part after #")
	}
	if !filepath.IsAbs(f.Project) {
		return nil, errors.New("project must be an absolute path")
	}
	for _, k := range f.KeyFiles {
		if _, err := hubenc.ReadKeyFile(k); err != nil {
			return nil, fmt.Errorf("keyFiles: %s: %w", k, err)
		}
	}
	if f.EncryptedOnly && len(f.KeyFiles) == 0 {
		return nil, errors.New("encryptedOnly without keyFiles would serve nothing")
	}
	if len(f.Rules) == 0 {
		return nil, errors.New("rules is empty, so there is nothing to serve")
	}
	cfg := &Config{Link: f.Link, Name: f.Name, Project: f.Project, KeyFiles: f.KeyFiles, EncryptedOnly: f.EncryptedOnly}
	names := map[string]bool{}
	for i, rf := range f.Rules {
		if strings.TrimSpace(rf.Name) == "" {
			return nil, fmt.Errorf("rule %d has no name", i+1)
		}
		if names[rf.Name] {
			return nil, fmt.Errorf("two rules are named %q", rf.Name)
		}
		names[rf.Name] = true
		r, err := rf.rule(f.Project)
		if err != nil {
			return nil, fmt.Errorf("rule %q: %w", rf.Name, err)
		}
		cfg.Rules = append(cfg.Rules, r)
	}
	return cfg, nil
}

func (rf ruleFile) rule(project string) (Rule, error) {
	r := Rule{Name: rf.Name, Match: rf.Match, Senders: rf.Senders, Commands: rf.Commands,
		Dir: project, Timeout: defaultTimeout}
	if rf.Match == "" {
		return r, errors.New("match is empty")
	}
	// Compiled alone first: an expression with unbalanced parentheses
	// could otherwise close the group that ties it to the whole message.
	if _, err := regexp.Compile(rf.Match); err != nil {
		return r, fmt.Errorf("match: %w", err)
	}
	re, err := regexp.Compile(`\A(?:` + rf.Match + `)\z`)
	if err != nil {
		return r, fmt.Errorf("match: %w", err)
	}
	r.re = re

	if len(rf.Senders) == 0 {
		return r, errors.New(`senders is missing: list the peer ids that may use this rule, or ["*"] for everyone`)
	}
	if slices.Contains(rf.Senders, anySender) {
		if len(rf.Senders) > 1 {
			return r, errors.New(`senders: "*" already allows everyone and cannot be combined with peer ids`)
		}
	} else {
		for _, id := range rf.Senders {
			if id == "" || strings.ContainsFunc(id, unicode.IsSpace) {
				return r, fmt.Errorf("senders: %q is not a peer id", id)
			}
		}
	}

	if len(rf.Commands) == 0 {
		return r, errors.New("commands is empty")
	}
	for i, step := range rf.Commands {
		if len(step) == 0 || step[0] == "" {
			return r, fmt.Errorf("commands: step %d names no program", i+1)
		}
		if placeholder.MatchString(step[0]) {
			return r, fmt.Errorf("commands: step %d takes its program from the message", i+1)
		}
		for _, arg := range step[1:] {
			for _, p := range placeholder.FindAllString(arg, -1) {
				if n, err := groupNumber(p); err != nil || n > re.NumSubexp() {
					return r, fmt.Errorf("commands: step %d uses %s, but match has %d group(s)", i+1, p, re.NumSubexp())
				}
			}
		}
	}

	if rf.Dir != "" {
		if !filepath.IsAbs(rf.Dir) {
			return r, errors.New("dir must be an absolute path")
		}
		r.Dir = rf.Dir
	}
	if rf.Timeout != "" {
		d, err := time.ParseDuration(rf.Timeout)
		if err != nil {
			return r, fmt.Errorf("timeout: %w", err)
		}
		if d <= 0 || d > maxTimeout {
			return r, fmt.Errorf("timeout must be more than 0 and at most %v", maxTimeout)
		}
		r.Timeout = d
	}
	switch rf.Format {
	case "", "text":
	case "markdown":
		r.Markdown = true
	default:
		return r, fmt.Errorf("format must be \"text\" or \"markdown\", not %q", rf.Format)
	}
	return r, nil
}

// placeholder is {0} for the whole message and {1}… for the match's groups.
var placeholder = regexp.MustCompile(`\{[0-9]+\}`)

func groupNumber(p string) (int, error) { return strconv.Atoi(p[1 : len(p)-1]) }

// Find returns the first rule that matches text and allows sender. denied
// names a rule whose expression matched when none of the matching rules
// allows the sender.
func (c *Config) Find(text, sender string) (m *Match, denied string) {
	text = strings.TrimSpace(text)
	for i := range c.Rules {
		r := &c.Rules[i]
		groups := r.re.FindStringSubmatch(text)
		if groups == nil {
			continue
		}
		if !r.allows(sender) {
			if denied == "" {
				denied = r.Name
			}
			continue
		}
		return &Match{Rule: r, Steps: r.steps(groups)}, ""
	}
	return nil, denied
}

func (r *Rule) allows(sender string) bool {
	return sender != "" && (r.Senders[0] == anySender || slices.Contains(r.Senders, sender))
}

func (r *Rule) steps(groups []string) [][]string {
	out := make([][]string, len(r.Commands))
	for i, step := range r.Commands {
		out[i] = make([]string, len(step))
		for j, arg := range step {
			out[i][j] = placeholder.ReplaceAllStringFunc(arg, func(p string) string {
				n, _ := groupNumber(p)
				return groups[n]
			})
		}
	}
	return out
}
