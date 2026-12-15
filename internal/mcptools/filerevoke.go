package mcptools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/connstore"
)

// uploadRecord is what revokes a reusable file this client uploaded: its
// address and upload token. Kept on disk, owner-only, so a revoke works
// after a restart too.
type uploadRecord struct {
	URL       string `json:"url"`
	Token     string `json:"token"`
	ExpiresAt string `json:"expiresAt,omitempty"`
}

func uploadsDir() string { return filepath.Join(connstore.Dir(), "uploads") }

// saveUploadToken keeps a reusable file's upload token, and drops the
// records of files whose storage time has ended.
func saveUploadToken(fileID string, target *url.URL, token, expiresAt string) error {
	if !validFileID(fileID) {
		return errors.New("the server named a file id that cannot be a file name")
	}
	d := uploadsDir()
	if err := os.MkdirAll(d, 0o700); err != nil {
		return err
	}
	tidyUploadRecords(d, time.Now())
	raw, err := json.Marshal(uploadRecord{URL: target.String(), Token: token, ExpiresAt: expiresAt})
	if err != nil {
		return err
	}
	path := filepath.Join(d, fileID+".json")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func tidyUploadRecords(d string, now time.Time) {
	entries, err := os.ReadDir(d)
	if err != nil {
		return
	}
	for _, e := range entries {
		path := filepath.Join(d, e.Name())
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var r uploadRecord
		if json.Unmarshal(raw, &r) != nil {
			continue
		}
		if t, err := time.Parse(time.RFC3339, r.ExpiresAt); err == nil && now.After(t) {
			os.Remove(path)
		}
	}
}

func fileRevokeTool() mcp.Tool {
	return mcp.NewTool("hub_file_revoke",
		mcp.WithDescription("Delete a REUSABLE file this client uploaded (hub_file_upload with "+
			"reusable: true) before its storage time ends, so its link stops working for everyone. "+
			"Only the client that uploaded it can: it holds the upload token this needs"),
		mcp.WithString("link", mcp.Required(), mcp.Description(
			"The file's link, as hub_file_upload gave it")),
	)
}

func (h *Hub) handleFileRevoke(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	raw, err := req.RequireString("link")
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	fl, err := parseFileLink(raw)
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	path := filepath.Join(uploadsDir(), fl.fileID+".json")
	rec, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return mcp.NewToolResultError("nothing was revoked: this client holds no upload token for that " +
			"file. Only the client that uploaded a reusable file can revoke it, and only until its " +
			"storage time ends."), nil
	} else if err != nil {
		return mcp.NewToolResultError("nothing was revoked: " + err.Error()), nil
	}
	var r uploadRecord
	if err := json.Unmarshal(rec, &r); err != nil {
		return mcp.NewToolResultError("nothing was revoked: the stored upload token is unreadable"), nil
	}
	target, err := url.Parse(r.URL)
	if err != nil || !strings.EqualFold(target.Host, fl.base.Host) {
		return mcp.NewToolResultError("nothing was revoked: the stored upload address does not match the link"), nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	dreq, err := http.NewRequestWithContext(ctx, http.MethodDelete, target.String(), nil)
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	dreq.Header.Set("Authorization", "Bearer "+r.Token)
	resp, err := fileHTTP.Do(dreq)
	if err != nil {
		return mcp.NewToolResultError("the revoke could not be sent: " + err.Error()), nil
	}
	resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNoContent:
		os.Remove(path)
		return mcp.NewToolResultText("The server deleted the file; its link no longer works."), nil
	case http.StatusNotFound:
		os.Remove(path)
		return mcp.NewToolResultText("The server holds no such file any more: its storage time ended " +
			"or it was revoked already. The link no longer works."), nil
	}
	return mcp.NewToolResultError(fmt.Sprintf("the server answered %d; the file is not known to be "+
		"deleted", resp.StatusCode)), nil
}
