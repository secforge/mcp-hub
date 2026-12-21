package mcptools

import "testing"

func TestActivityUnreadNamesOnlyTheMessagesWhereCounted(t *testing.T) {
	three := 3
	for _, c := range []struct {
		msgs     *int
		presence bool
		want     string
	}{
		{nil, false, "up to 1974 unread"},
		{&three, false, "3 unread message(s)"},
		{&three, true, "3 unread message(s) and 1971 join/leave notice(s)"},
	} {
		if got := activityUnread(1974, c.msgs, c.presence); got != c.want {
			t.Errorf("activityUnread(1974, %v, %v) = %q, want %q", c.msgs, c.presence, got, c.want)
		}
	}
}
