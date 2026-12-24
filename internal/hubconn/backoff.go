package hubconn

import "time"

// ReconnectBackoff is how long to wait before the attempt numbered
// attempt, for a drop the server did not schedule. It rises so a hub that
// is gone for hours is not dialled every second, and it stops rising so a
// hub that comes back after those hours is found within a minute rather
// than at the end of an ever-doubling wait.
func ReconnectBackoff(attempt int) time.Duration {
	steps := []time.Duration{2 * time.Second, 5 * time.Second, 15 * time.Second, 30 * time.Second}
	if attempt < 1 {
		attempt = 1
	}
	if attempt > len(steps) {
		return time.Minute
	}
	return steps[attempt-1]
}
