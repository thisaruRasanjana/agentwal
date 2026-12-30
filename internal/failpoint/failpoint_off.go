//go:build !failpoints

package failpoint

// ExitCode is the hard-exit status used when a failpoint fires.
const ExitCode = 137

// Enabled always reports false in normal builds without -tags failpoints.
func Enabled() bool { return false }

// Hit is a zero-cost no-op in normal builds.
func Hit(string) {}

// HitFunc is a zero-cost no-op in normal builds.
func HitFunc(string, func()) {}

// SetPendingEvent is a zero-cost no-op in normal builds.
func SetPendingEvent(string) {}

// PendingEvent always returns "" in normal builds.
func PendingEvent() string { return "" }
