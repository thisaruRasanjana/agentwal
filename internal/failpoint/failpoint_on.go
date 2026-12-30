//go:build failpoints

package failpoint

import (
	"os"
	"strconv"
	"sync"
)

// ExitCode is the hard-exit status used when a failpoint fires.
const ExitCode = 137

var (
	mu           sync.Mutex
	hitCounts    = make(map[string]int)
	pendingEvent string
)

// Enabled reports true when compiled with -tags failpoints.
func Enabled() bool { return true }

// SetPendingEvent labels the next WAL write so filelog can trigger
// event-specific before-sync failpoints without changing sync policy.
func SetPendingEvent(label string) {
	mu.Lock()
	pendingEvent = label
	mu.Unlock()
}

// PendingEvent returns the current pending WAL event label.
func PendingEvent() string {
	mu.Lock()
	defer mu.Unlock()
	return pendingEvent
}

// Hit exits the process immediately with ExitCode when AGENTWAL_FAILPOINT
// matches name (and the hit count matches AGENTWAL_FAILPOINT_HIT, default 1).
func Hit(name string) {
	if shouldFire(name) {
		os.Exit(ExitCode)
	}
}

// HitFunc invokes fn and exits immediately with ExitCode when AGENTWAL_FAILPOINT
// matches name (and the hit count matches AGENTWAL_FAILPOINT_HIT, default 1).
func HitFunc(name string, fn func()) {
	if shouldFire(name) {
		if fn != nil {
			fn()
		}
		os.Exit(ExitCode)
	}
}

func shouldFire(name string) bool {
	target := os.Getenv("AGENTWAL_FAILPOINT")
	if target == "" || target != name {
		return false
	}
	wantHit := 1
	if s := os.Getenv("AGENTWAL_FAILPOINT_HIT"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			wantHit = n
		}
	}
	mu.Lock()
	defer mu.Unlock()
	hitCounts[name]++
	return hitCounts[name] == wantHit
}
