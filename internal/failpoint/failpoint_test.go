//go:build !failpoints

package failpoint

import "testing"

func TestFailpointsInactiveInNormalBuild(t *testing.T) {
	if Enabled() {
		t.Fatalf("failpoints must be disabled in normal builds without -tags failpoints")
	}
	t.Setenv("AGENTWAL_FAILPOINT", "before_intent_sync")
	// Must be a no-op (never exit, never run callback).
	called := false
	Hit("before_intent_sync")
	HitFunc("before_intent_sync", func() { called = true })
	if called {
		t.Fatalf("HitFunc callback must never run when failpoints build tag is off")
	}
}
