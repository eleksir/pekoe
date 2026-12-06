package server

import (
	"sync"
	"testing"
)

// Regression test for B4: securityGuard.now is initialized lazily on the
// first warn, which runs on live connection goroutines — the init must sit
// under the guard's mutex so two concurrent first calls cannot race.
func TestSecurityGuardConcurrentFirstWarn(t *testing.T) {
	g := &securityGuard{} // production Server never seeds now before goroutines start
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.warn("127.0.0.1:1234")
		}()
	}
	wg.Wait()
}
