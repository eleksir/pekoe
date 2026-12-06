package logger

import (
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// Regression test for B3: the global logger is swapped by SetOutput/Reopen
// (log rotation runs on the signal goroutine) while connection goroutines log
// concurrently. Every log call must read the logger under the read lock, so
// this test is clean under -race.
func TestReopenRaceWithLogging(t *testing.T) {
	path := filepath.Join(t.TempDir(), "race.log")
	if err := SetOutput(path); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { // logging goroutines, like live connections
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				Info("event=race i=1")
				Warn("event=race i=2")
			}
		}
	}()
	go func() { // signal-handler-like goroutine rotating the log
		defer wg.Done()
		for i := 0; i < 500; i++ {
			select {
			case <-stop:
				return
			default:
				_ = Reopen()
			}
		}
	}()

	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()
	_ = SetOutput("") // back to stdout
}
