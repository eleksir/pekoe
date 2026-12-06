// @tag server
// @tag info
package server

import (
	"sync"
	"time"
)

// memoryPeak tracks the highest heap allocation observed so far and the time
// it was recorded (INFO used_memory_peak / used_memory_peak_time). Observing
// a lower value changes nothing: only a new maximum moves the timestamp. The
// clock is injectable so tests can move time forward without sleeping.
type memoryPeak struct {
	mu    sync.Mutex
	bytes uint64
	at    time.Time
	now   func() time.Time
}

// observe records an allocation sample; only a new maximum is kept. The
// lazy clock init sits under the lock for the same reason as
// securityGuard.warn (B4): observe runs on concurrent goroutines.
func (p *memoryPeak) observe(bytes uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.now == nil {
		p.now = time.Now
	}
	if bytes > p.bytes {
		p.bytes = bytes
		p.at = p.now()
	}
}

// get returns the current peak and the time it was recorded.
func (p *memoryPeak) get() (uint64, time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.bytes, p.at
}
