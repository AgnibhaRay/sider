package server

import (
	"sync"
	"sync/atomic"
	"time"
)

// operationEvent is one entry of the live command stream. It never carries
// values or tokens; key names are why the stream requires authentication.
type operationEvent struct {
	Timestamp   int64  `json:"timestamp"`
	ClientAddr  string `json:"client_addr"`
	Command     string `json:"command"`
	Key         string `json:"key,omitempty"`
	LatencyUs   int64  `json:"latency_us"`
	Status      string `json:"status"`
	StorageTier string `json:"storage_tier,omitempty"`
}

// eventHub copies command events to the viewers of the monitoring endpoints. A
// viewer that is too slow misses events.
type eventHub struct {
	viewers atomic.Int64
	mu      sync.RWMutex
	feeds   map[chan operationEvent]struct{}
}

func newEventHub() *eventHub { return &eventHub{feeds: make(map[chan operationEvent]struct{})} }

func (h *eventHub) watch() (feed chan operationEvent, stop func()) {
	feed = make(chan operationEvent, 128)
	h.mu.Lock()
	h.feeds[feed] = struct{}{}
	h.mu.Unlock()
	h.viewers.Add(1)
	return feed, func() {
		h.viewers.Add(-1)
		h.mu.Lock()
		delete(h.feeds, feed)
		h.mu.Unlock()
	}
}

func (h *eventHub) broadcast(e operationEvent) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for feed := range h.feeds {
		select {
		case feed <- e:
		default:
		}
	}
}

// observe records a finished command in the metrics and the event stream.
func (s *Server) observe(cmd, addr, key, status, tier string, took time.Duration) {
	cmd = s.stats.label(cmd)
	s.stats.record(cmd, status[0] == 'E', took)
	if s.hub.viewers.Load() > 0 {
		s.hub.broadcast(operationEvent{
			Timestamp: time.Now().UnixMilli(), ClientAddr: addr, Command: cmd, Key: key,
			LatencyUs: took.Microseconds(), Status: status, StorageTier: tier,
		})
	}
}
