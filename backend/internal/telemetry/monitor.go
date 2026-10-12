// Package telemetry uses portable Go runtime signals. Scheduler delay is a
// saturation proxy, not a measurement of operating-system CPU utilization.
package telemetry

import (
	"context"
	"runtime"
	"self-healing-cluster/backend/internal/consensus"
	"sync"
	"time"
)

type Config struct {
	Enabled     bool
	Interval    time.Duration
	MaxHeap     uint64
	MaxDelay    time.Duration
	Consecutive int
	Cooldown    time.Duration
}
type Metrics struct {
	HeapBytes         uint64  `json:"heap_bytes"`
	SchedulerDelayMS  float64 `json:"scheduler_delay_ms"`
	Goroutines        int     `json:"goroutines"`
	Degraded          bool    `json:"degraded"`
	Forced            bool    `json:"forced"`
	SelfHealing       bool    `json:"self_healing"`
	TransferAttempts  uint64  `json:"transfer_attempts"`
	TransferSuccesses uint64  `json:"transfer_successes"`
	LastTransferError string  `json:"last_transfer_error,omitempty"`
}
type Monitor struct {
	mu      sync.Mutex
	cfg     Config
	node    *consensus.Node
	metrics Metrics
	forced  bool
}

func New(n *consensus.Node, c Config) *Monitor {
	if c.Interval <= 0 {
		c.Interval = 250 * time.Millisecond
	}
	if c.MaxHeap == 0 {
		c.MaxHeap = 256 << 20
	}
	if c.MaxDelay <= 0 {
		c.MaxDelay = 150 * time.Millisecond
	}
	if c.Consecutive <= 0 {
		c.Consecutive = 3
	}
	if c.Cooldown <= 0 {
		c.Cooldown = 10 * time.Second
	}
	return &Monitor{node: n, cfg: c, metrics: Metrics{SelfHealing: c.Enabled}}
}
func (m *Monitor) Force(degraded bool) { m.mu.Lock(); m.forced = degraded; m.mu.Unlock() }
func (m *Monitor) Snapshot() Metrics   { m.mu.Lock(); defer m.mu.Unlock(); return m.metrics }
func (m *Monitor) Run(ctx context.Context) {
	ticker := time.NewTicker(m.cfg.Interval)
	defer ticker.Stop()
	last := time.Now()
	bad := 0
	good := 0
	var lastAttempt time.Time
	var wg sync.WaitGroup
	defer wg.Wait()
	active := make(chan struct{}, 1)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			delay := max(time.Duration(0), now.Sub(last)-m.cfg.Interval)
			last = now
			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)
			m.mu.Lock()
			raw := m.forced || mem.HeapAlloc > m.cfg.MaxHeap || delay > m.cfg.MaxDelay
			if raw {
				bad++
				good = 0
			} else {
				good++
				bad = 0
			}
			if bad >= m.cfg.Consecutive {
				m.metrics.Degraded = true
			}
			if good >= m.cfg.Consecutive {
				m.metrics.Degraded = false
			}
			m.metrics.HeapBytes = mem.HeapAlloc
			m.metrics.SchedulerDelayMS = float64(delay) / float64(time.Millisecond)
			m.metrics.Goroutines = runtime.NumGoroutine()
			m.metrics.Forced = m.forced
			degraded := m.metrics.Degraded
			m.mu.Unlock()
			m.node.SetHealthy(!degraded)
			if !m.cfg.Enabled || !degraded || m.node.Status().Role != "leader" || now.Sub(lastAttempt) < m.cfg.Cooldown {
				continue
			}
			select {
			case active <- struct{}{}:
			default:
				continue
			}
			lastAttempt = now
			m.mu.Lock()
			m.metrics.TransferAttempts++
			m.mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-active }()
				call, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				err := m.node.Transfer(call, "")
				m.mu.Lock()
				defer m.mu.Unlock()
				if err != nil {
					m.metrics.LastTransferError = err.Error()
				} else {
					m.metrics.TransferSuccesses++
					m.metrics.LastTransferError = ""
				}
			}()
		}
	}
}
