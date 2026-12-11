// Package health decides whether this node should receive traffic and whether
// a restart could repair it.
//
// Every check looks at this node only. A signal that peers share, such as the
// upstream being down or another member being unhealthy, would fail on every
// replica at once and take the whole gateway out of rotation.
package health

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/tigrisdata/tag/metrics"
)

const (
	probeInterval = 10 * time.Second

	// A probe that has not returned by then counts as failed. A dead device can
	// hold a write forever instead of returning an error.
	probeTimeout = 5 * time.Second

	// readyFailures failed checks in a row take the node out of rotation. A
	// probe that is still out fails every check until it returns.
	readyFailures = 3

	// liveFailureWindow is how long probes must keep failing before the node
	// asks for a restart. It is long enough to ride out a busy disk.
	liveFailureWindow = 5 * time.Minute

	probeFileName = ".tag-health-probe"
)

var (
	// ErrRingNotActive means this node is not an active member of the cache
	// ring, so peers do not route its share of keys to it.
	ErrRingNotActive = errors.New("cache ring membership is not active")

	// ErrDiskFailing means the cache disk does not accept writes.
	ErrDiskFailing = errors.New("cache disk probe is failing")

	errProbeStalled = errors.New("probe did not return in time")
)

// Checker probes the cache disk in the background, so answering a health
// request never waits on the disk.
type Checker struct {
	ringActive func() bool
	probe      func() error
	interval   time.Duration
	timeout    time.Duration
	now        func() time.Time

	mu           sync.Mutex
	failures     int
	failingSince time.Time
}

// NewChecker returns a Checker for a node whose ring membership ringActive
// reports and whose cache lives under diskPath.
func NewChecker(ringActive func() bool, diskPath string) *Checker {
	return &Checker{
		ringActive: ringActive,
		probe:      diskProbe(diskPath),
		interval:   probeInterval,
		timeout:    probeTimeout,
		now:        time.Now,
	}
}

// Run probes the disk until ctx is cancelled.
func (c *Checker) Run(ctx context.Context) {
	results := make(chan error, 1)
	pending, stalled := false, false
	for {
		// A stalled probe keeps running. Starting another one behind it would
		// only pile up goroutines on the same dead device.
		if !pending {
			pending = true
			go func() { results <- c.probe() }()
		}

		timeout := time.NewTimer(c.timeout)
		select {
		case err := <-results:
			// A probe that returns after its timeout already counted as failed.
			// Its late success must not pass a disk that takes minutes to flush,
			// and its late error must not count the same probe again.
			if !stalled {
				c.record(err)
			}
			pending, stalled = false, false
		case <-timeout.C:
			stalled = true
			c.record(errProbeStalled)
		case <-ctx.Done():
			timeout.Stop()
			return
		}
		timeout.Stop()

		select {
		case <-time.After(c.interval):
		case <-ctx.Done():
			return
		}
	}
}

func (c *Checker) record(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err == nil {
		if c.failures > 0 {
			log.Info().Int("failures", c.failures).Msg("Cache disk probe recovered")
		}
		c.failures = 0
		c.failingSince = time.Time{}
		return
	}

	metrics.HealthProbeFailures.Inc()
	if c.failures == 0 {
		c.failingSince = c.now()
	}
	c.failures++
	log.Warn().Err(err).Int("failures", c.failures).Msg("Cache disk probe failed")
}

// Ready reports whether this node should receive traffic.
func (c *Checker) Ready() error {
	if !c.ringActive() {
		return ErrRingNotActive
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failures >= readyFailures {
		return ErrDiskFailing
	}
	return nil
}

// Live reports whether the process should keep running. It fails only after
// the disk has been failing for the whole window. Shutting down leaves the
// ring, so other members take this node's keys until it reopens the cache.
func (c *Checker) Live() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.failingSince.IsZero() && c.now().Sub(c.failingSince) >= liveFailureWindow {
		return ErrDiskFailing
	}
	return nil
}

// diskProbe returns a probe that rewrites one block of a file under dir and
// flushes it to the device. A full disk or an exhausted quota passes: a full
// cache still serves what it holds, and a restart would not free any space.
func diskProbe(dir string) func() error {
	path := filepath.Join(dir, probeFileName)
	block := make([]byte, 4096)
	return func() error {
		err := writeAndSync(path, block)
		if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
			return nil
		}
		return err
	}
}

func writeAndSync(path string, block []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.WriteAt(block, 0); err != nil {
		return err
	}
	return f.Sync()
}
