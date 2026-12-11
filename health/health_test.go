package health

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func newTestChecker(ringActive bool, clock *time.Time) *Checker {
	return &Checker{
		ringActive: func() bool { return ringActive },
		interval:   time.Millisecond,
		timeout:    10 * time.Millisecond,
		now:        func() time.Time { return *clock },
	}
}

func TestReadyFailsAfterConsecutiveProbeFailuresAndRecovers(t *testing.T) {
	clock := time.Unix(0, 0)
	c := newTestChecker(true, &clock)
	probeErr := errors.New("input/output error")

	for i := 0; i < readyFailures-1; i++ {
		c.record(probeErr)
	}
	if err := c.Ready(); err != nil {
		t.Fatalf("Ready() = %v before %d failures in a row", err, readyFailures)
	}

	c.record(nil)
	for i := 0; i < readyFailures-1; i++ {
		c.record(probeErr)
	}
	if err := c.Ready(); err != nil {
		t.Fatalf("Ready() = %v, a passing probe must reset the count", err)
	}

	c.record(probeErr)
	if err := c.Ready(); !errors.Is(err, ErrDiskFailing) {
		t.Fatalf("Ready() = %v, want ErrDiskFailing", err)
	}

	c.record(nil)
	if err := c.Ready(); err != nil {
		t.Fatalf("Ready() = %v after the probe recovered", err)
	}
}

func TestReadyFailsWhileRingMembershipIsNotActive(t *testing.T) {
	clock := time.Unix(0, 0)
	c := newTestChecker(false, &clock)
	if err := c.Ready(); !errors.Is(err, ErrRingNotActive) {
		t.Fatalf("Ready() = %v, want ErrRingNotActive", err)
	}
	if err := c.Live(); err != nil {
		t.Fatalf("Live() = %v, ring membership must not restart the node", err)
	}
}

func TestLiveFailsOnlyAfterTheDiskFailedForTheWholeWindow(t *testing.T) {
	clock := time.Unix(0, 0)
	c := newTestChecker(true, &clock)
	probeErr := errors.New("input/output error")

	c.record(probeErr)
	clock = clock.Add(liveFailureWindow - time.Second)
	c.record(probeErr)
	if err := c.Live(); err != nil {
		t.Fatalf("Live() = %v before the window passed", err)
	}

	c.record(nil)
	c.record(probeErr)
	clock = clock.Add(2 * time.Second)
	if err := c.Live(); err != nil {
		t.Fatalf("Live() = %v, a passing probe must restart the window", err)
	}

	clock = clock.Add(liveFailureWindow)
	if err := c.Live(); !errors.Is(err, ErrDiskFailing) {
		t.Fatalf("Live() = %v, want ErrDiskFailing", err)
	}
}

func TestRunCountsAStalledProbeAsFailedUntilAFreshProbePasses(t *testing.T) {
	clock := time.Unix(0, 0)
	c := newTestChecker(true, &clock)
	var started atomic.Int32
	releaseFirst, releaseSecond := make(chan struct{}), make(chan struct{})
	c.probe = func() error {
		switch started.Add(1) {
		case 1:
			<-releaseFirst
		case 2:
			<-releaseSecond
		}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)

	deadline := time.Now().Add(5 * time.Second)
	waitFor := func(what string, done func() bool) {
		t.Helper()
		for !done() {
			if time.Now().After(deadline) {
				t.Fatal(what)
			}
			time.Sleep(100 * time.Microsecond)
		}
	}

	waitFor("a probe that never returns did not make the node unready", func() bool { return c.Ready() != nil })
	if n := started.Load(); n != 1 {
		t.Fatalf("started %d probes behind a stalled one, want 1", n)
	}

	// The first probe now succeeds, long after its timeout. The node must stay
	// unready while the next probe is still out.
	close(releaseFirst)
	waitFor("no probe started after the stalled one returned", func() bool { return started.Load() == 2 })
	if err := c.Ready(); err == nil {
		t.Fatal("the late success of a stalled probe made the node ready")
	}

	close(releaseSecond)
	waitFor("the node stayed unready after a probe passed in time", func() bool { return c.Ready() == nil })
}

func TestRunCountsAProbeThatStalledAndThenFailedOnce(t *testing.T) {
	clock := time.Unix(0, 0)
	c := newTestChecker(true, &clock)
	// The timeout leaves room to release the first probe between two stalls.
	c.timeout = 200 * time.Millisecond
	var started atomic.Int32
	releaseFirst, releaseSecond := make(chan struct{}), make(chan struct{})
	c.probe = func() error {
		switch started.Add(1) {
		case 1:
			<-releaseFirst
			return errors.New("input/output error")
		case 2:
			<-releaseSecond
		}
		return nil
	}
	failures := func() int {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.failures
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer close(releaseSecond)
	go c.Run(ctx)

	deadline := time.Now().Add(5 * time.Second)
	waitFor := func(what string, done func() bool) {
		t.Helper()
		for !done() {
			if time.Now().After(deadline) {
				t.Fatal(what)
			}
			time.Sleep(100 * time.Microsecond)
		}
	}

	waitFor("the stalled probe was not counted", func() bool { return failures() == 1 })
	close(releaseFirst)
	waitFor("no probe started after the stalled one returned", func() bool { return started.Load() == 2 })
	if n := failures(); n != 1 {
		t.Fatalf("one probe that stalled and then failed counted %d times, want 1", n)
	}
}

func TestDiskProbe(t *testing.T) {
	dir := t.TempDir()
	probe := diskProbe(dir)
	for i := 0; i < 2; i++ {
		if err := probe(); err != nil {
			t.Fatalf("probe %d on a writable directory: %v", i, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, probeFileName)); err != nil {
		t.Fatalf("probe file: %v", err)
	}

	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if err := probe(); err == nil {
		t.Fatal("probe passed on a directory that is gone")
	}
}
