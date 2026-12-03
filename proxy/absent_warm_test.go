package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cacheclient "github.com/tigrisdata/ocache/client"
	"github.com/tigrisdata/tag/cache"
	"github.com/tigrisdata/tag/config"
)

// heldBody stands in for a large object's body: it trickles bytes until the
// test releases it or the fetch's context ends.
type heldBody struct {
	ctx     context.Context
	release <-chan struct{}
}

func (b *heldBody) Read(p []byte) (int, error) {
	select {
	case <-b.release:
		return 0, io.ErrUnexpectedEOF
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	case <-time.After(time.Millisecond):
		return copy(p, make([]byte, min(len(p), 1024))), nil
	}
}

func (b *heldBody) Close() error { return nil }

// TestRangeMissesShareOneAbsentWarm reads a multi-GB object as many ranged
// misses, the way a client downloads it in parallel parts. Each miss looks up
// the absent entry and gets a fresh absence token; the warms they trigger must
// still share one whole-object fetch, under either meta coordinator.
func TestRangeMissesShareOneAbsentWarm(t *testing.T) {
	const size = int64(8 << 30)
	const part = int64(4 << 20)
	for _, legacy := range []bool{true, false} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			release := make(chan struct{})
			defer close(release)
			var fullFetches atomic.Int64
			mock := &mockForwarder{
				doRequestFunc: func(_ context.Context, r *http.Request, _, _ string) (*http.Response, error) {
					var start, end int64
					fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
					h := http.Header{}
					h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
					h.Set("ETag", `"v1"`)
					return &http.Response{StatusCode: http.StatusPartialContent, Header: h, Body: io.NopCloser(strings.NewReader("x"))}, nil
				},
				doFullObjectFunc: func(ctx context.Context, _, _, _, _ string) (*http.Response, error) {
					fullFetches.Add(1)
					h := http.Header{}
					h.Set("ETag", `"v1"`)
					h.Set("Content-Length", fmt.Sprint(size))
					return &http.Response{StatusCode: http.StatusOK, Header: h, ContentLength: size, Body: &heldBody{ctx: ctx, release: release}}, nil
				},
			}
			cfg := config.NewDefault()
			cfg.Cache.SizeThreshold = 16 << 30
			cfg.Cache.SetBlockCachingEnabled(false)
			cfg.Cache.LegacyCoordination = &legacy
			svc := NewService(mock, cache.NewCacheWithClient(cacheclient.NewMemoryCache(), &cfg.Cache), cfg)
			t.Cleanup(svc.Stop)

			var wg sync.WaitGroup
			sem := make(chan struct{}, 8)
			for i := int64(0); i < 64; i++ {
				wg.Add(1)
				sem <- struct{}{}
				go func() {
					defer wg.Done()
					defer func() { <-sem }()
					req := httptest.NewRequest(http.MethodGet, "/bucket/object", nil)
					req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", i*part, (i+1)*part-1))
					req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=access/20260101/auto/s3/aws4_request, Signature=deadbeef")
					_ = svc.handleRangeWithBackgroundCache(context.Background(), httptest.NewRecorder(), req,
						"bucket", "object", "access", "secret", time.Now(), XCacheMiss)
				}()
			}
			wg.Wait()
			waitFor(t, func() bool { return fullFetches.Load() >= 1 })
			time.Sleep(100 * time.Millisecond) // a second fetch would have started by now
			if got := fullFetches.Load(); got != 1 {
				t.Fatalf("64 ranged misses started %d whole-object fetches, want 1", got)
			}
		})
	}
}

// TestRepairRunsWhileAbsentWarmInFlight keeps the guarantee the precondition
// in the dedup key exists for: a write repair is never dropped behind an
// absence-gated warm of the same object. It runs under CAS coordination, where
// the stale warm's commit is ordered after the repair; legacy tombstones cannot
// order a warm against a non-delete write, with or without this coalescing.
func TestRepairRunsWhileAbsentWarmInFlight(t *testing.T) {
	gate := make(chan struct{})
	var calls atomic.Int64
	mock := &mockForwarder{
		doFullObjectFunc: func(_ context.Context, _, _, _, _ string) (*http.Response, error) {
			n := calls.Add(1)
			body := "new"
			if n == 1 {
				<-gate
				body = "old"
			}
			h := http.Header{}
			h.Set("ETag", `"`+body+`"`)
			h.Set("Content-Length", "3")
			return &http.Response{StatusCode: http.StatusOK, Header: h, ContentLength: 3, Body: io.NopCloser(strings.NewReader(body))}, nil
		},
	}
	cfg := config.NewDefault()
	cas := false
	cfg.Cache.LegacyCoordination = &cas
	c := cache.NewCacheWithClient(cacheclient.NewMemoryCache(), &cfg.Cache)
	svc := NewService(mock, c, cfg)
	t.Cleanup(svc.Stop)
	ctx := context.Background()
	_, tok, _, err := c.GetMetaWithVersion(ctx, "b", "k")
	if err != nil {
		t.Fatal(err)
	}

	svc.triggerAbsentWarm("b", "k", "access", "secret", false, tok)
	waitFor(t, func() bool { return calls.Load() == 1 })

	svc.triggerBackgroundCacheFetch("b", "k", "access", "secret", false, priorityWarmWrite, cache.VersionAny)
	waitFor(t, func() bool {
		meta, found, _ := c.GetMeta(ctx, "b", "k")
		return found && meta != nil && meta.ETag == `"new"`
	})

	close(gate)
	waitFor(t, func() bool {
		_, busy := svc.activeBackgroundFetches.Load(absentWarmFetchKey("b", "k"))
		return !busy
	})
	if meta, found, _ := c.GetMeta(ctx, "b", "k"); !found || meta == nil || meta.ETag != `"new"` {
		t.Fatalf("the repair's entry lost to the absent warm: found=%v meta=%+v", found, meta)
	}
}
