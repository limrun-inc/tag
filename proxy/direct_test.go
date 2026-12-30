package proxy

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	cacheclient "github.com/tigrisdata/ocache/client"
	"github.com/tigrisdata/tag/auth"
	"github.com/tigrisdata/tag/cache"
	"github.com/tigrisdata/tag/config"
	"github.com/tigrisdata/tag/direct"
	"google.golang.org/grpc"
)

const (
	localEndpoint = "203.0.113.1:8443;sha256=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	peerEndpoint  = "203.0.113.2:8443;sha256=BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBA="
)

// ownedCache is the in-memory cache with a fixed answer to who owns a key.
type ownedCache struct {
	*cacheclient.MemoryCache
	peerAddr string // "" means this node owns every key
}

func (c *ownedCache) KeyOwner(string) (bool, string, error) {
	return c.peerAddr == "", c.peerAddr, nil
}

// directTestService is a service whose cache holds one object, on a node whose
// own direct listener is localEndpoint. owner is the cache gRPC address of the
// peer that owns the object, or "" when this node does.
func directTestService(t *testing.T, owner string, meta *cache.CachedObjectMeta) *Service {
	t.Helper()
	cfg := config.NewDefault()
	c := cache.NewCacheWithClient(&ownedCache{MemoryCache: cacheclient.NewMemoryCache(), peerAddr: owner}, &cfg.Cache)
	svc := NewService(&mockForwarder{}, c, cfg)
	t.Cleanup(svc.Stop)
	peers := direct.NewPeers(auth.GRPCDialOptions("cluster-token"))
	t.Cleanup(peers.Close)
	svc.SetDirectOffers(&DirectOffers{Local: func() string { return localEndpoint }, Peers: peers})
	if err := c.PutWithMeta(context.Background(), "bucket", "key", meta, []byte("0123456789"), 0); err != nil {
		t.Fatal(err)
	}
	return svc
}

func wholeObjectMeta() *cache.CachedObjectMeta {
	return &cache.CachedObjectMeta{
		Bucket: "bucket", Key: "key", ETag: `"v1"`,
		ContentType: "application/octet-stream", ContentLength: 10, StatusCode: http.StatusOK,
	}
}

// rangedGet reads bytes 0-3 of the object and returns the response.
func rangedGet(t *testing.T, svc *Service, ask bool) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/bucket/key", nil)
	r.Header.Set("Range", "bytes=0-3")
	if ask {
		r.Header.Set(direct.AcceptHeader, "1")
	}
	w := httptest.NewRecorder()
	if err := svc.HandleGetObject(w, r); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusPartialContent || w.Body.String() != "0123" {
		t.Fatalf("ranged read answered %d %q", w.Code, w.Body.String())
	}
	return w
}

// peerAnswering runs the peer RPC and returns its cache gRPC address.
func peerAnswering(t *testing.T, endpoint string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(append(auth.GRPCServerOptions("cluster-token"), direct.PeerServerOption(func() string { return endpoint }))...)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

func TestDirectOfferNamesTheNodeThatOwnsTheObject(t *testing.T) {
	t.Run("the owner offers its own listener", func(t *testing.T) {
		w := rangedGet(t, directTestService(t, "", wholeObjectMeta()), true)
		if got := w.Header().Get(direct.OfferHeader); got != localEndpoint {
			t.Fatalf("offer = %q, want the node's own endpoint", got)
		}
	})
	t.Run("another node offers the owner's listener", func(t *testing.T) {
		w := rangedGet(t, directTestService(t, peerAnswering(t, peerEndpoint), wholeObjectMeta()), true)
		if got := w.Header().Get(direct.OfferHeader); got != peerEndpoint {
			t.Fatalf("offer = %q, want the owning peer's endpoint", got)
		}
	})
	t.Run("no offer unless the client asks", func(t *testing.T) {
		w := rangedGet(t, directTestService(t, "", wholeObjectMeta()), false)
		if got := w.Header().Get(direct.OfferHeader); got != "" {
			t.Fatalf("offer = %q for a client that did not ask", got)
		}
	})
	t.Run("no offer when the owner has no listener", func(t *testing.T) {
		w := rangedGet(t, directTestService(t, peerAnswering(t, ""), wholeObjectMeta()), true)
		if got := w.Header().Get(direct.OfferHeader); got != "" {
			t.Fatalf("offer = %q, want none", got)
		}
	})
	t.Run("no offer when the owner answers with something else", func(t *testing.T) {
		w := rangedGet(t, directTestService(t, peerAnswering(t, "tag.example.com:8443;sha256=AAAA"), wholeObjectMeta()), true)
		if got := w.Header().Get(direct.OfferHeader); got != "" {
			t.Fatalf("offer = %q, want none", got)
		}
	})
	t.Run("no offer when the owner is unreachable", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		closed := listener.Addr().String()
		listener.Close()
		w := rangedGet(t, directTestService(t, closed, wholeObjectMeta()), true)
		if got := w.Header().Get(direct.OfferHeader); got != "" {
			t.Fatalf("offer = %q, want none", got)
		}
	})
}

func TestBlockCachedObjectHasNoSingleOwner(t *testing.T) {
	cfg := config.NewDefault()
	c := cache.NewCacheWithClient(&ownedCache{MemoryCache: cacheclient.NewMemoryCache()}, &cfg.Cache)
	if _, _, known := c.BodyOwner("bucket", "key", wholeObjectMeta()); !known {
		t.Fatal("a whole-object entry has no known owner")
	}
	blocks := wholeObjectMeta()
	blocks.BlockSize = 4
	if _, _, known := c.BodyOwner("bucket", "key", blocks); known {
		t.Fatal("a block-cached entry reported a single owner")
	}
}

func TestDirectAskReachesTheUpstreamOnlyWhenSigned(t *testing.T) {
	for _, tc := range []struct {
		name          string
		signedHeaders string
		reaches       bool
	}{
		{"an unsigned ask stays here", "host;x-amz-date", false},
		// Without the header the upstream could not verify the client's signature.
		{"a signed ask travels with its signature", "host;x-amz-date;x-tag-accept-direct", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var forwarded http.Header
			mock := &mockForwarder{doRequestFunc: func(_ context.Context, r *http.Request, _, _ string) (*http.Response, error) {
				forwarded = r.Header.Clone()
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("body"))}, nil
			}}
			svc, _ := newTestService(mock, false)
			defer svc.Stop()
			r := httptest.NewRequest(http.MethodGet, "/bucket/key", nil)
			r.Header.Set(direct.AcceptHeader, "1")
			r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=key/20260101/auto/s3/aws4_request, SignedHeaders="+tc.signedHeaders+", Signature="+strings.Repeat("0", 64))
			if err := svc.HandleGetObject(httptest.NewRecorder(), r); err != nil {
				t.Fatal(err)
			}
			if forwarded == nil {
				t.Fatal("the request did not reach the upstream")
			}
			if _, reached := forwarded[direct.AcceptHeader]; reached != tc.reaches {
				t.Fatalf("the direct ask reached the upstream = %v, want %v", reached, tc.reaches)
			}
		})
	}
}

// A cached entry whose body is gone is answered by the upstream, so the node
// must not ask the owner for an offer that no response will carry.
func TestNoDirectOfferIsLookedUpForAMissingBody(t *testing.T) {
	cfg := config.NewDefault()
	memCache := cacheclient.NewMemoryCache()
	svc := NewService(&mockForwarder{}, cache.NewCacheWithClient(&ownedCache{MemoryCache: memCache}, &cfg.Cache), cfg)
	t.Cleanup(svc.Stop)
	lookups := 0
	svc.SetDirectOffers(&DirectOffers{Local: func() string { lookups++; return localEndpoint }})
	meta := wholeObjectMeta()
	if err := memCache.Put(context.Background(), cache.MakeBodyKey(meta.Bucket, meta.Key, meta.ETag), []byte{}, 60); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "/bucket/key", nil)
	r.Header.Set(direct.AcceptHeader, "1")
	r = svc.takeDirectAsk(r)
	w := httptest.NewRecorder()
	served, _ := svc.serveRangeFromCache(r.Context(), w, r, meta.Bucket, meta.Key, meta, "bytes=0-3", time.Now())
	if served {
		t.Fatal("an empty body was served")
	}
	if lookups != 0 || w.Header().Get(direct.OfferHeader) != "" {
		t.Fatalf("offer lookups = %d, header = %q for a read the cache did not serve", lookups, w.Header().Get(direct.OfferHeader))
	}
}
