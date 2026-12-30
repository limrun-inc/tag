package handlers

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/tigrisdata/tag/auth"
	"github.com/tigrisdata/tag/cache"
	"github.com/tigrisdata/tag/config"
	"github.com/tigrisdata/tag/direct"
	"github.com/tigrisdata/tag/proxy"
)

const (
	directTestAccessKey = "direct-test-access"
	directTestSecretKey = "direct-test-secret"
)

// directTestServer is a gateway in signing mode with a direct listener in front
// of an origin that counts what reaches it.
type directTestServer struct {
	addr        string
	pin         [32]byte
	originCalls atomic.Int32
	signer      *auth.RequestSigner
	stop        func()
}

func startDirectTestServer(t *testing.T) *directTestServer {
	t.Helper()
	d := &directTestServer{}
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d.originCalls.Add(1)
		_, _ = io.WriteString(w, "object bytes")
	}))
	t.Cleanup(origin.Close)

	creds := auth.NewCredentialStore()
	creds.AddCredential(directTestAccessKey, directTestSecretKey)
	cfg := config.NewDefault()
	service := proxy.NewService(proxy.NewForwarder(creds, origin.URL, "auto", 10, nil, nil), cache.NewDisabledCache(), cfg)
	t.Cleanup(service.Stop)

	server := NewServer(service, "127.0.0.1", 0, true, 0)
	cert, pin, err := direct.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	d.pin = pin
	server.EnableDirect("127.0.0.1", 0, cert)
	bound := make(chan net.Addr, 1)
	served := make(chan error, 1)
	go func() { served <- server.StartDirect(func(addr net.Addr) { bound <- addr }) }()
	select {
	case addr := <-bound:
		d.addr = addr.String()
	case err := <-served:
		t.Fatalf("direct listener did not start: %v", err)
	}
	d.signer = auth.NewRequestSigner("https://"+d.addr, "auto")
	var stopped atomic.Bool
	d.stop = func() {
		if stopped.Swap(true) {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Stop(ctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
		if err := <-served; err != http.ErrServerClosed {
			t.Errorf("direct listener ended with %v", err)
		}
	}
	t.Cleanup(d.stop)
	return d
}

// client trusts only the listener's pin, as a real client does.
func (d *directTestServer) client(config *tls.Config) *http.Client {
	config.InsecureSkipVerify = true
	config.VerifyConnection = func(state tls.ConnectionState) error {
		if direct.PinOf(state.PeerCertificates[0]) != d.pin {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: config}}
}

func (d *directTestServer) signed(t *testing.T, method, path string) *http.Request {
	t.Helper()
	req, err := d.signer.SignRequest(context.Background(), method, path, nil, "", directTestAccessKey, directTestSecretKey, http.Header{})
	if err != nil {
		t.Fatal(err)
	}
	return req
}

// signedWithAsk is a GET whose signature covers the direct ask header, as an
// SDK's does when the header is set before signing.
func (d *directTestServer) signedWithAsk(t *testing.T, path string) *http.Request {
	t.Helper()
	req := d.unsigned(t, http.MethodGet, path)
	req.Header.Set(direct.AcceptHeader, "1")
	const emptyBodyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	req.Header.Set("X-Amz-Content-Sha256", emptyBodyHash)
	credentials := aws.Credentials{AccessKeyID: directTestAccessKey, SecretAccessKey: directTestSecretKey}
	if err := v4.NewSigner().SignHTTP(context.Background(), credentials, req, emptyBodyHash, "s3", "auto", time.Now()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(req.Header.Get("Authorization"), strings.ToLower(direct.AcceptHeader)) {
		t.Fatalf("the signature does not cover the ask: %s", req.Header.Get("Authorization"))
	}
	return req
}

// forged is a GET signed with a secret the gateway does not hold for the key.
func (d *directTestServer) forged(t *testing.T, path string) *http.Request {
	t.Helper()
	req, err := d.signer.SignRequest(context.Background(), http.MethodGet, path, nil, "", directTestAccessKey, "another-secret", http.Header{})
	if err != nil {
		t.Fatal(err)
	}
	return req
}

// hostNamedPresigned is a presigned GET whose bucket is in the Host header and
// whose signature is made up.
func (d *directTestServer) hostNamedPresigned(t *testing.T, path string) *http.Request {
	t.Helper()
	now := time.Now().UTC()
	query := url.Values{
		"X-Amz-Algorithm":     {"AWS4-HMAC-SHA256"},
		"X-Amz-Credential":    {directTestAccessKey + "/" + now.Format("20060102") + "/auto/s3/aws4_request"},
		"X-Amz-Date":          {now.Format("20060102T150405Z")},
		"X-Amz-Expires":       {"300"},
		"X-Amz-SignedHeaders": {"host"},
		"X-Amz-Signature":     {strings.Repeat("0", 64)},
	}
	req := d.unsigned(t, http.MethodGet, path+"?"+query.Encode())
	req.Host = "bucket.s3.example.com"
	return req
}

func (d *directTestServer) unsigned(t *testing.T, method, path string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, "https://"+d.addr+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func TestDirectListenerServesOnlySignedObjectReads(t *testing.T) {
	d := startDirectTestServer(t)
	client := d.client(&tls.Config{})

	for _, tc := range []struct {
		name          string
		req           *http.Request
		status        int
		reachesOrigin bool
	}{
		{"signed GET of an object", d.signed(t, http.MethodGet, "/bucket/dir/object"), http.StatusOK, true},
		{"signed HEAD of an object", d.signed(t, http.MethodHead, "/bucket/dir/object"), http.StatusOK, true},
		{"GET whose signature covers the direct ask", d.signedWithAsk(t, "/bucket/dir/object"), http.StatusOK, true},
		{"unsigned GET of an object", d.unsigned(t, http.MethodGet, "/bucket/dir/object"), http.StatusBadRequest, false},
		{"GET signed with another secret", d.forged(t, "/bucket/dir/object"), http.StatusForbidden, false},
		{"signed PUT", d.signed(t, http.MethodPut, "/bucket/dir/object"), http.StatusMethodNotAllowed, false},
		{"signed DELETE", d.signed(t, http.MethodDelete, "/bucket/dir/object"), http.StatusMethodNotAllowed, false},
		{"signed POST", d.signed(t, http.MethodPost, "/bucket/dir/object?uploads"), http.StatusMethodNotAllowed, false},
		{"signed object ACL read", d.signed(t, http.MethodGet, "/bucket/dir/object?acl"), http.StatusBadRequest, false},
		{"signed part listing", d.signed(t, http.MethodGet, "/bucket/dir/object?uploadId=1"), http.StatusBadRequest, false},
		{"signed bucket listing", d.signed(t, http.MethodGet, "/bucket"), http.StatusNotFound, false},
		// The bucket is in the host, so the one-segment path is an object key and
		// is judged as a read: refused for its signature, not as an unknown route.
		{"host-named presigned read with a forged signature", d.hostNamedPresigned(t, "/object"), http.StatusForbidden, false},
		{"signed service listing", d.signed(t, http.MethodGet, "/"), http.StatusNotFound, false},
		{"health", d.unsigned(t, http.MethodGet, "/health"), http.StatusNotFound, false},
		{"metrics", d.unsigned(t, http.MethodGet, "/metrics"), http.StatusNotFound, false},
		// These paths have the shape of an object read, so they need a signature
		// like one and never reach the operational handlers.
		{"readiness", d.unsigned(t, http.MethodGet, "/health/ready"), http.StatusBadRequest, false},
		{"profiling", d.unsigned(t, http.MethodGet, "/debug/pprof/heap"), http.StatusBadRequest, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := d.originCalls.Load()
			resp, err := client.Do(tc.req)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d; body %q", resp.StatusCode, tc.status, body)
			}
			if reached := d.originCalls.Load() != before; reached != tc.reachesOrigin {
				t.Fatalf("reached the origin = %v, want %v", reached, tc.reachesOrigin)
			}
			if tc.status == http.StatusOK && tc.req.Method == http.MethodGet && string(body) != "object bytes" {
				t.Fatalf("body = %q", body)
			}
			if tc.status != http.StatusOK && strings.Contains(string(body), "OK") {
				t.Fatalf("a refused request answered like a health check: %q", body)
			}
			if resp.TLS.Version != tls.VersionTLS13 || resp.ProtoMajor != 1 {
				t.Fatalf("served over TLS %x, HTTP/%d", resp.TLS.Version, resp.ProtoMajor)
			}
		})
	}
}

func TestDirectListenerRefusesTLSBelow13(t *testing.T) {
	d := startDirectTestServer(t)
	_, err := d.client(&tls.Config{MaxVersion: tls.VersionTLS12}).Do(d.signed(t, http.MethodGet, "/bucket/dir/object"))
	if err == nil {
		t.Fatal("a TLS 1.2 client was served")
	}
	if d.originCalls.Load() != 0 {
		t.Fatal("a TLS 1.2 request reached the origin")
	}
}

func TestStopClosesTheDirectListener(t *testing.T) {
	d := startDirectTestServer(t)
	d.stop()
	conn, err := net.DialTimeout("tcp", d.addr, time.Second)
	if err == nil {
		conn.Close()
		t.Fatal("the direct port still accepts connections after Stop")
	}
}
