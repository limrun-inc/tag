package handlers

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/mux"
	"github.com/rs/zerolog/log"
	"github.com/tigrisdata/tag/metrics"
	"github.com/tigrisdata/tag/proxy"
	"github.com/tigrisdata/tag/s3err"
)

// EnableDirect adds the direct read listener on bindIP:port, serving cert. The
// listener answers only signed GET and HEAD requests for objects, over TLS 1.3,
// through the same signature validation and admission limit as the main port.
// It serves no health, metrics or profiling route and accepts no write. Call it
// before Start and StartDirect.
func (s *Server) EnableDirect(bindIP string, port int, cert tls.Certificate) {
	s.directServer = &http.Server{
		Addr:              net.JoinHostPort(bindIP, strconv.Itoa(port)),
		Handler:           s.foregroundHandlerMiddleware(s.setupDirectRouter()),
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext:       s.httpServer.BaseContext,
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{cert},
		},
		// Bulk readers open one connection per part. HTTP/2 would carry every part
		// on one connection, which moves no faster than a single download.
		TLSNextProto: map[string]func(*http.Server, *tls.Conn, http.Handler){},
	}
}

// StartDirect serves the direct read listener until Stop. serving is called with
// the bound address once the port is open, so a caller advertises the listener
// only while it exists.
func (s *Server) StartDirect(serving func(net.Addr)) error {
	listener, err := net.Listen("tcp", s.directServer.Addr)
	if err != nil {
		return fmt.Errorf("listen on the direct read port: %w", err)
	}
	log.Info().Str("addr", s.directServer.Addr).Msg("Starting direct read listener (TLS 1.3)")
	serving(listener.Addr())
	return s.directServer.ServeTLS(listener, "", "")
}

func (s *Server) setupDirectRouter() *mux.Router {
	r := mux.NewRouter()
	r.SkipClean(true)
	read := s.connectionTrackingMiddleware(s.admissionMiddleware(http.HandlerFunc(s.handleDirectRead)))
	r.Handle("/{bucket}/{object:.+}", read).Methods(http.MethodGet, http.MethodHead)
	// A presigned URL that names its bucket in the host has the whole key as its
	// path, so a key of one segment has the shape of a bucket route.
	r.Handle("/{bucket}", read).Methods(http.MethodGet, http.MethodHead).
		MatcherFunc(func(r *http.Request, _ *mux.RouteMatch) bool {
			_, ok := proxy.PresignedVirtualHostBucket(r)
			return ok
		})
	return r
}

// handleDirectRead serves one object read on the direct listener. A query may
// only carry a presigned URL's signature; one that selects an S3 subresource,
// such as ?acl or ?uploadId, is a different operation and is refused.
func (s *Server) handleDirectRead(w http.ResponseWriter, r *http.Request) {
	counted := &directResponse{ResponseWriter: w, code: http.StatusOK}
	defer counted.record()
	if !isPlainReadQuery(r.URL.Query()) {
		s3err.WriteError(counted, r, s3err.ErrInvalidRequest)
		return
	}
	s.handleObject(counted, r)
}

func isPlainReadQuery(query url.Values) bool {
	for name := range query {
		if !strings.HasPrefix(strings.ToLower(name), "x-amz-") && name != "x-id" {
			return false
		}
	}
	return true
}

// directResponse counts what the direct listener sends.
type directResponse struct {
	http.ResponseWriter
	code  int
	bytes int64
}

func (d *directResponse) WriteHeader(code int) {
	d.code = code
	d.ResponseWriter.WriteHeader(code)
}

func (d *directResponse) Write(b []byte) (int, error) {
	n, err := d.ResponseWriter.Write(b)
	d.bytes += int64(n)
	return n, err
}

func (d *directResponse) Flush() {
	if f, ok := d.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (d *directResponse) record() {
	metrics.DirectResponses.WithLabelValues(strconv.Itoa(d.code)).Inc()
	metrics.DirectBytes.Add(float64(d.bytes))
}

// shutdownDirect drains the direct listener alongside the main one. It returns
// nil at once when there is none.
func (s *Server) shutdownDirect(ctx context.Context) <-chan error {
	done := make(chan error, 1)
	if s.directServer == nil {
		done <- nil
		return done
	}
	go func() { done <- s.directServer.Shutdown(ctx) }()
	return done
}

// closeServers closes the connections of both listeners.
func (s *Server) closeServers() error {
	err := s.httpServer.Close()
	if s.directServer != nil {
		err = errors.Join(err, s.directServer.Close())
	}
	return err
}
