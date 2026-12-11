package handlers

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

type fakeHealth struct{ ready, live error }

func (f fakeHealth) Ready() error { return f.ready }
func (f fakeHealth) Live() error  { return f.live }

// The health paths look like an object in a bucket named "health". They must
// reach the health handlers, and a full S3 admission limit must not shed them.
func TestHealthEndpointsReportTheCheckerWhileAdmissionIsFull(t *testing.T) {
	failing := errors.New("failing")
	tests := []struct {
		name            string
		health          HealthChecker
		ready, liveCode int
	}{
		{"no checker", nil, http.StatusOK, http.StatusOK},
		{"healthy", fakeHealth{}, http.StatusOK, http.StatusOK},
		{"unready", fakeHealth{ready: failing}, http.StatusServiceUnavailable, http.StatusOK},
		{"not live", fakeHealth{ready: failing, live: failing}, http.StatusServiceUnavailable, http.StatusServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := NewServer(nil, "127.0.0.1", 0, false, 1)
			server.admissionSem <- struct{}{}
			if tt.health != nil {
				server.SetHealth(tt.health)
			}
			handler := server.httpServer.Handler

			for _, method := range []string{http.MethodGet, http.MethodHead} {
				ready := httptest.NewRecorder()
				handler.ServeHTTP(ready, httptest.NewRequest(method, readyPath, nil))
				if ready.Code != tt.ready {
					t.Errorf("%s %s = %d, want %d", method, readyPath, ready.Code, tt.ready)
				}
				live := httptest.NewRecorder()
				handler.ServeHTTP(live, httptest.NewRequest(method, livePath, nil))
				if live.Code != tt.liveCode {
					t.Errorf("%s %s = %d, want %d", method, livePath, live.Code, tt.liveCode)
				}
			}
		})
	}
}
