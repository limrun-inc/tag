package main

import (
	"crypto/tls"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog/log"
	"github.com/tigrisdata/tag/config"
	"github.com/tigrisdata/tag/direct"
	"github.com/tigrisdata/tag/metrics"
)

// directListener is what the direct read listener needs at start: the port, the
// key pair generated for this run, and the endpoint peers and clients are told
// while the port is bound.
type directListener struct {
	port     int
	cert     tls.Certificate
	endpoint string
	serving  atomic.Bool
}

// newDirectListener prepares the direct read listener the config asks for, or
// returns nil when it asks for none. A setting it cannot use also returns nil:
// the main port serves every request without the listener, so the node starts
// and reports the fault in the log and in tag_direct_listener_up.
func newDirectListener(cfg *config.ServerConfig) *directListener {
	if !cfg.DirectConfigured() {
		return nil
	}
	prometheus.MustRegister(metrics.DirectListenerUp)
	addr, err := cfg.DirectAdvertise()
	if err != nil {
		log.Error().Err(err).Msg("Direct read listener disabled: invalid configuration")
		return nil
	}
	cert, pin, err := direct.NewIdentity()
	if err != nil {
		log.Error().Err(err).Msg("Direct read listener disabled: could not generate its key pair")
		return nil
	}
	return &directListener{
		port:     cfg.DirectPort,
		cert:     cert,
		endpoint: direct.Endpoint{Addr: addr, Pin: pin}.String(),
	}
}

// Endpoint is the listener's endpoint in wire form while it serves, else "". A
// nil listener has none.
func (d *directListener) Endpoint() string {
	if d == nil || !d.serving.Load() {
		return ""
	}
	return d.endpoint
}

func (d *directListener) setServing(serving bool) {
	d.serving.Store(serving)
	if serving {
		metrics.DirectListenerUp.Set(1)
	} else {
		metrics.DirectListenerUp.Set(0)
	}
}
