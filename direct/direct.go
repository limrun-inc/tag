// Package direct holds what TAG's direct read listener shares between its
// server, its peers and its clients.
//
// The direct listener is a second, TLS-only port that serves signed object
// reads. It exists for deployments where clients reach the main port over an
// overlay network that is slower than the node's own network: bulk reads move
// to the direct listener, everything else stays on the main port.
//
// The listener's key pair is generated in memory at start and never stored. A
// client learns the listener's address and the SHA-256 of its public key from a
// response header on the main port, and must refuse any other key.
package direct

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"errors"
	"fmt"
	"math/big"
	"net/netip"
	"strings"
	"time"
)

const (
	// AcceptHeader is the request header a client sets on the main port to ask
	// where the object's direct listener is. Any value asks.
	AcceptHeader = "X-Tag-Accept-Direct"

	// OfferHeader is the response header that answers AcceptHeader with an
	// Endpoint in its String form. A response without it offers nothing.
	OfferHeader = "X-Tag-Direct"

	pinPrefix = "sha256="
)

// Endpoint is one node's direct listener as a client reaches it.
type Endpoint struct {
	// Addr is an IP address and port. A name is never used, so no resolver
	// can redirect a client.
	Addr netip.AddrPort
	// Pin is the SHA-256 of the listener certificate's SubjectPublicKeyInfo.
	Pin [sha256.Size]byte
}

// String is the wire form: "203.0.113.7:8443;sha256=<base64>".
func (e Endpoint) String() string {
	return e.Addr.String() + ";" + pinPrefix + base64.StdEncoding.EncodeToString(e.Pin[:])
}

// ParseEndpoint reads the wire form and rejects anything else.
func ParseEndpoint(s string) (Endpoint, error) {
	addr, pin, ok := strings.Cut(s, ";")
	if !ok || !strings.HasPrefix(pin, pinPrefix) {
		return Endpoint{}, errors.New("direct endpoint: want <ip>:<port>;sha256=<base64>")
	}
	var e Endpoint
	var err error
	if e.Addr, err = netip.ParseAddrPort(addr); err != nil {
		return Endpoint{}, fmt.Errorf("direct endpoint address: %w", err)
	}
	if !e.Addr.Addr().IsValid() || e.Addr.Addr().IsUnspecified() || e.Addr.Port() == 0 {
		return Endpoint{}, errors.New("direct endpoint address: want a routable IP address and a port")
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(pin, pinPrefix))
	if err != nil || len(raw) != sha256.Size {
		return Endpoint{}, errors.New("direct endpoint pin: want a base64 SHA-256")
	}
	copy(e.Pin[:], raw)
	return e, nil
}

// PinOf is the pin of a certificate: the SHA-256 of its SubjectPublicKeyInfo.
func PinOf(cert *x509.Certificate) [sha256.Size]byte {
	return sha256.Sum256(cert.RawSubjectPublicKeyInfo)
}

// NewIdentity generates the listener's key pair with a self-signed certificate
// and returns the certificate's pin. The certificate names nothing and nobody
// validates its chain or dates: clients trust the pin alone.
func NewIdentity() (tls.Certificate, [sha256.Size]byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, [sha256.Size]byte{}, fmt.Errorf("generate direct listener key: %w", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return tls.Certificate{}, [sha256.Size]byte{}, fmt.Errorf("generate direct listener serial: %w", err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "tag direct listener"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.AddDate(10, 0, 0),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, [sha256.Size]byte{}, fmt.Errorf("sign direct listener certificate: %w", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, [sha256.Size]byte{}, fmt.Errorf("parse direct listener certificate: %w", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, PinOf(leaf), nil
}
