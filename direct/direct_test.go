package direct

import (
	"context"
	"crypto/sha256"
	"net"
	"net/netip"
	"testing"

	"github.com/tigrisdata/tag/auth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestEndpointWireForm(t *testing.T) {
	want := Endpoint{Addr: netip.MustParseAddrPort("203.0.113.7:8443"), Pin: sha256.Sum256([]byte("key"))}
	got, err := ParseEndpoint(want.String())
	if err != nil || got != want {
		t.Fatalf("ParseEndpoint(%q) = %+v, %v", want.String(), got, err)
	}

	pin := want.String()[len("203.0.113.7:8443;"):]
	for name, wire := range map[string]string{
		"host name":          "tag.example.com:8443;" + pin,
		"no port":            "203.0.113.7;" + pin,
		"port zero":          "203.0.113.7:0;" + pin,
		"unspecified":        "0.0.0.0:8443;" + pin,
		"no pin":             "203.0.113.7:8443",
		"empty pin":          "203.0.113.7:8443;sha256=",
		"short pin":          "203.0.113.7:8443;sha256=AAAA",
		"other hash":         "203.0.113.7:8443;sha1=" + pin[len(pinPrefix):],
		"trailing content":   want.String() + ";x=y",
		"leading whitespace": " " + want.String(),
	} {
		if e, err := ParseEndpoint(wire); err == nil {
			t.Errorf("%s: ParseEndpoint(%q) accepted %+v", name, wire, e)
		}
	}
}

func TestIdentityPinsItsPublicKey(t *testing.T) {
	first, firstPin, err := NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	if firstPin != sha256.Sum256(first.Leaf.RawSubjectPublicKeyInfo) {
		t.Fatal("the pin is not the SHA-256 of the certificate's public key")
	}
	_, secondPin, err := NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	if firstPin == secondPin {
		t.Fatal("two identities share a key")
	}
}

// servePeer runs the peer RPC on a gRPC server protected like the cache
// cluster's, and returns its address.
func servePeer(t *testing.T, token string, endpoint func() string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(append(auth.GRPCServerOptions(token), PeerServerOption(endpoint))...)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

func TestPeersAskOverTheAuthenticatedClusterPort(t *testing.T) {
	const token = "cluster-token"
	answer := "203.0.113.7:8443;sha256=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	addr := servePeer(t, token, func() string { return answer })

	peers := NewPeers(auth.GRPCDialOptions(token))
	defer peers.Close()
	got, err := peers.Endpoint(context.Background(), addr)
	if err != nil || got != answer {
		t.Fatalf("Endpoint = %q, %v; want %q", got, err, answer)
	}

	answer = ""
	if got, err := peers.Endpoint(context.Background(), addr); err != nil || got != "" {
		t.Fatalf("a peer without a listener answered %q, %v", got, err)
	}

	strangers := NewPeers(auth.GRPCDialOptions("another-token"))
	defer strangers.Close()
	if _, err := strangers.Endpoint(context.Background(), addr); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("a caller without the cluster token got %v, want Unauthenticated", err)
	}
}

func TestPeerHandlerAnswersOnlyItsOwnMethod(t *testing.T) {
	const token = "cluster-token"
	addr := servePeer(t, token, func() string { return "endpoint" })
	peers := NewPeers(auth.GRPCDialOptions(token))
	defer peers.Close()
	conn, err := peers.conn(addr)
	if err != nil {
		t.Fatal(err)
	}
	err = conn.Invoke(context.Background(), "/tag.direct.v1.Direct/Other", &emptypb.Empty{}, &emptypb.Empty{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("an unknown method got %v, want Unimplemented", err)
	}
}
