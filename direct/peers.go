package direct

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// peerMethod is the one RPC nodes add to the cache cluster's gRPC port: a node
// answers with its own Endpoint in wire form, or with an empty string while it
// has no direct listener.
const peerMethod = "/tag.direct.v1.Direct/Endpoint"

// PeerServerOption makes the cache cluster's gRPC server answer peerMethod with
// what endpoint returns. It rides on that server so the answer crosses the same
// network, and passes the same interceptors, as cache traffic between nodes.
// A gRPC server has one unknown-service handler, so a later option of this kind
// replaces this one.
func PeerServerOption(endpoint func() string) grpc.ServerOption {
	return grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		if method != peerMethod {
			return status.Errorf(codes.Unimplemented, "unknown method %s", method)
		}
		if err := stream.RecvMsg(&emptypb.Empty{}); err != nil {
			return err
		}
		return stream.SendMsg(wrapperspb.String(endpoint()))
	})
}

// Peers asks other nodes for their endpoints. It keeps one connection per peer
// address; a cluster's peer addresses are stable, so the set stays small.
type Peers struct {
	dialOpts []grpc.DialOption

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// NewPeers returns a Peers that dials with dialOpts, the options cache traffic
// between nodes uses, so a peer sees the same credentials.
func NewPeers(dialOpts []grpc.DialOption) *Peers {
	opts := append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, dialOpts...)
	return &Peers{dialOpts: opts, conns: map[string]*grpc.ClientConn{}}
}

// Endpoint asks the node at addr, its cache gRPC address, for its endpoint in
// wire form. A node without a direct listener answers with an empty string, and
// so does a node that predates the listener, as one is during a rolling upgrade.
func (p *Peers) Endpoint(ctx context.Context, addr string) (string, error) {
	conn, err := p.conn(addr)
	if err != nil {
		return "", err
	}
	var out wrapperspb.StringValue
	err = conn.Invoke(ctx, peerMethod, &emptypb.Empty{}, &out)
	if status.Code(err) == codes.Unimplemented {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return out.GetValue(), nil
}

func (p *Peers) conn(addr string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if conn, ok := p.conns[addr]; ok {
		return conn, nil
	}
	conn, err := grpc.NewClient(addr, p.dialOpts...)
	if err != nil {
		return nil, err
	}
	p.conns[addr] = conn
	return conn, nil
}

// Close closes every peer connection.
func (p *Peers) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr, conn := range p.conns {
		_ = conn.Close()
		delete(p.conns, addr)
	}
}
