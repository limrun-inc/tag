package proxy

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/tigrisdata/tag/auth"
	"github.com/tigrisdata/tag/cache"
	"github.com/tigrisdata/tag/direct"
	"github.com/tigrisdata/tag/metrics"
)

// directPeerTimeout bounds the question to an object's owner, so a slow peer
// costs a ranged read this long at most and then only the offer.
const directPeerTimeout = 500 * time.Millisecond

// DirectOffers is what a node needs to answer direct.AcceptHeader.
type DirectOffers struct {
	// Local returns this node's own endpoint in wire form, or "" while its
	// direct listener is not serving.
	Local func() string
	// Peers asks the node that owns an object for its endpoint.
	Peers *direct.Peers
}

// SetDirectOffers enables direct offers. Call it before the server starts.
func (s *Service) SetDirectOffers(offers *DirectOffers) {
	s.directOffers = offers
}

type directAskKey struct{}

// takeDirectAsk moves the client's ask for a direct offer from the request
// header into the request context, so the header does not travel upstream with
// a forwarded request. A header that the client's signature covers stays:
// without it the signature fails here and at the upstream.
func (s *Service) takeDirectAsk(r *http.Request) *http.Request {
	if _, asked := r.Header[direct.AcceptHeader]; !asked {
		return r
	}
	if !signsHeader(r, direct.AcceptHeader) {
		r.Header.Del(direct.AcceptHeader)
	}
	if s.directOffers == nil {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), directAskKey{}, true))
}

// signsHeader reports whether the request's signature covers the named header.
func signsHeader(r *http.Request, name string) bool {
	info, err := auth.ParseAuthInfo(r)
	return err == nil && slices.Contains(info.SignedHeaders, strings.ToLower(name))
}

// directOffer is the value of direct.OfferHeader for a ranged read of a cached
// object, or "" for no offer. It names the direct listener of the node that
// holds the object's body, because another node would fetch every byte from
// that owner over the cluster network before serving it. Block-cached objects
// have no single owner and get no offer.
func (s *Service) directOffer(ctx context.Context, bucket, key string, meta *cache.CachedObjectMeta) string {
	if ctx.Value(directAskKey{}) == nil {
		return ""
	}
	local, peerAddr, known := s.cache.BodyOwner(bucket, key, meta)
	if !known {
		metrics.RecordDirectOffer(metrics.DirectOfferNoOwner)
		return ""
	}
	if local {
		offer := s.directOffers.Local()
		if offer == "" {
			metrics.RecordDirectOffer(metrics.DirectOfferNoListener)
			return ""
		}
		metrics.RecordDirectOffer(metrics.DirectOfferLocal)
		return offer
	}
	ctx, cancel := context.WithTimeout(ctx, directPeerTimeout)
	defer cancel()
	offer, err := s.directOffers.Peers.Endpoint(ctx, peerAddr)
	if err == nil && offer != "" {
		// The client acts on this value, so a peer's malformed answer stops here.
		_, err = direct.ParseEndpoint(offer)
	}
	switch {
	case err != nil:
		log.Warn().Err(err).Str("peer", peerAddr).Msg("Could not get the direct endpoint of the object's owner; serving without an offer")
		metrics.RecordDirectOffer(metrics.DirectOfferPeerError)
		return ""
	case offer == "":
		metrics.RecordDirectOffer(metrics.DirectOfferNoListener)
		return ""
	}
	metrics.RecordDirectOffer(metrics.DirectOfferPeer)
	return offer
}
