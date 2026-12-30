package transport

import (
	"fmt"
	"net"
	"time"

	"galben.org/node/internal/p2p/peers"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/record"
	ma "github.com/multiformats/go-multiaddr"
)

// localPeerstore filters every address insertion, before the swarm can
// resolve DNS or choose dial candidates. Other peer metadata is unchanged.
type localPeerstore struct {
	peerstore.Peerstore
	certified peerstore.CertifiedAddrBook
}

// These methods replace those of the wrapped store and drop external
// addresses.
func (s *localPeerstore) AddAddr(id peer.ID, addr ma.Multiaddr, ttl time.Duration) {
	if peers.LoopbackAddress(addr) {
		s.Peerstore.AddAddr(id, addr, ttl)
	}
}
func (s *localPeerstore) AddAddrs(id peer.ID, addrs []ma.Multiaddr, ttl time.Duration) {
	s.Peerstore.AddAddrs(id, peers.LoopbackAddresses(addrs), ttl)
}
func (s *localPeerstore) SetAddr(id peer.ID, addr ma.Multiaddr, ttl time.Duration) {
	if peers.LoopbackAddress(addr) {
		s.Peerstore.SetAddr(id, addr, ttl)
	}
}
func (s *localPeerstore) SetAddrs(id peer.ID, addrs []ma.Multiaddr, ttl time.Duration) {
	s.Peerstore.SetAddrs(id, peers.LoopbackAddresses(addrs), ttl)
}

// Signed records cannot be modified without invalidating the signature.
// Reject mixed or external records in their entirety.
func (s *localPeerstore) ConsumePeerRecord(envelope *record.Envelope, ttl time.Duration) (bool, error) {
	r, err := envelope.Record()
	if err != nil {
		return false, err
	}
	p, ok := r.(*peer.PeerRecord)
	if !ok {
		return false, fmt.Errorf("invalid signed peer record")
	}
	for _, a := range p.Addrs {
		if !peers.LoopbackAddress(a) {
			return false, nil
		}
	}
	return s.certified.ConsumePeerRecord(envelope, ttl)
}

// GetPeerRecord returns the last signed record accepted for a peer.
func (s *localPeerstore) GetPeerRecord(id peer.ID) *record.Envelope {
	return s.certified.GetPeerRecord(id)
}

// QUIC's default dialer opens a wildcard UDP socket if source selection
// fails. Restrict even its ephemeral outgoing sockets to loopback.
func localListenUDP(network string, addr *net.UDPAddr) (net.PacketConn, error) {
	if addr == nil {
		return nil, fmt.Errorf("missing UDP bind address")
	}
	local := *addr
	if local.IP.IsUnspecified() {
		if local.Port != 0 {
			return nil, fmt.Errorf("local-only QUIC cannot listen on a wildcard")
		}
		switch network {
		case "udp4":
			local.IP = net.IPv4(127, 0, 0, 1)
		case "udp6":
			local.IP = net.IPv6loopback
		default:
			return nil, fmt.Errorf("unsupported UDP network")
		}
	}
	if !local.IP.IsLoopback() {
		return nil, fmt.Errorf("local-only QUIC requires a loopback address")
	}
	return net.ListenUDP(network, &local)
}

// localSourceIP always selects a loopback source address for QUIC.
type localSourceIP struct{}

// PreferredSourceIPForDestination returns the loopback address of the same
// family as the destination.
func (localSourceIP) PreferredSourceIPForDestination(dst *net.UDPAddr) (net.IP, error) {
	if dst == nil || !dst.IP.IsLoopback() {
		return nil, fmt.Errorf("local-only QUIC requires a loopback destination")
	}
	if dst.IP.To4() != nil {
		return net.IPv4(127, 0, 0, 1), nil
	}
	return net.IPv6loopback, nil
}
