package transport

import (
	"net/netip"
	"time"

	"galben.org/node/internal/config"
	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	"github.com/libp2p/go-libp2p/x/rate"
)

// Connections that libp2p accepts by default from one IP address.
const defaultAddressLimit = 8

// resourceManager raises the libp2p defaults, which depend only on the size of
// the machine, by the configured connections. Otherwise libp2p would reject
// peers that the guard accepts. Memory and descriptor limits do not change.
func resourceManager(c config.P2P) (network.ResourceManager, error) {
	limits := rcmgr.DefaultLimits
	libp2p.SetDefaultServiceLimits(&limits)
	addConnections(&limits.SystemBaseLimit, c, 1)
	// Handshakes in progress keep a fraction of the total, as in libp2p.
	addConnections(&limits.TransientBaseLimit, c, 4)
	addStreams(&limits.SystemBaseLimit, 16*c.MaxPeers)
	addStreams(&limits.TransientBaseLimit, c.MaxPeers)
	// Leave room for one stream per peer and direction in every protocol.
	addStreams(&limits.ServiceBaseLimit, c.MaxPeers)
	addStreams(&limits.ProtocolBaseLimit, c.MaxPeers)
	for name, limit := range limits.ServiceLimits {
		addStreams(&limit.BaseLimit, c.MaxPeers)
		limits.ServiceLimits[name] = limit
	}
	for name, limit := range limits.ProtocolLimits {
		addStreams(&limit.BaseLimit, c.MaxPeers)
		limits.ProtocolLimits[name] = limit
	}
	return rcmgr.NewResourceManager(rcmgr.NewFixedLimiter(limits.AutoScale()), addressLimits(c)...)
}

// addConnections raises the connection limits by a fraction of the
// configuration.
func addConnections(limit *rcmgr.BaseLimit, c config.P2P, divisor int) {
	limit.Conns += c.MaxPeers / divisor
	limit.ConnsInbound += c.MaxInbound / divisor
	limit.ConnsOutbound += c.MaxOutbound / divisor
}

// addStreams raises the stream limits by n in each direction.
func addStreams(limit *rcmgr.BaseLimit, n int) {
	limit.StreamsInbound += n
	limit.StreamsOutbound += n
	limit.Streams += 2 * n
}

// addressLimits scales the libp2p limits per address and IPv6 subnet together,
// keeping their proportions. It never lowers them. The guard still applies the
// exact configured values.
func addressLimits(c config.P2P) []rcmgr.Option {
	v4 := max(defaultAddressLimit, min(c.MaxPeersPerIP, c.MaxPeers))
	v6 := max(v4, min(c.MaxOutboundPeersPerIPv6Subnet, c.MaxPeers))
	if v6 == defaultAddressLimit {
		return nil
	}
	return []rcmgr.Option{
		rcmgr.WithLimitPerSubnet(
			[]rcmgr.ConnLimitPerSubnet{{PrefixLength: 32, ConnCount: v4}},
			[]rcmgr.ConnLimitPerSubnet{{PrefixLength: 56, ConnCount: v6}, {PrefixLength: 48, ConnCount: 8 * v6}},
		),
		rcmgr.WithConnRateLimiters(&rate.Limiter{
			NetworkPrefixLimits: []rate.PrefixLimit{
				{Prefix: netip.MustParsePrefix("127.0.0.0/8")},
				{Prefix: netip.MustParsePrefix("::1/128")},
			},
			SubnetRateLimiter: rate.SubnetLimiter{
				IPv4SubnetLimits: []rate.SubnetLimit{{PrefixLength: 32, Limit: rate.Limit{RPS: float64(v4) / 40, Burst: 2 * v4}}},
				IPv6SubnetLimits: []rate.SubnetLimit{
					{PrefixLength: 56, Limit: rate.Limit{RPS: float64(v6) / 40, Burst: 2 * v6}},
					{PrefixLength: 48, Limit: rate.Limit{RPS: float64(v6) / 16, Burst: 10 * v6}},
				},
				GracePeriod: time.Minute,
			},
		}),
	}
}
