// Connection limits of libp2p derived from the configuration.

package transport

import (
	"crypto/rand"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"galben.org/node/internal/config"
	"github.com/libp2p/go-libp2p/core/connmgr"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
	ma "github.com/multiformats/go-multiaddr"
	"golang.org/x/time/rate"
)

func limitedHost(t *testing.T, settings map[string]string) *Transport {
	t.Helper()
	settings["GALBEN_DATA_DIR"] = t.TempDir()
	c, err := config.Load(settings)
	if err != nil {
		t.Fatal(err)
	}
	key, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	h, err := New(c.P2P, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	return h
}

// Every accepted configuration must be reachable on a machine of any size.
func TestConfiguredConnections(t *testing.T) {
	h := limitedHost(t, map[string]string{"GALBEN_P2P_MAX_PEERS": "1024", "GALBEN_P2P_MAX_INBOUND": "1000", "GALBEN_P2P_MAX_OUTBOUND": "24"})
	manager := h.Network().ResourceManager()
	for i := range 1024 {
		direction := network.DirInbound
		if i >= 1000 {
			direction = network.DirOutbound
		}
		conn, err := manager.OpenConnection(direction, false, ma.StringCast(fmt.Sprintf("/ip4/10.0.%d.%d/udp/28444/quic-v1", i/256, i%256)))
		if err != nil {
			t.Fatal(i, err)
		}
		id := peer.ID(fmt.Sprintf("peer %d", i))
		if err = conn.SetPeer(id); err != nil {
			t.Fatal(i, err)
		}
		// One long-lived gossip stream and one ping per peer and direction.
		for _, name := range []protocol.ID{"/meshsub/1.2.0", ping.ID} {
			for _, direction := range []network.Direction{network.DirInbound, network.DirOutbound} {
				s, err := manager.OpenStream(id, direction)
				if err == nil {
					err = s.SetProtocol(name)
				}
				if err == nil && name == ping.ID {
					err = s.SetService(ping.ServiceName)
				}
				if err != nil {
					t.Fatal(i, name, err)
				}
			}
		}
	}
	// The guard enforces the maximum. A second policy would close valid peers.
	if _, ok := h.ConnManager().(*connmgr.NullConnMgr); !ok {
		t.Fatal("connections are also trimmed by libp2p")
	}
}

func TestConnectionsPerAddress(t *testing.T) {
	for _, tc := range []struct {
		name, address string
		settings      map[string]string
		want          int
	}{
		{"default IPv4", "/ip4/192.0.2.1", map[string]string{}, 8},
		{"default IPv6", "/ip6/2001:db8::1", map[string]string{}, 8},
		{"configured IPv4", "/ip4/192.0.2.1", map[string]string{"GALBEN_P2P_MAX_PEERS_PER_IP": "50"}, 50},
		{"configured IPv6", "/ip6/2001:db8::1", map[string]string{"GALBEN_P2P_MAX_PEERS_PER_IP": "50"}, 50},
		{"outbound IPv6 subnet", "/ip6/2001:db8::1", map[string]string{"GALBEN_P2P_MAX_OUTBOUND_PEERS_PER_IPV6_SUBNET": "12"}, 12},
		{"IPv4 ignores the IPv6 subnet", "/ip4/192.0.2.1", map[string]string{"GALBEN_P2P_MAX_OUTBOUND_PEERS_PER_IPV6_SUBNET": "12"}, 8},
		{"more than all peers", "/ip4/192.0.2.1", map[string]string{"GALBEN_P2P_MAX_PEERS_PER_IP": "2147483647"}, 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := limitedHost(t, tc.settings).Network().ResourceManager()
			address := ma.StringCast(tc.address + "/udp/28444/quic-v1")
			got := 0
			for ; got <= tc.want; got++ {
				conn, err := manager.OpenConnection(network.DirInbound, false, address)
				if err != nil {
					break
				}
				if err = conn.SetPeer(peer.ID(fmt.Sprintf("peer %d", got))); err != nil {
					t.Fatal(err)
				}
			}
			if got != tc.want {
				t.Fatal(got, tc.want)
			}
		})
	}
}

// Reconnections from one address share a rate that follows the same setting.
func TestConnectionRatePerAddress(t *testing.T) {
	for _, address := range []string{"/ip4/192.0.2.1", "/ip6/2001:db8::1"} {
		for setting, want := range map[string]int{"2": 16, "50": 100} {
			manager := limitedHost(t, map[string]string{"GALBEN_P2P_MAX_PEERS_PER_IP": setting}).Network().ResourceManager()
			start, got := time.Now(), 0
			for ; got <= 2*want; got++ {
				conn, err := manager.OpenConnection(network.DirInbound, false, ma.StringCast(address+"/udp/28444/quic-v1"))
				if err != nil {
					break
				}
				conn.Done()
			}
			// Tokens refill once every few seconds at most.
			if got < want || got > want+1+int(2*time.Since(start).Seconds()) {
				t.Fatal(address, setting, got)
			}
		}
	}
	manager := limitedHost(t, map[string]string{"GALBEN_P2P_MAX_PEERS_PER_IP": "50"}).Network().ResourceManager()
	for i := range 200 {
		conn, err := manager.OpenConnection(network.DirInbound, false, ma.StringCast("/ip4/127.0.0.1/udp/28444/quic-v1"))
		if err != nil {
			t.Fatal("loopback limited", i, err)
		}
		conn.Done()
	}
}

func TestTransferSettings(t *testing.T) {
	h := limitedHost(t, map[string]string{"GALBEN_P2P_MEMORY_MIB": "1000", "GALBEN_P2P_UPLOAD_MIB_PER_SECOND": "3"})
	const total = 1000 * config.MiB
	if h.up.Limit() != 3*config.MiB || h.up.Burst() != 65536 || h.down.Limit() != rate.Inf {
		t.Fatal(h.up.Limit(), h.up.Burst(), h.down.Limit())
	}
	if h.Memory.Acquire(total+1) != nil || h.Memory.AcquireAssembly(total-65536+1) != nil {
		t.Fatal("budget above the setting")
	}
	assembly := h.Memory.AcquireAssembly(total - 65536)
	if assembly == nil {
		t.Fatal("exact assembly budget rejected")
	}
	reply := h.Memory.Acquire(65536)
	if reply == nil || h.Memory.Acquire(1) != nil {
		t.Fatal("no memory left for control messages")
	}
	reply()
	assembly()
	if used, duplicates := h.Memory.Stats(); used != 0 || duplicates != 0 {
		t.Fatal(used, duplicates)
	}
	c := h.cfg
	c.ListenAddress = "localhost"
	if _, err := New(c, nil); err == nil {
		t.Fatal("invalid listen address accepted")
	}
}

// These checks keep a local-only node off every external interface.
func TestLocalSockets(t *testing.T) {
	for _, tc := range []struct {
		network string
		address *net.UDPAddr
		want    string
	}{
		{"udp4", &net.UDPAddr{IP: net.IPv4zero}, "127.0.0.1"},
		{"udp6", &net.UDPAddr{IP: net.IPv6unspecified}, "::1"},
		{"udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, "127.0.0.1"},
		{"udp4", nil, ""},
		{"udp", &net.UDPAddr{IP: net.IPv4zero}, ""},
		{"udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 28444}, ""},
		{"udp6", &net.UDPAddr{IP: net.IPv6unspecified, Port: 28444}, ""},
		{"udp4", &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1)}, ""},
		{"udp6", &net.UDPAddr{IP: net.ParseIP("2001:db8::1")}, ""},
	} {
		conn, err := localListenUDP(tc.network, tc.address)
		if tc.want == "" {
			if err == nil || !strings.Contains(err.Error(), "UDP") && !strings.Contains(err.Error(), "local-only") {
				t.Fatal(tc, err)
			}
			continue
		}
		if err != nil {
			if tc.network == "udp6" {
				t.Log("IPv6 loopback unavailable", err)
				continue
			}
			t.Fatal(tc, err)
		}
		if got := conn.LocalAddr().(*net.UDPAddr); got.IP.String() != tc.want || got.Port == 0 {
			t.Fatal(tc, got)
		}
		conn.Close()
	}
	for _, tc := range []struct{ destination, want string }{
		{"127.0.0.1", "127.0.0.1"}, {"127.0.0.2", "127.0.0.1"}, {"::1", "::1"}, {"192.0.2.1", ""}, {"2001:db8::1", ""}, {"0.0.0.0", ""},
	} {
		ip, err := localSourceIP{}.PreferredSourceIPForDestination(&net.UDPAddr{IP: net.ParseIP(tc.destination), Port: 1})
		if tc.want == "" && err == nil || tc.want != "" && (err != nil || ip.String() != tc.want) {
			t.Fatal(tc, ip, err)
		}
	}
	if _, err := (localSourceIP{}).PreferredSourceIPForDestination(nil); err == nil {
		t.Fatal("missing destination accepted")
	}
}
