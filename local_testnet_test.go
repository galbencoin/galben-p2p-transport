//go:build testnet

// Address filter of the local-only peer store.

package transport

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"galben.org/node/internal/config"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/record"
	ma "github.com/multiformats/go-multiaddr"
)

func TestLocalPeerstore(t *testing.T) {
	cfg, err := config.Load(map[string]string{"GALBEN_P2P_LOCAL_ONLY": "true"})
	if err != nil {
		t.Fatal(err)
	}
	key, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	h, err := New(cfg.P2P, key)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	remote, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id, err := peer.IDFromPrivateKey(remote)
	if err != nil {
		t.Fatal(err)
	}
	local := ma.StringCast("/ip4/127.0.0.1/tcp/28444")
	external := ma.StringCast("/ip4/192.0.2.1/tcp/28444")
	dns := ma.StringCast("/dns4/example.invalid/tcp/28444")
	ps := h.Peerstore()
	ps.AddAddr(id, external, time.Hour)
	ps.SetAddr(id, dns, time.Hour)
	ps.AddAddrs(id, []ma.Multiaddr{local, external, dns}, time.Hour)
	ps.SetAddrs(id, []ma.Multiaddr{local, external, dns}, time.Hour)
	if got := ps.Addrs(id); len(got) != 1 || !got[0].Equal(local) {
		t.Fatal(got)
	}
	cab, ok := peerstore.GetCertifiedAddrBook(ps)
	if !ok {
		t.Fatal("certified address book missing")
	}
	env, err := record.Seal(&peer.PeerRecord{PeerID: id, Addrs: []ma.Multiaddr{local, external}, Seq: 1}, remote)
	if err != nil {
		t.Fatal(err)
	}
	if accepted, err := cab.ConsumePeerRecord(env, time.Hour); err != nil || accepted {
		t.Fatal(accepted, err)
	}
	env, err = record.Seal(&peer.PeerRecord{PeerID: id, Addrs: []ma.Multiaddr{local}, Seq: 2}, remote)
	if err != nil {
		t.Fatal(err)
	}
	if accepted, err := cab.ConsumePeerRecord(env, time.Hour); err != nil || !accepted {
		t.Fatal(accepted, err)
	}
	ps.ClearAddrs(id)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := h.Connect(ctx, peer.AddrInfo{ID: id, Addrs: []ma.Multiaddr{external, dns}}); err == nil || len(ps.Addrs(id)) != 0 {
		t.Fatal("external dial candidate", err, ps.Addrs(id))
	}
}
