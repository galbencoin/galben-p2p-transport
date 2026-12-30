package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"

	"galben.org/node/internal/config"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/peers"
	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/connmgr"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/host/peerstore/pstoremem"
	"github.com/libp2p/go-libp2p/p2p/muxer/yamux"
	"github.com/libp2p/go-libp2p/p2p/security/noise"
	quic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/quicreuse"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	"golang.org/x/time/rate"
)

type RemoteError byte

func (e RemoteError) Error() string { return fmt.Sprintf("remote P2P error %d", e) }

type Budget struct {
	capacity              int64
	available, duplicates atomic.Int64
}

func NewBudget(n int64) *Budget {
	b := &Budget{capacity: max(0, n)}
	b.available.Store(b.capacity)
	return b
}

// Acquire returns a transferable permit. Only its first release restores bytes.
func (b *Budget) Acquire(n int) func() {
	return b.acquire(n, 0)
}

// Keep space for status and error messages while assembling compact blocks.
func (b *Budget) AcquireAssembly(n int) func() { return b.acquire(n, 64<<10) }

func (b *Budget) acquire(n int, margin int64) func() {
	for {
		left := b.available.Load()
		if n < 0 || left-margin < int64(n) {
			return nil
		}
		if b.available.CompareAndSwap(left, left-int64(n)) {
			break
		}
	}
	var returned atomic.Bool
	return func() {
		if returned.Swap(true) {
			b.duplicates.Add(1)
			return
		}
		b.available.Add(int64(n))
	}
}

func (b *Budget) Stats() (used, duplicates int64) {
	return b.capacity - b.available.Load(), b.duplicates.Load()
}

type Transport struct {
	host.Host
	Guard    *peers.Guard
	Memory   *Budget
	cfg      config.P2P
	up, down *rate.Limiter
}

func limiter(m int) *rate.Limiter {
	if m == 0 {
		return rate.NewLimiter(rate.Inf, 0)
	}
	return rate.NewLimiter(rate.Limit(m)*config.MiB, 65536)
}
func New(c config.P2P, k crypto.PrivKey) (*Transport, error) {
	g := peers.New(c)
	if _, err := c.ListenIPs(); err != nil {
		return nil, err
	}
	options := []libp2p.Option{libp2p.Identity(k), libp2p.NoListenAddrs, libp2p.DisableRelay(), libp2p.ConnectionGater(g), libp2p.Transport(quic.NewTransport), libp2p.Transport(tcp.NewTCPTransport), libp2p.Security(noise.ID, noise.New), libp2p.Muxer(yamux.ID, yamux.DefaultTransport)}
	var store *localPeerstore
	if c.LocalOnly {
		ps, err := pstoremem.NewPeerstore()
		if err != nil {
			return nil, err
		}
		store = &localPeerstore{Peerstore: ps, certified: ps}
		options = append(options, libp2p.Peerstore(store), libp2p.AddrsFactory(peers.LoopbackAddresses), libp2p.DisableIdentifyAddressDiscovery(), libp2p.ForceReachabilityPrivate(), libp2p.QUICReuse(quicreuse.NewConnManager, quicreuse.OverrideListenUDP(localListenUDP), quicreuse.OverrideSourceIPSelector(func() (quicreuse.SourceIPSelector, error) { return localSourceIP{}, nil })))
	} else {
		options = append(options, libp2p.EnableAutoNATv2())
	}
	manager, err := resourceManager(c)
	if err != nil {
		if store != nil {
			store.Close()
		}
		return nil, err
	}
	// The guard enforces MaxPeers, so libp2p must not trim connections itself.
	options = append(options, libp2p.ResourceManager(manager), libp2p.ConnectionManager(&connmgr.NullConnMgr{}))
	h, e := libp2p.New(options...)
	if e != nil {
		manager.Close()
		if store != nil {
			store.Close()
		}
		return nil, e
	}
	return &Transport{h, g, NewBudget(int64(c.MemoryMiB) * config.MiB), c, limiter(c.UploadMiBPerSecond), limiter(c.DownloadMiBPerSecond)}, nil
}
func (t *Transport) Timeout(k byte) time.Duration {
	n := 10
	switch k {
	case p2p.MessageGetBlock:
		n = t.cfg.BlockDownloadTimeoutSeconds
	case p2p.MessageGetHeaders:
		n = t.cfg.HeadersTimeoutSeconds
	case p2p.MessageGetTx:
		n = t.cfg.TransactionTimeoutSeconds
	case p2p.MessageGetBlockTxs:
		n = 5
	}
	return time.Duration(n) * time.Second
}
func (t *Transport) Fault(id peer.ID, n int) {
	if t.Guard.Penalize(id, n) {
		t.Network().ClosePeer(id)
	}
}

type Stream struct {
	network.Stream
	ctx                   context.Context
	t                     *Transport
	deadline              time.Time
	blockRead, blockWrite bool
	window                time.Time
	progress              int64
	setupErr              error
}

func (t *Transport) Wrap(ctx context.Context, s network.Stream) *Stream {
	end, _ := ctx.Deadline()
	return &Stream{Stream: s, ctx: ctx, t: t, deadline: end, setupErr: s.SetDeadline(end)}
}

// ErrBlockProgress distinguishes a stalled full block from a global timeout.
var ErrBlockProgress = errors.New("insufficient block download progress")

const blockBytesPerSecond = 8 << 10

func earlier(end, limit time.Time) time.Time {
	if end.IsZero() || limit.Before(end) {
		return limit
	}
	return end
}

func (s *Stream) Read(b []byte) (int, error) {
	b = b[:min(65536, len(b))]
	deadline := s.deadline
	if s.setupErr != nil {
		return 0, s.setupErr
	}
	if s.blockRead {
		if s.window.IsZero() {
			s.window = time.Now().Add(time.Duration(s.t.cfg.BlockDownloadIdleTimeoutSeconds) * time.Second)
		}
		deadline = earlier(deadline, s.window)
		if deadline == s.window && deadline != s.deadline && !time.Now().Before(deadline) {
			return 0, ErrBlockProgress
		}
	}
	if err := s.SetReadDeadline(deadline); err != nil {
		return 0, err
	}
	n, err := s.Stream.Read(b)
	var timeout net.Error
	if s.blockRead && deadline == s.window && deadline != s.deadline && errors.As(err, &timeout) && timeout.Timeout() && s.ctx.Err() == nil {
		err = errors.Join(ErrBlockProgress, err)
	}
	if n > 0 {
		var before time.Time
		if s.blockRead {
			before = time.Now()
		}
		if waitErr := s.t.down.WaitN(s.ctx, n); waitErr != nil {
			return 0, errors.Join(err, waitErr)
		}
		if s.blockRead {
			// Local rate limiting does not consume the remote progress window.
			s.window = s.window.Add(time.Since(before))
			s.progress += int64(n)
			if s.progress >= blockBytesPerSecond*int64(s.t.cfg.BlockDownloadIdleTimeoutSeconds) {
				s.progress = 0
				s.window = time.Time{}
			}
		}
	}
	return n, err
}
func (s *Stream) Write(b []byte) (int, error) {
	if s.setupErr != nil {
		return 0, s.setupErr
	}
	total := 0
	for len(b) > 0 {
		n := min(len(b), 65536)
		if s.blockWrite {
			n = min(n, blockBytesPerSecond)
		}
		if e := s.t.up.WaitN(s.ctx, n); e != nil {
			return total, e
		}
		if s.blockWrite {
			end, _ := s.ctx.Deadline()
			idle := time.Now().Add(time.Duration(s.t.cfg.BlockDownloadIdleTimeoutSeconds) * time.Second)
			if err := s.SetWriteDeadline(earlier(end, idle)); err != nil {
				return total, err
			}
		}
		k, e := s.Stream.Write(b[:n])
		total += k
		if e != nil {
			return total, e
		}
		if n != k {
			return total, io.ErrShortWrite
		}
		b = b[n:]
	}
	return total, nil
}

// The peer half-closes its write side after the single frame.
func (s *Stream) Receive(expected byte, reply bool) ([]byte, func(), error) {
	s.blockRead = reply && expected == p2p.MessageBlock
	s.blockWrite = !reply && expected == p2p.MessageGetBlock
	if !reply {
		s.deadline = earlier(s.deadline, time.Now().Add(10*time.Second))
	}
	k, n, e := p2p.ReadHeader(s)
	if k != 0 && k != expected && !(reply && k == p2p.MessageError) {
		if reply {
			return nil, nil, p2p.ErrInvalid
		}
		return nil, nil, RemoteError(p2p.ErrorUnsupportedMessage)
	}
	if e != nil {
		return nil, nil, e
	}
	done := s.t.Memory.Acquire(n)
	if done == nil {
		return nil, nil, p2p.ErrBusy
	}

	p := make([]byte, n)
	if _, e = io.ReadFull(s, p); e != nil {
		done()
		return nil, nil, e
	}
	var extra [1]byte
	if count, end := s.Read(extra[:]); count != 0 || end != io.EOF {
		if count == 0 && end != nil {
			done()
			return nil, nil, end
		}
		done()
		return nil, nil, p2p.ErrInvalid
	}
	if reply && k == p2p.MessageError {
		defer done()
		if p[0] < 1 || p[0] > 6 {
			return nil, nil, p2p.ErrInvalid
		}
		return nil, nil, RemoteError(p[0])
	}
	return p, done, nil
}
func (t *Transport) Request(ctx context.Context, id peer.ID, k byte, b []byte) (payload []byte, release func(), err error) {
	x := p2p.Lookup(k)
	if x.Request == 0 {
		return nil, nil, p2p.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(network.WithNoDial(ctx, "established sessions only"), t.Timeout(k))
	defer cancel()
	defer func() {
		if err == nil {
			return
		}
		cause := ctx.Err()
		// The stream deadline can fire before the context timer is scheduled.
		var timeout net.Error
		if end, ok := ctx.Deadline(); cause == nil && ok && !time.Now().Before(end) && errors.As(err, &timeout) && timeout.Timeout() {
			cause = context.DeadlineExceeded
		}
		if cause != nil && !errors.Is(err, cause) {
			err = errors.Join(err, cause)
		}
	}()
	stream, e := t.NewStream(ctx, id, protocol.ID(x.Protocol))
	if e != nil {
		return nil, nil, e
	}
	s := t.Wrap(ctx, stream)
	defer s.Close()
	stop := context.AfterFunc(ctx, func() { stream.Reset() })
	defer stop()
	if e = p2p.Write(s, k, b); e == nil {
		e = s.CloseWrite()
	}
	if e != nil {
		s.Reset()
		return nil, nil, e
	}
	data, done, e := s.Receive(x.Response, true)
	if e != nil {
		s.Reset()
		if errors.Is(e, p2p.ErrInvalid) || errors.Is(e, p2p.ErrLimit) {
			t.Fault(id, 30)
		}
	}
	return data, done, e
}
