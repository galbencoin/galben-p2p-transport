// Requests over real streams, with their deadlines and progress rules.

package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/peers"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

type exchangeStream struct {
	network.Stream
	input             bytes.Reader
	output            bytes.Buffer
	readEnd, writeEnd time.Time
	closed, half      bool
	reset             chan struct{}
	read              func([]byte) (int, error)
	write             func([]byte) (int, error)
}

func (s *exchangeStream) SetDeadline(d time.Time) error      { s.readEnd, s.writeEnd = d, d; return nil }
func (s *exchangeStream) SetReadDeadline(d time.Time) error  { s.readEnd = d; return nil }
func (s *exchangeStream) SetWriteDeadline(d time.Time) error { s.writeEnd = d; return nil }
func (s *exchangeStream) Read(b []byte) (int, error) {
	if s.read != nil {
		return s.read(b)
	}
	return s.input.Read(b)
}
func (s *exchangeStream) Write(b []byte) (int, error) {
	if s.write != nil {
		return s.write(b)
	}
	return s.output.Write(b)
}
func (s *exchangeStream) CloseWrite() error { s.half = true; return nil }
func (s *exchangeStream) Close() error      { s.closed = true; return nil }
func (s *exchangeStream) Reset() error {
	select {
	case s.reset <- struct{}{}:
	default:
	}
	return nil
}

type exchangeHost struct {
	host.Host
	stream *exchangeStream
	net    *exchangeNetwork
}
type exchangeNetwork struct {
	network.Network
	closed peer.ID
}

func (n *exchangeNetwork) ClosePeer(id peer.ID) error { n.closed = id; return nil }
func (h *exchangeHost) Network() network.Network      { return h.net }
func (h *exchangeHost) NewStream(context.Context, peer.ID, ...protocol.ID) (network.Stream, error) {
	return h.stream, nil
}
func exchange(data []byte) (*Transport, *exchangeStream) {
	s := &exchangeStream{reset: make(chan struct{}, 1)}
	s.input.Reset(data)
	c := config.P2P{BlockDownloadIdleTimeoutSeconds: 1, BlockDownloadTimeoutSeconds: 60, HeadersTimeoutSeconds: 15, TransactionTimeoutSeconds: 10}
	return &Transport{Host: &exchangeHost{stream: s, net: &exchangeNetwork{}}, Memory: NewBudget(1 << 20), Guard: peers.New(c), cfg: c, up: limiter(0), down: limiter(0)}, s
}
func wire(k byte, b []byte) []byte {
	return append(p2p.BE.AppendUint32([]byte{k}, uint32(len(b))), b...)
}

func TestRequestContracts(t *testing.T) {
	body := make([]byte, p2p.StatusPayloadSize)
	good := wire(p2p.MessageStatus, body)
	for _, tc := range []struct {
		name string
		data []byte
		want error
	}{
		{"success", good, nil},
		{"truncated", good[:len(good)-1], io.ErrUnexpectedEOF},
		{"trailing", append(bytes.Clone(good), 0), p2p.ErrInvalid},
		{"wrong type", wire(p2p.MessageHeaders, []byte{0, 0}), p2p.ErrInvalid},
		{"remote", wire(p2p.MessageError, []byte{p2p.ErrorNotFound}), RemoteError(p2p.ErrorNotFound)},
		{"invalid code", wire(p2p.MessageError, []byte{7}), p2p.ErrInvalid},
		{"oversized", p2p.BE.AppendUint32([]byte{p2p.MessageStatus}, 1<<30), p2p.ErrLimit},
		{"busy", good, p2p.ErrBusy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr, s := exchange(tc.data)
			if tc.want == p2p.ErrBusy {
				tr.Memory = NewBudget(1)
			}
			data, release, err := tr.Request(t.Context(), "remote", p2p.MessageStatus, body)
			if !errors.Is(err, tc.want) || !s.closed || !s.half || !bytes.Equal(s.output.Bytes(), good) {
				t.Fatal(err)
			}
			if err == nil {
				if used, _ := tr.Memory.Stats(); used != int64(len(body)) || !bytes.Equal(data, body) {
					t.Fatal(used)
				}
				release()
			} else if release != nil || len(s.reset) == 0 {
				t.Fatal("failed stream retained")
			}
			if used, dups := tr.Memory.Stats(); used != 0 || dups != 0 {
				t.Fatal(used, dups)
			}
		})
	}
	tr, _ := exchange(nil)
	if _, _, err := tr.Request(t.Context(), "remote", 255, nil); !errors.Is(err, p2p.ErrInvalid) {
		t.Fatal(err)
	}
	tr.Fault("remote", 30)
	tr.Fault("remote", 20)
	if tr.Network().(*exchangeNetwork).closed != "remote" {
		t.Fatal("missing disconnect")
	}
}
func TestReadPolicies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, x := range p2p.Exchanges {
			tr, s := exchange(nil)
			duration := tr.Timeout(x.Request)
			ctx, cancel := context.WithTimeout(t.Context(), duration)
			_, _, _ = tr.Wrap(ctx, s).Receive(x.Response, true)
			if x.Response == p2p.MessageBlock {
				duration = time.Second
			}
			if time.Until(s.readEnd) != duration {
				t.Fatal(x, time.Until(s.readEnd))
			}
			cancel()
		}
		tr, s := exchange(wire(p2p.MessageGetBlock, make([]byte, 64)))
		stream := tr.Wrap(context.Background(), s)
		_, free, err := stream.Receive(p2p.MessageGetBlock, false)
		if err != nil || time.Until(s.readEnd) != 10*time.Second {
			t.Fatal(err)
		}
		free()
		time.Sleep(11 * time.Second)
		s.write = func(b []byte) (int, error) {
			if time.Until(s.writeEnd) != time.Second {
				t.Fatal("incorrect write window")
			}
			time.Sleep(500 * time.Millisecond)
			return len(b), nil
		}
		if n, e := stream.Write(make([]byte, 32768)); n != 32768 || e != nil {
			t.Fatal(n, e)
		}
		s.write = func(b []byte) (int, error) { time.Sleep(time.Until(s.writeEnd)); return 0, os.ErrDeadlineExceeded }
		if _, e := stream.Write([]byte{1}); !errors.Is(e, os.ErrDeadlineExceeded) {
			t.Fatal(e)
		}
		s.write = func(b []byte) (int, error) { return 0, nil }
		if _, e := stream.Write([]byte{1}); !errors.Is(e, io.ErrShortWrite) {
			t.Fatal(e)
		}
	})
}
func TestBlockProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, chunk := range []int{0, 1, 8192, 65536} {
			tr, s := exchange(wire(p2p.MessageBlock, make([]byte, max(block.FixedSize, 16385))))
			start := time.Now()
			s.read = func(b []byte) (int, error) {
				if s.input.Len() == 0 {
					return 0, io.EOF
				}
				if chunk == 0 || time.Until(s.readEnd) <= 250*time.Millisecond {
					time.Sleep(time.Until(s.readEnd))
					return 0, os.ErrDeadlineExceeded
				}
				time.Sleep(250 * time.Millisecond)
				return s.input.Read(b[:min(chunk, len(b))])
			}
			_, free, err := tr.Request(t.Context(), "remote", p2p.MessageGetBlock, make([]byte, 64))
			if chunk < 8192 {
				if !errors.Is(err, ErrBlockProgress) || time.Since(start) != time.Second {
					t.Fatal(chunk, err, time.Since(start))
				}
			} else if err != nil {
				t.Fatal(err)
			} else {
				free()
			}
			if used, dup := tr.Memory.Stats(); used != 0 || dup != 0 {
				t.Fatal(used, dup)
			}
		}
	})
}
func TestRequestCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
			tr, s := exchange(nil)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			s.read = func([]byte) (int, error) {
				if cause == context.Canceled {
					cancel()
				}
				<-s.reset
				return 0, io.ErrClosedPipe
			}
			_, _, err := tr.Request(ctx, "remote", p2p.MessageStatus, make([]byte, p2p.StatusPayloadSize))
			cancel()
			if !errors.Is(err, cause) || !errors.Is(err, io.ErrClosedPipe) {
				t.Fatal(err)
			}
		}
	})
}

func TestLocalRateWaitAndGlobalDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr, s := exchange(wire(p2p.MessageBlock, make([]byte, block.FixedSize)))
		tr.down = limiter(1)
		// Other local downloads have already reserved two seconds of tokens.
		for range 33 {
			tr.down.ReserveN(time.Now(), 65536)
		}
		start := time.Now()
		_, release, err := tr.Request(t.Context(), "remote", p2p.MessageGetBlock, make([]byte, 64))
		if err != nil {
			t.Fatal(err)
		}
		release()
		if time.Since(start) < 2*time.Second || !s.readEnd.After(time.Now()) {
			t.Fatal("rate wait charged to peer")
		}
		tr, s = exchange(nil)
		s.read = func([]byte) (int, error) {
			time.Sleep(time.Until(s.readEnd))
			return 0, os.ErrDeadlineExceeded
		}
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		_, _, err = tr.Request(ctx, "remote", p2p.MessageGetBlock, make([]byte, 64))
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrBlockProgress) {
			t.Fatal(err)
		}
	})
}
