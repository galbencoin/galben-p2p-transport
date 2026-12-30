// Partial reads and deadline of a stream.

package transport

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"golang.org/x/time/rate"
)

type partialStream struct {
	network.Stream
	deadline time.Time
}

func (s *partialStream) SetReadDeadline(d time.Time) error { s.deadline = d; return nil }
func (s *partialStream) Read(b []byte) (int, error)        { return copy(b, "abc"), io.EOF }

func TestPartialDownloadAndDeadline(t *testing.T) {
	tr := &Transport{down: rate.NewLimiter(0, 65536)}
	tr.cfg.BlockDownloadIdleTimeoutSeconds = 5
	source := &partialStream{}
	s := &Stream{blockRead: true, Stream: source, t: tr, ctx: context.Background(), deadline: time.Now().Add(time.Minute)}
	before := time.Now()
	if n, err := s.Read(make([]byte, 65536)); n != 3 || err != io.EOF || tr.down.Tokens() != 65533 {
		t.Fatal(n, err, tr.down.Tokens())
	}
	if source.deadline.Before(before.Add(5*time.Second)) || source.deadline.After(time.Now().Add(5*time.Second)) {
		t.Fatal("idle deadline")
	}
	s.deadline = time.Now().Add(time.Second)
	if _, err := s.Read(make([]byte, 16)); err != io.EOF || source.deadline != s.deadline {
		t.Fatal("global deadline")
	}
}
