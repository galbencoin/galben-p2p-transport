// Request results and progress of a slow block download.

package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/p2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

type remoteConn struct{ network.Conn }

func (remoteConn) RemotePeer() peer.ID { return "remote" }

func (s *exchangeStream) Conn() network.Conn { return remoteConn{} }

func TestDownloadLogging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		size := max(block.FixedSize, 25*8192)
		tr, s := exchange(wire(p2p.MessageBlock, make([]byte, size)))
		var logs bytes.Buffer
		tr.logger = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		s.read = func(b []byte) (int, error) {
			if s.input.Len() == 0 {
				return 0, io.EOF
			}
			time.Sleep(900 * time.Millisecond)
			return s.input.Read(b[:min(8192, len(b))])
		}
		_, free, err := tr.Request(t.Context(), "remote", p2p.MessageGetBlock, make([]byte, 64))
		if err != nil {
			t.Fatal(err)
		}
		free()
		d := json.NewDecoder(&logs)
		var percent float64
		for range int(time.Duration(size/8192) * 900 * time.Millisecond / downloadInterval) {
			var row struct {
				Level, Msg string
				Received   int `json:"received_bytes"`
				Total      int `json:"total_bytes"`
				Percent    float64
			}
			if err := d.Decode(&row); err != nil {
				t.Fatal(err)
			}
			if row.Level != "INFO" || row.Msg != "[p2p-transport] Downloading a block" || row.Total != size || row.Percent <= percent || row.Percent >= 100 {
				t.Fatal(row)
			}
			percent = row.Percent
		}
		var last struct{ Level, Msg, Exchange string }
		if err := d.Decode(&last); err != nil || last.Level != "DEBUG" || last.Msg != "[p2p-transport] Request completed" || last.Exchange == "" || d.More() || percent == 0 {
			t.Fatal(last, err, percent)
		}
	})
}

func TestCauses(t *testing.T) {
	for want, err := range map[string]error{
		"remote_not_found": RemoteError(p2p.ErrorNotFound),
		"slow_block":       ErrBlockProgress,
		"timeout":          context.DeadlineExceeded,
		"stream_error":     errors.New("dial /ip4/10.1.0.1: private"),
	} {
		if got := Cause(err); got != want {
			t.Fatal(got, want)
		}
	}
}
