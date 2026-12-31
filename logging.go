package transport

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"time"

	"galben.org/node/internal/p2p"
	"github.com/libp2p/go-libp2p/core/peer"
)

// discard receives the messages of a transport without a logger.
var discard = slog.New(slog.DiscardHandler)

// log returns the logger of the transport. It is never nil.
func (t *Transport) log() *slog.Logger {
	if t.logger == nil {
		return discard
	}
	return t.logger
}

// logRequest records the result of a request sent to a peer.
func (t *Transport) logRequest(id peer.ID, x p2p.Exchange, sent, received int, err error, elapsed time.Duration) {
	if !t.log().Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	if err != nil {
		t.log().Debug("[p2p-transport] Request failed", "peer_id", id.String(), "exchange", x.Protocol, "cause", Cause(err), "duration", elapsed)
		return
	}
	t.log().Debug("[p2p-transport] Request completed", "peer_id", id.String(), "exchange", x.Protocol, "sent_bytes", sent, "received_bytes", received, "duration", elapsed)
}

// Cause returns a stable category of a request error that is safe to log. Stream
// errors can contain addresses and arbitrary text of the dependency.
func Cause(err error) string {
	var remote RemoteError
	switch {
	case errors.As(err, &remote):
		return remote.name()
	case errors.Is(err, ErrBlockProgress):
		return "slow_block"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, p2p.ErrInvalid):
		return "invalid_payload"
	case errors.Is(err, p2p.ErrLimit):
		return "protocol_limit"
	case errors.Is(err, p2p.ErrBusy):
		return "memory_budget"
	}
	return "stream_error"
}

// name returns the stable name of a code received from a peer.
func (e RemoteError) name() string {
	switch e {
	case p2p.ErrorInvalidRequest:
		return "remote_invalid_request"
	case p2p.ErrorNotFound:
		return "remote_not_found"
	case p2p.ErrorLimitExceeded:
		return "remote_limit_exceeded"
	case p2p.ErrorIncompatibleNetwork:
		return "remote_incompatible_network"
	case p2p.ErrorUnsupportedMessage:
		return "remote_unsupported_message"
	case p2p.ErrorTemporarilyUnavailable:
		return "remote_temporarily_unavailable"
	}
	return "remote_error"
}

// downloadInterval separates two messages about the same block.
const downloadInterval = 10 * time.Second

// blockDownload measures the reception of a large payload. Only a slow
// download adds messages.
type blockDownload struct {
	total, received int
	start, last     time.Time
}

// logDownload adds n received bytes and reports the advance of a full block if
// the interval has passed.
func (s *Stream) logDownload(n int) {
	d := &s.download
	if !s.blockRead || d.total == 0 {
		return
	}
	d.received = min(d.total, d.received+n)
	now := time.Now()
	if now.Sub(d.last) < downloadInterval {
		return
	}
	d.last = now
	elapsed := now.Sub(d.start)
	s.t.log().Info("[p2p-transport] Downloading a block", "peer_id", s.Conn().RemotePeer().String(), "received_bytes", d.received, "total_bytes", d.total,
		"percent", math.Floor(float64(d.received)/float64(d.total)*10000)/100, "bytes_per_second", int64(float64(d.received)/elapsed.Seconds()), "elapsed", elapsed.Round(time.Second))
}
