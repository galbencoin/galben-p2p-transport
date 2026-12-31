# galben-p2p-transport

Provides the transport layer for Galben P2P requests and responses over libp2p.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/p2p/transport`).

## Features

- Stream handling and request deadlines
- Message reception and remote error handling
- Memory budgeting and peer fault reporting
- libp2p connection limits derived from the configuration
- Upload and download rate limits
- Loopback isolation for local-only testnets

## Host

`New` creates a libp2p host with QUIC v1 and TCP. TCP uses Noise for encryption and Yamux for multiplexing. Relays are disabled. The host does not listen until the caller opens its addresses.

In local-only mode the host stores and announces only loopback addresses, disables external address discovery and binds outgoing QUIC sockets to loopback. In other modes it enables AutoNAT v2.

## Connection limits

The guard from `galben-p2p-peers` applies the configured connection limits. libp2p has limits of its own, which by default depend only on the memory of the machine. `New` adjusts them so that they do not reject peers that the guard accepts:

- `MaxPeers`, `MaxInbound` and `MaxOutbound` are added to the default connection limits. The stream limits grow with `MaxPeers`.
- By default libp2p accepts 8 connections from one IPv4 address or IPv6 /56, and 64 from one IPv6 /48. These limits and the matching rates of new connections grow in proportion when `MaxPeersPerIP` exceeds 8. For IPv6, `MaxOutboundPeersPerIPv6Subnet` has the same effect. Loopback addresses have no such limit.
- libp2p does not close connections to reduce their number.

The memory and file descriptor limits remain those of libp2p, which grow with the resources of the machine. A node with hundreds of peers needs enough of both.

## Requests

`Transport.Request` sends one message on a new stream and waits for its response. It uses established connections only and never dials a peer. Release the returned memory permit when the data is no longer needed.

| Request | Deadline |
| --- | --- |
| Full block | `BlockDownloadTimeoutSeconds` (600 s by default) |
| Headers | `HeadersTimeoutSeconds` (15 s by default) |
| Transaction | `TransactionTimeoutSeconds` (10 s by default) |
| Block transactions | 5 s |
| Status, compact block, mempool page | 10 s |

An incoming request must arrive within 10 seconds or its shorter request deadline.
Only full block responses use `BlockDownloadIdleTimeoutSeconds` (30 s by default).
The receiver requires 8 KiB/s over each window, excluding local rate-limiter waits.
A short final segment and EOF can complete within the current window. The sender
applies the same window to writes of up to 8 KiB. Global deadlines still apply.
Direct exchange rate limits exclude GossipSub, discovery, ping and transport overhead.

- `ErrBlockProgress` marks a stalled full block. The service temporarily prefers other sources without assigning fault points.
- When cancellation interrupts a request, use `errors.Is` to check the context error alongside the stream error.
- An error message from the peer is returned as `RemoteError`.
- A malformed or oversized response adds 30 penalty points to the peer.
- `ErrBusy` from `galben-p2p` means that the memory budget cannot hold the message.

## Memory budget

`Budget` limits the bytes held by messages in transit. `Acquire` returns a release function, or nil if the bytes are not available. Only the first call to the release function has an effect. `AcquireAssembly` keeps 64 KiB free for status and error messages while blocks are reconstructed.

The service also reserves space for a full block's private snapshot and
decoded representation before decoding. See the [configuration guide](../galben-config/README.md#p2p-resource-settings).

## Flow

```text
client:  Request -> stream for the message type -> Write -> close the write side
           -> Receive(expected reply) -> payload and release function
server:  stream handler -> Wrap(ctx, stream) -> Receive(request) -> Write(reply)

every read:   deadline -> progress window (full blocks) -> download limiter
every write:  upload limiter -> write deadline (full blocks)
```

## Ports and adapters

| Port | Direction | Adapter |
| --- | --- | --- |
| `host.Host` from libp2p | Embedded in `Transport` | QUIC v1, and TCP with Noise and Yamux |
| `connmgr.ConnectionGater` | Outbound | `Guard` from `galben-p2p-peers` |
| `network.ResourceManager` | Outbound | Built in `limits.go` from the configuration |
| `peerstore.Peerstore` | Implemented by `localPeerstore` | Only in local-only mode, to discard external addresses |
| `io.Reader`, `io.Writer` | Implemented by `Stream` | Used by the framing functions of `galben-p2p` |
| `*slog.Logger` in `NewWithLogger` | Outbound, optional | `[p2p-transport]` messages with the result of each request and the progress of slow block downloads |

`galben-p2p-service` is the only consumer. It opens the listeners, registers the handlers and provides the private key.

### Network ports

`New` does not open sockets. The service listens on `GALBEN_P2P_PORT` (28444 by default) with these addresses:

| Protocol | Multiaddress |
| --- | --- |
| QUIC v1 over UDP | `/ip4/0.0.0.0/udp/28444/quic-v1` and `/ip6/::/udp/28444/quic-v1` |
| TCP | `/ip4/0.0.0.0/tcp/28444` and `/ip6/::/tcp/28444` |

## Example

```go
package transport_test

import (
	"context"

	"galben.org/node/internal/config"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/transport"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
)

// status connects to a peer and requests its status.
func status(ctx context.Context, c config.P2P, key crypto.PrivKey, to peer.AddrInfo, local p2p.Status) (p2p.Status, error) {
	t, err := transport.New(c, key)
	if err != nil {
		return p2p.Status{}, err
	}
	defer t.Close()
	// Request never dials, so connect first.
	if err := t.Connect(ctx, to); err != nil {
		return p2p.Status{}, err
	}
	raw, release, err := t.Request(ctx, to.ID, p2p.MessageStatus, local.Bytes())
	if err != nil {
		return p2p.Status{}, err
	}
	defer release()
	return p2p.ParseStatus(raw)
}
```

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The Galben module versions pinned in `go.mod`, from the module cache or a configured proxy. To work on several modules together, add their sibling checkouts to a local Go workspace.
- The libp2p modules pinned in `go.mod`.

## Build

This is a library, so `go build` only checks that it compiles. Build it once for each profile:

```sh
go build ./...
go build -tags=testnet ./...
```

## Testing

To create a new local workspace from the parent of the sibling repositories, run

```sh
go work init
for module in galben-*/go.mod; do
    go work use "./${module%/go.mod}"
done
```

Run both build profiles from this repository directory:

```sh
go test ./...
go test -tags=testnet ./...
```

The testnet profile adds the local-only address tests.

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
