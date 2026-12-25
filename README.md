# galben-p2p-transport

Provides the transport layer for Galben P2P requests and responses over libp2p.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/p2p/transport`).

## Features

- Stream handling and request deadlines
- Message reception and remote error handling
- Memory budgeting and peer fault reporting

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The related Galben modules in sibling directories, using the shared Go workspace.

## Testing

Run from this repository directory:

```sh
go test ./...
```

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
