# lunalink-go

[![Go Reference](https://pkg.go.dev/badge/github.com/lunasoft-llc/lunalink-go.svg)](https://pkg.go.dev/github.com/lunasoft-llc/lunalink-go)
[![Version](https://img.shields.io/github/v/tag/lunasoft-llc/lunalink-go?style=flat-square&label=version)](https://github.com/lunasoft-llc/lunalink-go/releases)
[![Go](https://img.shields.io/github/go-mod/go-version/lunasoft-llc/lunalink-go?style=flat-square&logo=go)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-22c55e?style=flat-square)](LICENSE)

A LunaLink **node** in Go: a library (`github.com/lunasoft-llc/lunalink-go`) and a small static
gateway binary (`cmd/lunalink-gateway`) for Linux edge devices. It implements protocol
revision 2.0 as a node (see `docs/PROTOCOL.md` in the LunaLink repository).

Pure Go, no cgo. The only dependency is [bbolt](https://github.com/etcd-io/bbolt) for the durable state.

## What is implemented

- Frame codec and CRC-16/CCITT-FALSE, hand-written MessagePack arrays (no maps), .NET GUID byte order,
  value encoding for DataTypes 0 to 9.
- `Hello` / `HelloAck` with capability negotiation: offers `no-compression`, `max-payload=<n>`,
  `goodbye`, `window=<n>`.
- Durable outbox in one bbolt file with a persistent `NodeSequence` (spec 8.1). A batch is deleted only
  after `TagDeltaAck` with `Accepted = true`.
- Ordered delivery: stop-and-wait, or a window when the master grants `window=<n>`, with go-back-N on a
  rejected ack. Resync baseline when the master expects a sequence the outbox no longer holds, and when the
  backlog reaches 1024 batches (spec 8.4).
- Heartbeat with `TimestampMs`, `Goodbye` on shutdown when negotiated, `Error` logging.
- Write commands (`TagWriteCmd`) with persisted idempotency by `CommandId`, expiry and `QueryOnly` (spec 9).
- TLS 1.3 with an optional client certificate.
- Reconnect loop with a fixed delay.

Not implemented: LZ4 (the node offers `no-compression`, so a conforming master never sends compressed
frames), arrays and blobs (DataTypes 10 to 13), events, browse, historian backfill, `no-crc`,
`master-delta`, snapshots and subscriptions. A frame with the `Compressed` flag is ignored.

## Install

The library is added to a Go module. In a new project, create the module first:

```
go mod init example.com/myapp
go get github.com/lunasoft-llc/lunalink-go@v0.1.0
```

Then import it as `lunalink "github.com/lunasoft-llc/lunalink-go"`.

The gateway is a program, so it is installed with `go install` (the binary goes to `$(go env GOPATH)/bin`):

```
go install github.com/lunasoft-llc/lunalink-go/cmd/lunalink-gateway@v0.1.0
```

## Library

```go
node, _ := lunalink.NewNode(lunalink.Config{
    Addr: "master:7788", NodeID: "gw-1", AuthToken: "secret",
    StorePath: "gw-1.db", Window: 16,
    OnWrite: func(tag lunalink.GUID, name string, dt int, v any) error { return nil },
})
defer node.Close()

go node.Run(ctx) // connects, replays the outbox, reconnects; sends Goodbye when ctx is cancelled

id, _ := lunalink.ParseGUID("00112233-4455-6677-8899-aabbccddeeff")
node.Publish([]lunalink.Item{{TagID: id, DataType: lunalink.TypeFloat64, Value: 21.5}})
```

`Publish` returns once the batch is durable on disk, so values survive a restart or power loss.

## Gateway

```
lunalink-gateway -config gateway.json
lunalink-gateway -master host:7788 -node-id gw-1 [-token secret] [-data gw.db] [-window 16]
```

Values come from stdin, one per line: `<tag> <value>` or `<tag>=<value>`. `<tag>` is a name from the
config or a GUID. Values that arrive within 20 ms form one batch.

```json
{
  "master": "192.168.1.10:7788",
  "nodeId": "gw-1",
  "nodeName": "Boiler room gateway",
  "authToken": "secret",
  "dataFile": "/var/lib/lunalink/gw-1.db",
  "window": 16,
  "tls": { "enabled": true, "caFile": "ca.pem", "certFile": "node.pem", "keyFile": "node.key" },
  "tags": [
    { "name": "temp", "id": "00112233-4455-6677-8899-aabbccddeeff", "type": "float32" }
  ]
}
```

Types: `bool int16 uint16 int32 uint32 float32 float64 string enum json`. Without a declared type
it is inferred. Remote writes are printed to stdout as `WRITE <tag> <value>` and acknowledged as succeeded.

## Static binaries

```
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o lunalink-gateway ./cmd/lunalink-gateway
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "-s -w" -o lunalink-gateway ./cmd/lunalink-gateway
```

## Tests

```
go test ./...
```

Unit tests cover the Appendix A test vectors, integer encodings, values and an in-process fake master
(stop-and-wait, window, go-back-N, reconnect, resync, restart, write idempotency, Goodbye).
`TestInteropDotNetMaster` runs a real .NET master (LunaLink 1.2.0 NuGet package) through the harness in
`../lunalink-python/interop/Harness` and checks in-order delivery without loss across forced reconnects.
It is skipped when `dotnet` or the built harness (`dotnet build -c Release -o bin`) is missing.
Features that need a 2.0 master (window, goodbye) are only exercised against the fake master until it is released.

## License

MIT
