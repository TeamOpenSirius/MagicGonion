# MagicGonion

[![CI](https://github.com/TeamOpenSirius/MagicGonion/actions/workflows/ci.yml/badge.svg)](https://github.com/TeamOpenSirius/MagicGonion/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/TeamOpenSirius/MagicGonion.svg)](https://pkg.go.dev/github.com/TeamOpenSirius/MagicGonion)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Pure Go server-side implementation of Cysharp [MagicOnion](https://github.com/Cysharp/MagicOnion) over gRPC + MessagePack, targeting MagicOnion v6 server / v7 client wire compatibility.

## Features

- **StreamingHub runtime (`/{HubName}/Connect`)**:
  - `FNV1A32` method ID routing matching `MagicOnion.Internal.FNV1A32.GetHashCode`.
  - `DynamicArgumentTuple` argument encoding/decoding (0-arg `nil`, 1-arg direct value, N-arg MessagePack array).
  - Request, response (`[msgId, methodId, result]`), error (`[msgId, code, detail, message]`), and server-push broadcast (`[methodId, args]`) framing.
  - Non-blocking per-connection outbound queue, `OnConnecting` / `OnDisconnected` lifecycle hooks, incoming gRPC metadata access, and server-side `Abort()`.
- **Room / Group broadcasting (`GroupRepository` & `Group`)**:
  - Mirrors `IGroup` / `IGroupRepository`: `Add`, `Remove`, `Broadcast`, `BroadcastExcept`, `BroadcastExceptSelf`, `BroadcastToSelf`, and `BroadcastTo`.
  - Single-serialize fan-out and automatic group cleanup on disconnect.
- **Unary RPC services (`/{ServiceName}/{MethodName}`)**:
  - `UnaryServiceBuilder` for standard MagicOnion MessagePack Unary RPCs.
- **Middleware filters & status preservation**:
  - Global and per-hub/service `StreamingHubFilter` and `UnaryFilter` chains, built-in `RecoveryHubFilter`, and `ReturnStatusError` (mirroring `ReturnStatusException`).
- **Transparent MessagePack-CSharp LZ4**:
  - Automatically decompresses `Lz4Block` (ext `99`) and `Lz4BlockArray` (ext `98`) client payloads.

## Installation

```bash
go get github.com/TeamOpenSirius/MagicGonion
```

Requires Go 1.25 or later.

## Quick Start

```go
package main

import (
	"log"
	"net"

	magicgonion "github.com/TeamOpenSirius/MagicGonion"
)

func main() {
	hub := magicgonion.NewHub("IChatHub").
		Handle("JoinAsync", func(ctx *magicgonion.HubContext) (any, error) {
			var room, user string
			if err := ctx.DecodeArgs(&room, &user); err != nil {
				return nil, err
			}
			g := ctx.Groups.Add(room, ctx.Conn)
			_ = g.BroadcastToSelf(ctx.Conn, "OnJoin", user)
			return ctx.Conn.ContextID(), nil
		})

	srv := magicgonion.NewServer(
		magicgonion.WithGlobalHubFilters(magicgonion.RecoveryHubFilter(nil)),
	)
	srv.RegisterHub(hub)

	lis, err := net.Listen("tcp", ":5000")
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(srv.Serve(lis))
}
```

## License

[MIT](LICENSE)
