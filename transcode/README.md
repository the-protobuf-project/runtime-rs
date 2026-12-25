# tpp-transcode

Serves a gRPC service as REST and WebSocket, driven by its `google.api.http` annotations. The Rust
twin of [`runtime-go/transcode`](https://github.com/the-protobuf-project/runtime-go/tree/main/transcode).

The crate executes a route table compiled by
[`protoc-gen-transcode`](https://github.com/the-protobuf-project/transcode). It parses no
protobuf, reads no descriptors, and interprets no path templates — all of that happens at build
time, which is what keeps the two runtimes from disagreeing about what a request means.

What it answers on the wire is written down in [the protocol](https://github.com/the-protobuf-project/transcode#the-protocol);
"protocol 6.4" here and in the code is section 6.4 of it. `tpp-grpc` mounts a gateway with
`HybridServer::with_gateway`.

## Install

```bash
cargo add tpp-transcode
```

The library crate is imported as `transcode`, which is the name generated code uses.

## Features

| Feature | Default | What it adds |
| --- | --- | --- |
| `json` | yes | The protojson codec |
| `proto` | no | The binary protobuf codec |
| `websocket` | no | Streaming methods over WebSocket (protocol 6.4), on tokio |
| `full` | no | All of the above |

## WebSocket

With the `websocket` feature a streaming method is also served over WebSocket,
and a client-streaming or bidirectional one only there (protocol 6.4). Three things
are the deployment's:

- the dispatcher implements `dispatch_duplex`, and `supports_websocket` returns
  `true` for the methods it serves;
- the hyper connection is served `.with_upgrades()`, or every upgrade is refused
  with `WEBSOCKET_UNAVAILABLE`;
- on shutdown, `Gateway::shutdown` ends the open calls and
  `Gateway::websocket_closed` waits for them.

`GatewayBuilder::websocket` sets the limits, the timers and the allowed origins.
Only the request's own origin is allowed by default.

## Not grpc-gateway

This is not a port. Where [grpc-gateway] and the [AIP] corpus disagree, this
follows AIP: the AIP-193 error envelope, gateway-side validation, and a mid-
stream failure that a client can actually detect. [The protocol](https://github.com/the-protobuf-project/transcode#divergences-from-grpc-gateway)
lists every divergence.

[grpc-gateway]: https://github.com/grpc-ecosystem/grpc-gateway
[AIP]: https://google.aip.dev/
