# Changelog

## [0.2.0](https://github.com/the-protobuf-project/runtime-rs/compare/grpc/v0.1.0...grpc/v0.2.0) (2026-12-26)


### ⚠ BREAKING CHANGES

* **grpc:** the REST gateway is the `tpp-transcode` crate of this repository. Regenerate the routes with protoc-gen-transcode v0.3.0.

### Features

* **grpc:** serve a gateway's streaming methods over WebSocket, behind the default `websocket` feature; a stop ends the open calls with a status
* **transcode:** serve a gRPC service as REST and WebSocket ([#119](https://github.com/the-protobuf-project/runtime-rs/issues/119)) ([1f609f1](https://github.com/the-protobuf-project/runtime-rs/commit/1f609f1))

## 0.1.0 (2026-12-05)


### Features

* add grpc hybrid server and agents runtime ([121eece](https://github.com/the-protobuf-project/runtime-rs/commit/121eece1fc3a6dc2436cbae98ba1183c499666a3))
* add Unix socket support for MCP server and enhance host validation ([e52e865](https://github.com/the-protobuf-project/runtime-rs/commit/e52e86576b7403ef532f1a2ec084da75f7fd7709))
* add Unix socket support for MCP server and enhance host validation ([70657d5](https://github.com/the-protobuf-project/runtime-rs/commit/70657d5f3c514c454ed9962a2efeb32c879ca920))
* **agents,grpc:** A2A gRPC transport, ServerConfig/start_server, and HybridServer A2A options ([214699c](https://github.com/the-protobuf-project/runtime-rs/commit/214699cadb2632dd9bcbd7eec91e44b4778ddba6))
* enhance gRPC server with improved connection handling and request validation ([05c14c2](https://github.com/the-protobuf-project/runtime-rs/commit/05c14c27c544040465fc7df1b6e142e2905bdbfb))
* enhance telemetry and server options for gRPC ([cb5e59e](https://github.com/the-protobuf-project/runtime-rs/commit/cb5e59e49737d8aec549ecc9f4e7e78b11d40f9f))
* **grpc:** add CORS, observability, stream interceptors and validation-last ([621ad17](https://github.com/the-protobuf-project/runtime-rs/commit/621ad1772e0c54021f6b80dd39806fe13a68151d))
* **grpc:** Connect server, client and bidi streaming ([#79](https://github.com/the-protobuf-project/runtime-rs/issues/79)) ([1949bda](https://github.com/the-protobuf-project/runtime-rs/commit/1949bda3374064f5874d6ddffc5c828bc3b4f439))
* **grpc:** port validation, validation hints, problem, idempotency, hints and status helpers ([3359d28](https://github.com/the-protobuf-project/runtime-rs/commit/3359d28379ae62fd358c315695ecac70c88c087a))
* **grpc:** serve Connect unary calls with with_connect ([#78](https://github.com/the-protobuf-project/runtime-rs/issues/78)) ([3aa5ff0](https://github.com/the-protobuf-project/runtime-rs/commit/3aa5ff00b50907d2aaad0878b97ae88800005f16))
* **grpc:** servicex, the runtime the generated services use; the hybrid server behind a default feature ([4f874fd](https://github.com/the-protobuf-project/runtime-rs/commit/4f874fdd2ae34759c0d57a5bc9f036bf6f387fff))
* **grpc:** servicex, the runtime the generated services use; the hybrid server behind a default feature ([b3d7ddd](https://github.com/the-protobuf-project/runtime-rs/commit/b3d7ddde3f54c29f749d2fb5869c6092ef40065c))
* **grpc:** validate with protovalidate-rs ([9a69a7c](https://github.com/the-protobuf-project/runtime-rs/commit/9a69a7ccd25d5b7a775d109fe4e6a839817a4111))
* **grpc:** validate with protovalidate-rs ([b213188](https://github.com/the-protobuf-project/runtime-rs/commit/b213188033346c9ff4552d4a77a3809bd541abda))
* Implement InfluxDB driver and associated modules ([7d42bd4](https://github.com/the-protobuf-project/runtime-rs/commit/7d42bd4b3a276e8293b305723293bb970399fdb8))
* **mcp:** bring agents::mcp and agents::shared to parity with runtime-go, add HybridServer MCP options ([f857ac0](https://github.com/the-protobuf-project/runtime-rs/commit/f857ac058e693f4edc1fb0c9c982884f281c0b72))
* **opcua:** implement NodeRef and parsing for OPC UA node IDs ([cd964c5](https://github.com/the-protobuf-project/runtime-rs/commit/cd964c53b626bca554f49ebf3f7d1c785f5fb297))


### Bug Fixes

* **grpc:** enforce Connect deadlines, and stream Connect calls over HTTP/3 ([#80](https://github.com/the-protobuf-project/runtime-rs/issues/80)) ([9ce90a9](https://github.com/the-protobuf-project/runtime-rs/commit/9ce90a9b771b5db463836cb4271ae0a312333118))
