# Changelog

## [0.1.1](https://github.com/the-protobuf-project/runtime-rs/compare/database/v0.1.0...database/v0.1.1) (2026-12-09)


### Bug Fixes

* **database:** optional Arrow and telemetry, upsert, coalesced Tauri store saves ([#109](https://github.com/the-protobuf-project/runtime-rs/issues/109)) ([09dd48c](https://github.com/the-protobuf-project/runtime-rs/commit/09dd48c1e4b0599db919479e2393e890fb93a719))

## 0.1.0 (2026-12-05)


### Features

* Cloudflare D1, Workers KV and CDN purge ([#66](https://github.com/the-protobuf-project/runtime-rs/issues/66)) ([fb59152](https://github.com/the-protobuf-project/runtime-rs/commit/fb59152f10f00b27058bb6b0005f3dbd79a6fa54))
* **cursor:** improve SHA256 hex encoding in scope function and add test ([d1090a1](https://github.com/the-protobuf-project/runtime-rs/commit/d1090a1a9e7a7ed51331e412ff60a899e05ea8a3))
* **database:** cached, a read-through cache over records, ported from runtime-go's database/cached ([e1e70ca](https://github.com/the-protobuf-project/runtime-rs/commit/e1e70ca29a409221ecaa46787de3f608cdfa045e))
* **database:** D1Client's SQL is public, without proto ([#74](https://github.com/the-protobuf-project/runtime-rs/issues/74)) ([7760d3f](https://github.com/the-protobuf-project/runtime-rs/commit/7760d3fd1039ee959bb4fbd4bc7d0824a8b5e6c1))
* **database:** full AIP-160 record filters on every provider ([1e309fb](https://github.com/the-protobuf-project/runtime-rs/commit/1e309fb671d5cc12043214e378ecaf164942d2d8))
* **database:** Go parity for repository writes and parent-scoped lists ([ee40397](https://github.com/the-protobuf-project/runtime-rs/commit/ee40397ce30661879667f01b79e8983cf3933348))
* **database:** implement RecordsRepository over any records provider ([823326c](https://github.com/the-protobuf-project/runtime-rs/commit/823326cb367502d04b109c60cf20d2b8e410816d))
* **database:** list restrictions outside the filter text; enum DDL on SQLite and MySQL ([301fc96](https://github.com/the-protobuf-project/runtime-rs/commit/301fc963109a97e87252e826754612fcbde1ff12))
* **database:** mongodb, runtime-go's MongoDB record backend ([8274549](https://github.com/the-protobuf-project/runtime-rs/commit/8274549dd4c6031b804ca1bc170fc1186db0571b))
* **database:** orm, the SQL backend of records over sqlx and sea-query ([17e0316](https://github.com/the-protobuf-project/runtime-rs/commit/17e0316f1d14a6b3b7d50c2df998cac6f0e6389a))
* **database:** proto-message records over SQL, MongoDB and Redis, with a cached layer ([0334843](https://github.com/the-protobuf-project/runtime-rs/commit/0334843d76558b0ec2dcbd13cd87faad85fe75b7))
* **database:** read record filters as protoc-gen-store's Go filterx does ([4a5d8ef](https://github.com/the-protobuf-project/runtime-rs/commit/4a5d8ef3be5402062b62f7799092e373544e916f))
* **database:** records in a Tauri store (tauri-plugin-store) ([af039cd](https://github.com/the-protobuf-project/runtime-rs/commit/af039cdc55bf812253ed8dbeded03ac42e51bcea))
* **database:** records, the proto-message record contract of runtime-go's database/store ([2305a3b](https://github.com/the-protobuf-project/runtime-rs/commit/2305a3bb2c0e37ddcba9955e9de3fd5c7e123dfb))
* **database:** redis, the records backend of runtime-go's database/redis ([084c7af](https://github.com/the-protobuf-project/runtime-rs/commit/084c7affcf8872299408d25b154f2c87c0ff169f))
* **database:** repositories for generated services, Go-matching AIP-160 filters, a cached repository ([53f2ffb](https://github.com/the-protobuf-project/runtime-rs/commit/53f2ffbfefc2caa2c02ba4d62637ede614103b17))
* **database:** repository, the typed AIP contract generated services persist through ([744f9d8](https://github.com/the-protobuf-project/runtime-rs/commit/744f9d8def459ddf3d34d7fd7189a616b2a8edb4))
* **database:** repository::cached, the generic cache in front of a Repository ([f3d353c](https://github.com/the-protobuf-project/runtime-rs/commit/f3d353c69ed227a1cc997c7ea9729a8546122192))
* **database:** seriesx, the runtime the generated time-series stores build on ([#54](https://github.com/the-protobuf-project/runtime-rs/issues/54)) ([8046dda](https://github.com/the-protobuf-project/runtime-rs/commit/8046ddaa151b183c040c7f75559722e4cee5fd03))
* **database:** tauri_store, records in a tauri-plugin-store file ([4d3c7fc](https://github.com/the-protobuf-project/runtime-rs/commit/4d3c7fc1242f01b1e8b3efd8cef96357195b4a5e))
* enhance telemetry and server options for gRPC ([cb5e59e](https://github.com/the-protobuf-project/runtime-rs/commit/cb5e59e49737d8aec549ecc9f4e7e78b11d40f9f))
* Implement InfluxDB driver and associated modules ([7d42bd4](https://github.com/the-protobuf-project/runtime-rs/commit/7d42bd4b3a276e8293b305723293bb970399fdb8))
* Implement InfluxDB driver and associated modules ([97016cf](https://github.com/the-protobuf-project/runtime-rs/commit/97016cfb47153c81be1f336b35b1fbbbf7e9020d))
* **telemetry:** add shared runtime telemetry crate and observability features ([26262a5](https://github.com/the-protobuf-project/runtime-rs/commit/26262a5e960c72f3cdb321f0a6091bc4442c0060))
* **telemetry:** records and every cache strategy observed, and a process default every crate reports through ([8b00e65](https://github.com/the-protobuf-project/runtime-rs/commit/8b00e654727df23c3cf740654533fbeaaf4e6f67))
* **telemetry:** records and every cache strategy observed, and a process default every crate reports through ([7b0b8b1](https://github.com/the-protobuf-project/runtime-rs/commit/7b0b8b116f2b4ad23a1369dd68a7fd36d534eb63))
* **telemetry:** runtime logs at debug: operations log their start, routine results and lifecycle are debug ([befc7d5](https://github.com/the-protobuf-project/runtime-rs/commit/befc7d5780cfc7bee862f24da09a7448db2e6f14))
* **telemetry:** runtime logs at debug: operations log their start, routine results and lifecycle are debug ([1723516](https://github.com/the-protobuf-project/runtime-rs/commit/1723516f95b9b035191dcae26944ababed88008e))


### Bug Fixes

* **ci:** build Tauri's mock runtime only for the tauri-store tests ([fdba8e4](https://github.com/the-protobuf-project/runtime-rs/commit/fdba8e4822fc073cbb671028b8a098064647e7e1))
* **ci:** install WebKitGTK for the Tauri store job ([625d0f2](https://github.com/the-protobuf-project/runtime-rs/commit/625d0f21c12e8d6295a7bf962b410e4e43efb12e))
* **ci:** name OpenSSL's own crates in the SQL graph test; accept the SQLite advisory until sqlx allows the fix ([b4c3e8b](https://github.com/the-protobuf-project/runtime-rs/commit/b4c3e8b4ed8f8d88b69961061d75319840454fae))
