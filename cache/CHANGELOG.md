# Changelog

## 0.1.0 (2026-12-05)


### Features

* add grpc hybrid server and agents runtime ([121eece](https://github.com/the-protobuf-project/runtime-rs/commit/121eece1fc3a6dc2436cbae98ba1183c499666a3))
* **cache:** add aside freshness helpers ([778a18b](https://github.com/the-protobuf-project/runtime-rs/commit/778a18b210fda6bcf8be6fbf28659f82be7f2758))
* **cache:** add aside load and store ([359473e](https://github.com/the-protobuf-project/runtime-rs/commit/359473e4f67ce1b681c2002d78dbcd8601be0262))
* **cache:** add aside read and invalidation ([aeacacf](https://github.com/the-protobuf-project/runtime-rs/commit/aeacacf94766cf0b7c0c2e0f39d311d4b54d9edc))
* **cache:** add Go-compatible aside envelope ([a4e40b0](https://github.com/the-protobuf-project/runtime-rs/commit/a4e40b089aced139e7f77e26aff33899b7c57555))
* **cache:** add single-flight coordination ([316c331](https://github.com/the-protobuf-project/runtime-rs/commit/316c331e8cb70c2340dc800b7392d7e70175354b))
* **cache:** add stale background refresh ([7a99497](https://github.com/the-protobuf-project/runtime-rs/commit/7a99497ecd25ba25d519ea6adc5972d7f5c6fcb4))
* **cache:** DB::under selects a sibling namespace over one backend ([83315ca](https://github.com/the-protobuf-project/runtime-rs/commit/83315ca3885fdb0a1abad198fc9521eecf7b780d))
* **cache:** define aside loader contract ([a1674eb](https://github.com/the-protobuf-project/runtime-rs/commit/a1674eb63ffbeb5363f0ef5e0b92b70bd90e0fc1))
* **cache:** integrate aside single-flight ([a11383f](https://github.com/the-protobuf-project/runtime-rs/commit/a11383ff56a438e768e1e70eafa1adea62870f7e))
* **ci:** enhance CI workflow to dynamically detect workspace crates ([64abfe4](https://github.com/the-protobuf-project/runtime-rs/commit/64abfe45d394eef58e9d1c635a18c39b7e472535))
* Cloudflare D1, Workers KV and CDN purge ([#66](https://github.com/the-protobuf-project/runtime-rs/issues/66)) ([fb59152](https://github.com/the-protobuf-project/runtime-rs/commit/fb59152f10f00b27058bb6b0005f3dbd79a6fa54))
* **database:** cached, a read-through cache over records, ported from runtime-go's database/cached ([e1e70ca](https://github.com/the-protobuf-project/runtime-rs/commit/e1e70ca29a409221ecaa46787de3f608cdfa045e))
* **database:** proto-message records over SQL, MongoDB and Redis, with a cached layer ([0334843](https://github.com/the-protobuf-project/runtime-rs/commit/0334843d76558b0ec2dcbd13cd87faad85fe75b7))
* **database:** redis, the records backend of runtime-go's database/redis ([084c7af](https://github.com/the-protobuf-project/runtime-rs/commit/084c7affcf8872299408d25b154f2c87c0ff169f))
* **database:** repositories for generated services, Go-matching AIP-160 filters, a cached repository ([53f2ffb](https://github.com/the-protobuf-project/runtime-rs/commit/53f2ffbfefc2caa2c02ba4d62637ede614103b17))
* Implement InfluxDB driver and associated modules ([7d42bd4](https://github.com/the-protobuf-project/runtime-rs/commit/7d42bd4b3a276e8293b305723293bb970399fdb8))
* **publish:** improve package directory resolution using cargo metadata ([64abfe4](https://github.com/the-protobuf-project/runtime-rs/commit/64abfe45d394eef58e9d1c635a18c39b7e472535))
* **telemetry:** add shared runtime telemetry crate and observability features ([26262a5](https://github.com/the-protobuf-project/runtime-rs/commit/26262a5e960c72f3cdb321f0a6091bc4442c0060))
* **telemetry:** records and every cache strategy observed, and a process default every crate reports through ([8b00e65](https://github.com/the-protobuf-project/runtime-rs/commit/8b00e654727df23c3cf740654533fbeaaf4e6f67))
* **telemetry:** records and every cache strategy observed, and a process default every crate reports through ([7b0b8b1](https://github.com/the-protobuf-project/runtime-rs/commit/7b0b8b116f2b4ad23a1369dd68a7fd36d534eb63))
* **telemetry:** runtime logs at debug: operations log their start, routine results and lifecycle are debug ([befc7d5](https://github.com/the-protobuf-project/runtime-rs/commit/befc7d5780cfc7bee862f24da09a7448db2e6f14))
* **telemetry:** runtime logs at debug: operations log their start, routine results and lifecycle are debug ([1723516](https://github.com/the-protobuf-project/runtime-rs/commit/1723516f95b9b035191dcae26944ababed88008e))
* update dependencies and improve Memcached client connection handling ([474c9ab](https://github.com/the-protobuf-project/runtime-rs/commit/474c9abe246f1bd0bf0e9b7c9ad9d42320e522ea))


### Bug Fixes

* **cache:** cdn behind a feature, so a cache that does not purge links no aws-lc ([#68](https://github.com/the-protobuf-project/runtime-rs/issues/68)) ([7445b07](https://github.com/the-protobuf-project/runtime-rs/commit/7445b078e8712fda6d5f8ea75bd044efa154e408))
* **cache:** ensure proper error handling and improve async operations ([64abfe4](https://github.com/the-protobuf-project/runtime-rs/commit/64abfe45d394eef58e9d1c635a18c39b7e472535))


### Performance Improvements

* **cache:** run bulk batches concurrently in list and index reads ([4aaa4bd](https://github.com/the-protobuf-project/runtime-rs/commit/4aaa4bd1c7113776a93dd4f3007038e273887cf2))
