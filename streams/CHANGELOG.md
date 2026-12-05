# Changelog

## 0.1.0 (2026-12-05)


### Features

* add README for throughput benchmarking across stream providers ([67b3014](https://github.com/the-protobuf-project/runtime-rs/commit/67b30140363d3a75dbc43145c3ce274fb760ebeb))
* add telemetry instrumentation to streams ([757e6ec](https://github.com/the-protobuf-project/runtime-rs/commit/757e6ec6122a08a454ec5fa2eeef0d19b2500823))
* add throughput benchmarks and Kafka, MQTT, NATS, RabbitMQ, Redis, and ZeroMQ connection implementations ([6f587a4](https://github.com/the-protobuf-project/runtime-rs/commit/6f587a42d19e9b94065001d0fe43cc93933b2371))
* **mqtt:** adjust default publish connections to ensure message order ([145b3c2](https://github.com/the-protobuf-project/runtime-rs/commit/145b3c27c9258b7529c64ed4db11c830eec2156d))
* **opcua:** add OPC UA PubSub support over MQTT and enhance documentation ([206875b](https://github.com/the-protobuf-project/runtime-rs/commit/206875bc7e676d4f37a148d863b946c218d16812))
* **opcua:** implement NodeRef and parsing for OPC UA node IDs ([cd964c5](https://github.com/the-protobuf-project/runtime-rs/commit/cd964c53b626bca554f49ebf3f7d1c785f5fb297))
* **opcua:** implement NodeRef and parsing for OPC UA node IDs ([129f102](https://github.com/the-protobuf-project/runtime-rs/commit/129f10237df9fa5e3cce1cbfd5f76c2ee689b556))
* **telemetry:** runtime logs at debug: operations log their start, routine results and lifecycle are debug ([befc7d5](https://github.com/the-protobuf-project/runtime-rs/commit/befc7d5780cfc7bee862f24da09a7448db2e6f14))
* **telemetry:** runtime logs at debug: operations log their start, routine results and lifecycle are debug ([1723516](https://github.com/the-protobuf-project/runtime-rs/commit/1723516f95b9b035191dcae26944ababed88008e))


### Bug Fixes

* **provider:** enhance unpacking functions for shared subjects ([129f102](https://github.com/the-protobuf-project/runtime-rs/commit/129f10237df9fa5e3cce1cbfd5f76c2ee689b556))
* resolve ambiguous instrument doc links and format docgen ([831e168](https://github.com/the-protobuf-project/runtime-rs/commit/831e168528cfd1be9a82c5d4130548395c6235e1))
* **streams:** ulid 3.0 renamed Ulid::new to Ulid::generate ([a05c453](https://github.com/the-protobuf-project/runtime-rs/commit/a05c453f67ec5c02e25c15c00a8d853efb30cc67))
* **streams:** ulid 3.0 renamed Ulid::new to Ulid::generate ([08f2407](https://github.com/the-protobuf-project/runtime-rs/commit/08f2407da512135be8aad1be45e651d671f5d00f))


### Performance Improvements

* **subject:** optimize subject matching logic ([129f102](https://github.com/the-protobuf-project/runtime-rs/commit/129f10237df9fa5e3cce1cbfd5f76c2ee689b556))
