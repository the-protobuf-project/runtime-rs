# Storage and telemetry test support

[Database tests](../README.md)

Small modules here are included by integration targets rather than registered
as standalone Cargo tests. They provide fixtures for boundaries whose failure
and cancellation behavior must be controllable.

| File | Use |
| --- | --- |
| `arrow.rs`, `arrow_points.rs` | Temporary capture directories, descriptors, rows, typed point model |
| `sink.rs` | Controllable batch backend for queue capacity, stalled writes, and drain tests |
| `observed_backend.rs` | Complete capability bundle used to prove instrumentation preserves every operation |
| `observability.rs` | In-memory SDK providers and exported-signal inspection |
| `observation_ingest.rs` | Producer/batch span links and queue-depth release assertions |
| `records.rs` | The `Book` descriptor and resource the record-store tests share |
| `upsert.rs` | The `Driver::upsert` case every records provider runs, through `records.rs` |
| `orm_upsert.rs` | `Driver::upsert` on each SQL engine: one statement on Postgres and SQLite, steps on MySQL |
| `repo_upsert.rs` | `Repository::upsert` (AIP-134 `allow_missing`) cases in the repository suite |
| `memory_records.rs` | In-memory records driver counting and holding `get`s, with bulk writes and a direct transaction |
| `memory_cache.rs` | tpp-cache's Aside over its in-memory driver, and a cache refusing every load |

```bash
cargo test -p tpp-database --test arrow_segments --test ingest --test observations
```

Consumers assemble a fixture, run the real wrapper/worker, trigger completion,
failure or drop, and then inspect storage results and signal exports. Keep
signal providers explicit so tests do not race process-global configuration.
Wait for worker drains before checking durable counts, and keep temp paths
isolated between independently running targets.
