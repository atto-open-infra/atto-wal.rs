# atto-wal.rs

Write-ahead logging and crash recovery. Public reusable component of [Atto Open Infra](https://github.com/atto-open-infra).

**Implemented:** one shared log with group commit, recovery and trimming, for one host. The [contract](docs/CONTRACT.md) has its rules, its limits and a comparison with SQLite. Run `cargo test`. Everything else on this page is planned, not verified.

## Architecture and interfaces

Define framed records, checksums, sequence numbers, sync policy, segment rotation, replay and truncation. Make durability acknowledgement depend on the declared flush contract.

Expose typed Rust APIs, explicit errors, versioned formats, bounded resources and cancellation/deadline propagation where applicable. Add Atto-native interfaces and stable C ABI where justified.

## Proposed dependencies

No mandatory component dependency established.

No private Atto Infra dependencies. Product control planes and billing are out of scope.

## Correctness and qualification

Recover valid prefixes, reject corruption and never silently discard acknowledged durable records. Specify failure assumptions, safety, liveness and resource bounds. Add deterministic simulation, negative tests, concurrency tests and formal models where applicable. Publish executable conformance evidence; distinguish unexecuted from passing tests.

## Security and resource management

Validate untrusted inputs, enforce authority at mutation boundaries, protect tenant data and bound memory, queues and retries. Define cleanup on cancellation and failure.

## Language policy

Rust first; progressively adopt Atto as compiler and runtime support mature. Atto guest code must be fully AOT compiled and zero-GC capable, with deterministic reclamation and single/multithread parity where applicable.

**Python is blacklisted.** No Python source, scripts, tests, benchmarks, notebooks, generators, build tooling, CI automation or Python runtime/package dependencies. Use Rust, Atto, shell or declarative tooling.

## Roadmap

1. Specify interfaces, state transitions and invariants.
2. Implement Rust reference and deterministic tests.
3. Qualify crash recovery, resource bounds and interoperability.
4. Add Atto implementations or bindings and compare conformance.
5. Publish versioned releases and reproducible benchmarks.

## Contributing

Build instructions will be published when code exists. Use pull requests and identify AI model/flavor in AI-assisted commits and PR metadata. Do not claim production readiness without evidence.

## Language-native durable computing and self-hosting

This component implements mechanisms behind public Atto core/standard-library contracts; syntax, types and effects are normative in atto-spec, not this README. Support versioned checksummed log, durable flush and replay latency. Durable actors have stable typed identities, owned heaps and optional per-actor SQLite databases; persistent state and eligible stackless continuations must be versioned and serializable. Local disk, S3/GCS and peer replication are explicit profiles with distinct failure guarantees. Never acknowledge durability before the selected contract is satisfied. Use fencing, idempotency and crash recovery; external effects are not automatically exactly once. No mandatory Kubernetes, OCI, external database or collector; integrate into a single-binary self-hosted distribution where applicable. Public components must not depend on private infrastructure.

## Implementation and telemetry gates

Rust first, progressively adopt Atto; full AOT, zero-GC capable deterministic reclamation, no interpreter fallback; JIT only for optimization/instrumentation. Python is blacklisted in source, tests, scripts, build and CI; enforce automatically. Pin dependencies, use least privilege, record AI provenance and qualify negative tests, cancellation and bounded resources. Use atto-telemetry.rs for bounded OpenTelemetry instrumentation of versioned checksummed log, durable flush and replay latency; propagate W3C context, link durable segments, redact secrets, bound metric cardinality and isolate tenants. Optional OTLP export must not compromise correctness. Distinguish proposed from implemented and verified capabilities.

### Reproduce the guarded recovery memory check

On Linux, choose a disk with at least 3 GiB free for the temporary directory.
The following builds first, then limits only the example process to 64 MiB of
virtual address space. The example writes 2,048 one-MiB payloads, syncs once,
reopens with recovery budgets, verifies every byte and prints peak resident
memory when available. It removes its temporary directory on normal exit.

```bash
cargo build --release --locked --example guarded_recovery
(ulimit -v 65536 && TMPDIR="$PWD" ./target/release/examples/guarded_recovery)
```

This is a single-stream workload with few index entries. Measure other
record sizes and key distributions separately. The limit excludes the OS
page cache and is not a general memory guarantee.
