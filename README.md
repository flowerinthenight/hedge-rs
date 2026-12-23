[![main](https://github.com/flowerinthenight/hedge-rs/actions/workflows/main.yml/badge.svg)](https://github.com/flowerinthenight/hedge-rs/actions/workflows/main.yml)
[![Crates.io](https://img.shields.io/crates/v/hedge_rs)](https://crates.io/crates/hedge_rs)

## hedge-rs

An async cluster membership and fleet orchestration Rust library built on [spindle-rs](https://github.com/flowerinthenight/spindle-rs). It supports two backends behind Cargo features:

* `spanner` (default): [Cloud Spanner](https://cloud.google.com/spanner/) and [TrueTime](https://cloud.google.com/spanner/docs/true-time-external-consistency) (recommended for GCP).
* `clockbound`: PostgreSQL (including Aurora PostgreSQL and Aurora DSQL) and [AWS ClockBound](https://github.com/aws/clock-bound) 3.0 (recommended for AWS, pure Rust with no CGO).

Features include:

* **Cluster membership tracking:** Tracks dynamic member nodes across scaling events with `members()` and `members_changed_handler`.
* **Leader election (`spindle-rs` v1.3.0):** Elects and maintains a single leader with monotonic fencing tokens and a cancellable leader `CancellationToken`.
* **Send:** Any member node can send unary messages to the current leader via `send()` over persistent pooled TCP connections.
* **Pooled Broadcast:** Any node can broadcast to all members (or a subset via `BroadcastArgs.only_send_to`) concurrently using a per-peer TCP connection pool (`broadcast_pool_size`, `broadcast_timeout`).

## Cargo features

Both backend features are optional. `spanner` is enabled by default for backwards compatibility:

```toml
# Default: Cloud Spanner only (no clock-bound or postgres deps)
hedge_rs = { git = "https://github.com/flowerinthenight/hedge-rs" }

# AWS ClockBound 3.0 + PostgreSQL only (no GCP/Spanner deps)
hedge_rs = { git = "https://github.com/flowerinthenight/hedge-rs", default-features = false, features = ["clockbound"] }

# Both backends enabled
hedge_rs = { git = "https://github.com/flowerinthenight/hedge-rs", features = ["clockbound"] }
```

## Usage (Spanner default)

```rust
use std::time::Duration;
use hedge_rs::Op;
use tokio_util::sync::CancellationToken;

let op = Op::builder()
    .db("projects/p/instances/i/databases/db")
    .table("locktable")
    .name("my-cluster")
    .id("10.0.1.10:8080")
    .duration(10)
    .sync_interval(Duration::from_secs(5))
    .leader_handler(|msg| async move { Ok(msg) })
    .broadcast_handler(|msg| async move { Ok(msg) })
    .build()?;

let cancel = CancellationToken::new();
let handle = op.run(cancel.clone()).await?;
```

## Usage (AWS ClockBound 3.0 + PostgreSQL)

```rust
use std::{sync::Arc, time::Duration};
use hedge_rs::clockbound::{ClockBoundClock, Op};
use tokio_util::sync::CancellationToken;

let clock = Arc::new(ClockBoundClock::open()?);
let op = Op::builder()
    .dsn("postgres://postgres:postgres@localhost:5432/postgres")
    .table("locktable")
    .name("my-cluster")
    .id("10.0.1.10:8080")
    .duration(10)
    .sync_interval(Duration::from_secs(5))
    .ensure_table(true)
    .clock(clock)
    .leader_handler(|msg| async move { Ok(msg) })
    .broadcast_handler(|msg| async move { Ok(msg) })
    .build()?;

let cancel = CancellationToken::new();
let handle = op.run(cancel.clone()).await?;
```

## Testing

### Unit tests (no Spanner, PostgreSQL, or ClockBound required)

Covers options, the per-peer TCP connection pool, the persistent line protocol, and a 3-node loopback TCP cluster (convergence, `send()`, pooled `broadcast()`, targeted `only_send_to`, leader failover, and dead-node eviction):

```sh
cargo test --lib
cargo test --lib --no-default-features --features clockbound
cargo test --lib --all-features
```

### PostgreSQL integration test

```sh
docker run --rm -d --name hedge-pg \
  -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=hedge \
  -p 5432:5432 postgres:16-alpine

POSTGRES_DSN="postgres://postgres:postgres@localhost:5432/hedge" \
  cargo test -p hedge_rs --no-default-features --features clockbound --test postgres_test -- --nocapture
```

### Spanner emulator integration test

```sh
docker run --rm -d --name spanner-emu \
  -p 9010:9010 -p 9020:9020 \
  gcr.io/cloud-spanner-emulator/emulator:latest

SPANNER_EMULATOR_HOST=localhost:9010 \
  cargo test -p hedge_rs --test spanner_emulator_test -- --nocapture
```

## Deployment scripts

* GCP MIGs (Spanner): [scripts/startup-gcp-mig.sh](./scripts/startup-gcp-mig.sh)
* AWS EC2 ASGs (ClockBound 3.0 + PostgreSQL): [scripts/startup-aws-asg.sh](./scripts/startup-aws-asg.sh)
