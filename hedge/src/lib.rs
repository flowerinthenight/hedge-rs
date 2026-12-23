//! A cluster membership and fleet orchestration Rust library built on
//! [spindle-rs](https://github.com/flowerinthenight/spindle-rs), supporting two
//! backends behind Cargo features:
//!
//! - `spanner` (default): [Cloud Spanner](https://cloud.google.com/spanner/) and TrueTime.
//! - `clockbound`: PostgreSQL (including Aurora PostgreSQL and Aurora DSQL) and
//!   [AWS ClockBound](https://github.com/aws/clock-bound) 3.0.
//!
//! Ported features include:
//!
//! - Dynamic cluster membership tracking with `members()` and `members_changed_handler`.
//! - Leader election with monotonic fencing tokens and cancellable leader tokens.
//! - Unary leader-routed `send()` using persistent pooled TCP connections.
//! - Concurrent pooled `broadcast()` with optional node targeting and timeout overrides.

pub mod common;
mod core;
mod pool;
mod protocol;

pub use common::{
    BroadcastArgs, BroadcastOutput, Error, LeaderCallback, LeaderState, MembersChangedHandler, MsgHandler,
};

#[cfg(feature = "spanner")]
pub mod spanner;
#[cfg(feature = "spanner")]
pub use spanner::{Op, OpBuilder};

#[cfg(feature = "clockbound")]
pub mod clockbound;
