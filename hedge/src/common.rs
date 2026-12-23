//! Types, constants, and errors shared across all `hedge_rs` backends.

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

pub use spindle_rs::common::{LeaderCallback, LeaderState};

/// Default leader lock lease duration in seconds.
pub const DEFAULT_DURATION_SECS: u64 = 30;

/// Minimum allowed leader lock lease duration in seconds.
pub const MIN_DURATION_SECS: u64 = 5;

/// Default interval between cluster membership sync rounds.
pub const DEFAULT_SYNC_INTERVAL: Duration = Duration::from_secs(30);

/// Minimum allowed interval between cluster membership sync rounds.
pub const MIN_SYNC_INTERVAL: Duration = Duration::from_secs(2);

/// Default per-peer connection pool size for broadcasts and leader sends.
pub const DEFAULT_BROADCAST_POOL_SIZE: usize = 2;

/// Default per-node round-trip timeout for broadcasts and leader sends.
pub const DEFAULT_BROADCAST_TIMEOUT: Duration = Duration::from_secs(5);

/// Prefix applied to lock names to match Go `hedge` and `hedge-cb`.
pub const LOCK_NAME_PREFIX: &str = "hedge/spindle/lockname/";

/// Errors returned by `hedge_rs`.
#[derive(thiserror::Error, Debug)]
pub enum Error {
    /// Returned when an operation requires a running `Op`.
    #[error("hedge: not running")]
    NotRunning,

    /// Returned when no active leader is available.
    #[error("hedge: no leader available")]
    NoLeader,

    /// Returned when a peer receives a command without a registered handler.
    #[error("hedge: no message handler")]
    NoHandler,

    /// Returned when builder configuration is invalid or incomplete.
    #[error("hedge: invalid config: {0}")]
    InvalidConfig(String),

    /// Returned on TCP or I/O failures.
    #[error("hedge: io error: {0}")]
    Io(#[from] std::io::Error),

    /// Returned on wire protocol framing, decoding, or remote handler errors.
    #[error("hedge: protocol error: {0}")]
    Protocol(String),

    /// Returned on backend lock or database errors.
    #[error("hedge: backend error: {0}")]
    Backend(String),

    /// Returned when a network operation exceeds its timeout.
    #[error("hedge: operation timed out")]
    Timeout,
}

/// Async handler invoked for incoming `send()` (leader) and `broadcast()` messages.
pub type MsgHandler =
    Arc<dyn Fn(Vec<u8>) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, String>> + Send>> + Send + Sync>;

/// Async callback invoked when the tracked cluster member count changes.
/// The argument is the delta (`new_count - old_count`).
pub type MembersChangedHandler = Arc<dyn Fn(i64) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Options controlling a single `broadcast()` call.
#[derive(Clone, Debug, Default)]
pub struct BroadcastArgs {
    /// Optional subset of member IDs to target. When empty, broadcasts to all members.
    pub only_send_to: Vec<String>,
    /// Optional per-node round-trip timeout override.
    pub timeout: Option<Duration>,
}

/// Reply from a single node for a `broadcast()` call.
#[derive(Clone, Debug)]
pub struct BroadcastOutput {
    /// Member node identifier (`host:port`).
    pub id: String,
    /// Reply payload bytes when `error` is `None`.
    pub reply: Vec<u8>,
    /// Error description when the call or remote handler failed.
    pub error: Option<String>,
}

/// Ensures `name` carries the standard `hedge/spindle/lockname/` prefix.
pub fn normalize_lock_name(name: &str) -> String {
    if name.starts_with(LOCK_NAME_PREFIX) {
        name.to_string()
    } else {
        format!("{LOCK_NAME_PREFIX}{name}")
    }
}

/// Wraps an async message handler closure into a [`MsgHandler`].
pub fn wrap_msg_handler<F, Fut>(f: F) -> MsgHandler
where
    F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Vec<u8>, String>> + Send + 'static,
{
    Arc::new(move |msg| Box::pin(f(msg)))
}

/// Wraps an async members-changed closure into a [`MembersChangedHandler`].
pub fn wrap_members_handler<F, Fut>(f: F) -> MembersChangedHandler
where
    F: Fn(i64) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    Arc::new(move |diff| Box::pin(f(diff)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_lock_name_adds_prefix_once() {
        assert_eq!(normalize_lock_name("alpha"), "hedge/spindle/lockname/alpha");
        assert_eq!(
            normalize_lock_name("hedge/spindle/lockname/alpha"),
            "hedge/spindle/lockname/alpha"
        );
    }
}
