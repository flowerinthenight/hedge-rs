//! Cluster membership and orchestration backend backed by PostgreSQL
//! (including Aurora PostgreSQL and Aurora DSQL) and AWS ClockBound 3.0.

use std::{
    future::Future,
    sync::{Arc, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use deadpool_postgres::{Config as PgConfig, Pool, Runtime};
use spindle_rs::clockbound::Lock as CbLock;
pub use spindle_rs::clockbound::{Clock, ClockBoundClock, ClockReading, ClockStatus};
use tokio::task::JoinHandle;
use tokio_postgres::NoTls;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    common::{
        BroadcastArgs, BroadcastOutput, DEFAULT_BROADCAST_POOL_SIZE, DEFAULT_BROADCAST_TIMEOUT, DEFAULT_DURATION_SECS,
        DEFAULT_SYNC_INTERVAL, Error, LeaderCallback, MIN_DURATION_SECS, MIN_SYNC_INTERVAL, MembersChangedHandler,
        MsgHandler, normalize_lock_name, wrap_members_handler, wrap_msg_handler,
    },
    core::{ClusterConfig, ClusterEngine, LeaderBackend},
};

struct PostgresBackend {
    pool: RwLock<Option<Pool>>,
    dsn: String,
    table: String,
    lock_name: String,
    id: String,
    duration: u64,
    ensure_table: bool,
    clock: Option<Arc<dyn Clock>>,
    debug: bool,
}

impl PostgresBackend {
    fn ensure_pool(&self) -> Result<Pool, Error> {
        if let Some(pool) = self.pool.read().unwrap().clone() {
            return Ok(pool);
        }
        if self.dsn.is_empty() {
            return Err(Error::InvalidConfig(
                "either a PostgreSQL pool or DSN must be provided".to_string(),
            ));
        }
        let mut cfg = PgConfig::new();
        cfg.url = Some(self.dsn.clone());
        let pool = cfg
            .create_pool(Some(Runtime::Tokio1), NoTls)
            .map_err(|e| Error::Backend(e.to_string()))?;
        *self.pool.write().unwrap() = Some(pool.clone());
        Ok(pool)
    }
}

#[async_trait]
impl LeaderBackend for PostgresBackend {
    async fn start(&self, cancel: CancellationToken, on_leader: LeaderCallback) -> Result<JoinHandle<()>, Error> {
        let pool = self.ensure_pool()?;
        let mut builder = CbLock::builder()
            .pool(pool)
            .table(self.table.clone())
            .name(self.lock_name.clone())
            .id(self.id.clone())
            .duration(self.duration)
            .ensure_table(self.ensure_table)
            .debug(self.debug)
            .leader_callback(move |lctx, state| {
                on_leader(lctx, state);
            });

        if let Some(clock) = &self.clock {
            builder = builder.clock(clock.clone());
        }

        let lock = builder.build().map_err(|e| Error::Backend(e.to_string()))?;
        lock.run(cancel).await.map_err(|e| Error::Backend(e.to_string()))
    }

    async fn current_leader(&self) -> Result<String, Error> {
        let pool = self.ensure_pool()?;
        let client = pool.get().await.map_err(|e| Error::Backend(e.to_string()))?;
        let query = format!("SELECT owner FROM {} WHERE name = $1 AND lease_until > 0", self.table);
        let row = client
            .query_opt(&query, &[&self.lock_name])
            .await
            .map_err(|e| Error::Backend(e.to_string()))?;
        match row {
            Some(r) => {
                let owner: String = r.try_get(0).map_err(|e| Error::Backend(e.to_string()))?;
                if owner.is_empty() {
                    Err(Error::NoLeader)
                } else {
                    Ok(owner)
                }
            }
            None => Err(Error::NoLeader),
        }
    }
}

/// Async cluster membership and leader election handle backed by PostgreSQL
/// and AWS ClockBound 3.0.
#[derive(Clone)]
pub struct Op {
    engine: Arc<ClusterEngine>,
}

impl Op {
    /// Returns a new [`OpBuilder`].
    pub fn builder() -> OpBuilder {
        OpBuilder::default()
    }

    /// Starts the TCP server, `spindle-rs` ClockBound lock, and membership sync loop.
    ///
    /// Cancelling `cancel` stops accepting connections, stops sync heartbeats,
    /// gracefully releases leadership, and closes pooled peer connections.
    pub async fn run(&self, cancel: CancellationToken) -> Result<JoinHandle<()>, Error> {
        self.engine.run(cancel).await
    }

    /// Returns `true` if this node is currently running.
    pub fn is_running(&self) -> bool {
        self.engine.is_running()
    }

    /// Returns this node's advertised `host:port` identifier.
    pub fn host_port(&self) -> String {
        self.engine.host_port()
    }

    /// Returns `(is_leader, fencing_token)` for this node.
    pub fn has_lock(&self) -> (bool, i64) {
        self.engine.has_lock()
    }

    /// Queries PostgreSQL for the current active leader's `host:port` ID.
    pub async fn leader(&self) -> Result<String, Error> {
        self.engine.leader().await
    }

    /// Returns a sorted snapshot of tracked cluster members.
    pub fn members(&self) -> Vec<String> {
        self.engine.members()
    }

    /// Sends a message to the current leader and returns its reply payload.
    pub async fn send(&self, msg: &[u8]) -> Result<Vec<u8>, Error> {
        self.engine.send(msg).await
    }

    /// Broadcasts a message to all tracked members (or `args.only_send_to`).
    pub async fn broadcast(&self, msg: &[u8], args: Option<BroadcastArgs>) -> Vec<BroadcastOutput> {
        self.engine.broadcast(msg, args).await
    }
}

/// Builder for [`Op`] (PostgreSQL + AWS ClockBound 3.0 backend).
#[derive(Default)]
pub struct OpBuilder {
    pool: Option<Pool>,
    dsn: String,
    table: String,
    name: String,
    id: String,
    duration: u64,
    sync_interval: Option<Duration>,
    ensure_table: bool,
    clock: Option<Arc<dyn Clock>>,
    broadcast_pool_size: Option<usize>,
    broadcast_timeout: Option<Duration>,
    debug: bool,
    cb_leader: Option<LeaderCallback>,
    fn_leader: Option<MsgHandler>,
    fn_broadcast: Option<MsgHandler>,
    fn_members_changed: Option<MembersChangedHandler>,
}

impl OpBuilder {
    /// Creates a new [`OpBuilder`] with default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets an existing `deadpool-postgres` connection pool.
    pub fn pool(mut self, pool: Pool) -> Self {
        self.pool = Some(pool);
        self
    }

    /// Sets the PostgreSQL connection string (used when [`OpBuilder::pool`] is not set).
    pub fn dsn(mut self, dsn: impl Into<String>) -> Self {
        self.dsn = dsn.into();
        self
    }

    /// Sets the PostgreSQL lock table name.
    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.table = table.into();
        self
    }

    /// Sets the lock name (automatically prefixed with `hedge/spindle/lockname/`).
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Sets this node's advertised `host:port` identifier.
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = id.into();
        self
    }

    /// Sets the leader lease duration in seconds (default 30s, minimum 5s).
    pub fn duration(mut self, secs: u64) -> Self {
        self.duration = secs;
        self
    }

    /// Sets the interval between membership sync rounds (default 30s, minimum 2s).
    pub fn sync_interval(mut self, interval: Duration) -> Self {
        self.sync_interval = Some(interval);
        self
    }

    /// Runs `CREATE TABLE IF NOT EXISTS` for the lock table on startup when `true`.
    pub fn ensure_table(mut self, ensure: bool) -> Self {
        self.ensure_table = ensure;
        self
    }

    /// Overrides the default ClockBound 3.0 client (useful for tests or custom SHM paths).
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Sets the per-peer TCP connection pool size (default 2; 0 disables pooling).
    pub fn broadcast_pool_size(mut self, size: usize) -> Self {
        self.broadcast_pool_size = Some(size);
        self
    }

    /// Sets the default per-node round-trip timeout (default 5s).
    pub fn broadcast_timeout(mut self, timeout: Duration) -> Self {
        self.broadcast_timeout = Some(timeout);
        self
    }

    /// Enables debug logging inside the underlying `spindle-rs` lock.
    pub fn debug(mut self, debug: bool) -> Self {
        self.debug = debug;
        self
    }

    /// Registers a callback invoked whenever this node gains or loses leadership.
    pub fn leader_callback<F>(mut self, cb: F) -> Self
    where
        F: Fn(CancellationToken, spindle_rs::common::LeaderState) + Send + Sync + 'static,
    {
        self.cb_leader = Some(Arc::new(cb));
        self
    }

    /// Registers an async handler invoked on the leader for incoming `send()` messages.
    pub fn leader_handler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<u8>, String>> + Send + 'static,
    {
        self.fn_leader = Some(wrap_msg_handler(handler));
        self
    }

    /// Registers an async handler invoked on every node for incoming `broadcast()` messages.
    pub fn broadcast_handler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<u8>, String>> + Send + 'static,
    {
        self.fn_broadcast = Some(wrap_msg_handler(handler));
        self
    }

    /// Registers an async callback invoked when the tracked member count changes.
    pub fn members_changed_handler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(i64) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.fn_members_changed = Some(wrap_members_handler(handler));
        self
    }

    /// Builds an [`Op`] instance, validating required configuration fields.
    pub fn build(self) -> Result<Op, Error> {
        if self.pool.is_none() && self.dsn.is_empty() {
            return Err(Error::InvalidConfig("either pool or dsn must be provided".to_string()));
        }
        if self.table.is_empty() {
            return Err(Error::InvalidConfig("table cannot be empty".to_string()));
        }
        if self.name.is_empty() {
            return Err(Error::InvalidConfig("name cannot be empty".to_string()));
        }

        let id = if self.id.is_empty() {
            Uuid::new_v4().to_string()
        } else {
            self.id
        };
        let duration = if self.duration == 0 {
            DEFAULT_DURATION_SECS
        } else {
            self.duration.max(MIN_DURATION_SECS)
        };
        let sync_interval = self
            .sync_interval
            .unwrap_or(DEFAULT_SYNC_INTERVAL)
            .max(MIN_SYNC_INTERVAL);

        let backend = Arc::new(PostgresBackend {
            pool: RwLock::new(self.pool),
            dsn: self.dsn,
            table: self.table,
            lock_name: normalize_lock_name(&self.name),
            id: id.clone(),
            duration,
            ensure_table: self.ensure_table,
            clock: self.clock,
            debug: self.debug,
        });

        let engine = Arc::new(ClusterEngine::new(ClusterConfig {
            host_port: id,
            sync_interval,
            broadcast_pool_size: self.broadcast_pool_size.unwrap_or(DEFAULT_BROADCAST_POOL_SIZE),
            broadcast_timeout: self.broadcast_timeout.unwrap_or(DEFAULT_BROADCAST_TIMEOUT),
            cb_leader: self.cb_leader,
            fn_leader: self.fn_leader,
            fn_broadcast: self.fn_broadcast,
            fn_members_changed: self.fn_members_changed,
            backend,
        }));

        Ok(Op { engine })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builder_validates_required_fields_and_defaults() {
        assert!(OpBuilder::new().build().is_err());
        assert!(
            OpBuilder::new()
                .dsn("postgres://localhost/db")
                .name("alpha")
                .build()
                .is_err()
        );
        assert!(
            OpBuilder::new()
                .dsn("postgres://localhost/db")
                .table("locktable")
                .build()
                .is_err()
        );

        let op = OpBuilder::new()
            .dsn("postgres://localhost/db")
            .table("locktable")
            .name("alpha")
            .id("127.0.0.1:8080")
            .duration(2)
            .build()
            .unwrap();
        assert!(!op.is_running());
        assert_eq!(op.host_port(), "127.0.0.1:8080");
        assert_eq!(op.has_lock(), (false, 0));
    }
}
