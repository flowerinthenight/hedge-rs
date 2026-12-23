//! Cluster membership and orchestration backend backed by Cloud Spanner and TrueTime.

use std::{
    future::Future,
    sync::{Arc, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use google_cloud_spanner::{
    admin::database::database_admin_client::DatabaseAdminClient, client::Client, statement::Statement,
};
use spindle_rs::spindle::Lock as SpannerLock;
use tokio::task::JoinHandle;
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

struct SpannerBackend {
    client: Option<Client>,
    db_admin: Option<DatabaseAdminClient>,
    db_path: String,
    table: String,
    lock_name: String,
    id: String,
    duration: u64,
    debug: bool,
    lock: RwLock<Option<SpannerLock>>,
}

#[async_trait]
impl LeaderBackend for SpannerBackend {
    async fn start(&self, cancel: CancellationToken, on_leader: LeaderCallback) -> Result<JoinHandle<()>, Error> {
        let mut builder = SpannerLock::builder()
            .db(self.db_path.clone())
            .table(self.table.clone())
            .name(self.lock_name.clone())
            .id(self.id.clone())
            .duration(self.duration)
            .debug(self.debug)
            .leader_callback(move |lctx, state| {
                on_leader(lctx, state);
            });

        if let Some(client) = &self.client {
            builder = builder.client(client.clone());
        }
        if let Some(admin) = &self.db_admin {
            builder = builder.database_admin_client(admin.clone());
        }

        let lock = builder.build().map_err(|e| Error::Backend(e.to_string()))?;
        let handle = lock.run(cancel).await.map_err(|e| Error::Backend(e.to_string()))?;
        *self.lock.write().unwrap() = Some(lock);
        Ok(handle)
    }

    async fn current_leader(&self) -> Result<String, Error> {
        let client = {
            let guard = self.lock.read().unwrap();
            guard.as_ref().and_then(SpannerLock::client).ok_or(Error::NotRunning)?
        };

        let sql = format!("SELECT owner FROM {} WHERE name = @name", self.table);
        let mut stmt = Statement::new(sql);
        stmt.add_param("name", &self.lock_name);

        let mut tx = client.single().await.map_err(|e| Error::Backend(e.to_string()))?;
        let mut iter = tx.query(stmt).await.map_err(|e| Error::Backend(e.to_string()))?;
        if let Some(row) = iter.next().await.map_err(|e| Error::Backend(e.to_string()))? {
            let owner = row
                .column_by_name::<String>("owner")
                .map_err(|e| Error::Backend(e.to_string()))?;
            if owner.is_empty() {
                Err(Error::NoLeader)
            } else {
                Ok(owner)
            }
        } else {
            Err(Error::NoLeader)
        }
    }
}

/// Async cluster membership and leader election handle backed by Cloud Spanner.
#[derive(Clone)]
pub struct Op {
    engine: Arc<ClusterEngine>,
}

impl Op {
    /// Returns a new [`OpBuilder`].
    pub fn builder() -> OpBuilder {
        OpBuilder::default()
    }

    /// Starts the TCP server, `spindle-rs` Spanner lock, and membership sync loop.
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

    /// Queries Spanner for the current active leader's `host:port` ID.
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

/// Builder for [`Op`] (Cloud Spanner + TrueTime backend).
#[derive(Default)]
pub struct OpBuilder {
    client: Option<Client>,
    db_admin: Option<DatabaseAdminClient>,
    db_path: String,
    table: String,
    name: String,
    id: String,
    duration: u64,
    sync_interval: Option<Duration>,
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

    /// Sets an existing Cloud Spanner [`Client`].
    pub fn client(mut self, client: Client) -> Self {
        self.client = Some(client);
        self
    }

    /// Sets an optional [`DatabaseAdminClient`] to create the lock table on startup.
    pub fn database_admin_client(mut self, admin: DatabaseAdminClient) -> Self {
        self.db_admin = Some(admin);
        self
    }

    /// Sets the Spanner database path (`projects/{p}/instances/{i}/databases/{d}`).
    pub fn db(mut self, db: impl Into<String>) -> Self {
        self.db_path = db.into();
        self
    }

    /// Sets the Spanner lock table name.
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
        if self.client.is_none() && self.db_path.is_empty() {
            return Err(Error::InvalidConfig("either client or db must be provided".to_string()));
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

        let backend = Arc::new(SpannerBackend {
            client: self.client,
            db_admin: self.db_admin,
            db_path: self.db_path,
            table: self.table,
            lock_name: normalize_lock_name(&self.name),
            id: id.clone(),
            duration,
            debug: self.debug,
            lock: RwLock::new(None),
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
                .db("projects/p/instances/i/databases/db")
                .name("alpha")
                .build()
                .is_err()
        );
        assert!(
            OpBuilder::new()
                .db("projects/p/instances/i/databases/db")
                .table("locktable")
                .build()
                .is_err()
        );

        let op = OpBuilder::new()
            .db("projects/p/instances/i/databases/db")
            .table("locktable")
            .name("alpha")
            .id("127.0.0.1:8080")
            .duration(10)
            .build()
            .unwrap();
        assert!(!op.is_running());
        assert_eq!(op.host_port(), "127.0.0.1:8080");
        assert_eq!(op.has_lock(), (false, 0));
    }
}
