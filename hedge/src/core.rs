//! Shared async cluster engine for `hedge_rs`.

use std::{
    collections::HashSet,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use base64ct::{Base64, Encoding};
use log::{debug, error, info};
use tokio::{net::TcpListener, task::JoinHandle, task::JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{
    common::{BroadcastArgs, BroadcastOutput, Error, LeaderCallback, LeaderState, MembersChangedHandler, MsgHandler},
    pool::ConnPool,
    protocol::{
        CMD_BROADCAST, CMD_MEMBERS, CMD_PING, CMD_SEND, ProtocolContext, decode_members, encode_members, exchange_line,
        parse_reply, serve_connection,
    },
};

/// Backend contract implemented by `spanner` and `clockbound`.
#[async_trait]
pub(crate) trait LeaderBackend: Send + Sync + 'static {
    async fn start(&self, cancel: CancellationToken, on_leader: LeaderCallback) -> Result<JoinHandle<()>, Error>;
    async fn current_leader(&self) -> Result<String, Error>;
}

pub(crate) struct ClusterConfig {
    pub(crate) host_port: String,
    pub(crate) sync_interval: Duration,
    pub(crate) broadcast_pool_size: usize,
    pub(crate) broadcast_timeout: Duration,
    pub(crate) cb_leader: Option<LeaderCallback>,
    pub(crate) fn_leader: Option<MsgHandler>,
    pub(crate) fn_broadcast: Option<MsgHandler>,
    pub(crate) fn_members_changed: Option<MembersChangedHandler>,
    pub(crate) backend: Arc<dyn LeaderBackend>,
}

pub(crate) struct ClusterEngine {
    inner: Arc<EngineInner>,
}

struct EngineInner {
    configured_host_port: String,
    bound_host_port: RwLock<String>,
    sync_interval: Duration,
    broadcast_timeout: Duration,
    cb_leader: Option<LeaderCallback>,
    fn_leader: Option<MsgHandler>,
    fn_broadcast: Option<MsgHandler>,
    fn_members_changed: Option<MembersChangedHandler>,
    backend: Arc<dyn LeaderBackend>,
    pool: Arc<ConnPool>,
    members: Arc<Mutex<HashSet<String>>>,
    leader_state: Arc<RwLock<LeaderState>>,
    active: AtomicBool,
}

impl ClusterEngine {
    pub(crate) fn new(cfg: ClusterConfig) -> Self {
        let bound_host_port = RwLock::new(cfg.host_port.clone());
        Self {
            inner: Arc::new(EngineInner {
                configured_host_port: cfg.host_port,
                bound_host_port,
                sync_interval: cfg.sync_interval,
                broadcast_timeout: cfg.broadcast_timeout,
                cb_leader: cfg.cb_leader,
                fn_leader: cfg.fn_leader,
                fn_broadcast: cfg.fn_broadcast,
                fn_members_changed: cfg.fn_members_changed,
                backend: cfg.backend,
                pool: Arc::new(ConnPool::new(cfg.broadcast_pool_size)),
                members: Arc::new(Mutex::new(HashSet::new())),
                leader_state: Arc::new(RwLock::new(LeaderState {
                    leader: false,
                    token: 0,
                })),
                active: AtomicBool::new(false),
            }),
        }
    }

    pub(crate) async fn run(&self, cancel: CancellationToken) -> Result<JoinHandle<()>, Error> {
        if self.inner.active.load(Ordering::Acquire) {
            return Err(Error::InvalidConfig("already running".to_string()));
        }

        let listener = TcpListener::bind(&self.inner.configured_host_port).await?;
        let self_id = if self.inner.configured_host_port.ends_with(":0") {
            let local = listener.local_addr()?.to_string();
            *self.inner.bound_host_port.write().unwrap() = local.clone();
            local
        } else {
            self.inner.configured_host_port.clone()
        };

        {
            let mut members = self.inner.members.lock().unwrap();
            members.clear();
            members.insert(self_id.clone());
        }

        let lock_cancel = CancellationToken::new();
        let leader_state = self.inner.leader_state.clone();
        let user_cb = self.inner.cb_leader.clone();
        let on_leader: LeaderCallback = Arc::new(move |lctx, state| {
            *leader_state.write().unwrap() = state.clone();
            if let Some(cb) = &user_cb {
                cb(lctx, state);
            }
        });

        let lock_handle = self.inner.backend.start(lock_cancel.clone(), on_leader).await?;
        self.inner.active.store(true, Ordering::Release);

        let is_leader_state = self.inner.leader_state.clone();
        let proto_ctx = ProtocolContext {
            self_id: self_id.clone(),
            is_leader: Arc::new(move || is_leader_state.read().unwrap().leader),
            members: self.inner.members.clone(),
            fn_leader: self.inner.fn_leader.clone(),
            fn_broadcast: self.inner.fn_broadcast.clone(),
            fn_members_changed: self.inner.fn_members_changed.clone(),
        };

        let inner = self.inner.clone();
        let task = tokio::spawn(async move {
            let accept_cancel = cancel.clone();
            let accept_ctx = proto_ctx.clone();
            let accept_task = tokio::spawn(async move {
                let mut conn_tasks = JoinSet::new();
                loop {
                    tokio::select! {
                        _ = accept_cancel.cancelled() => break,
                        res = listener.accept() => {
                            match res {
                                Ok((stream, _)) => {
                                    let ctx = accept_ctx.clone();
                                    let c = accept_cancel.clone();
                                    conn_tasks.spawn(async move {
                                        serve_connection(stream, ctx, c).await;
                                    });
                                }
                                Err(e) => {
                                    error!("[{}] TCP accept failed: {e}", accept_ctx.self_id);
                                    break;
                                }
                            }
                        }
                    }
                    while conn_tasks.try_join_next().is_some() {}
                }
                conn_tasks.abort_all();
                while conn_tasks.join_next().await.is_some() {}
            });

            let sync_inner = inner.clone();
            let sync_cancel = cancel.clone();
            let sync_self = self_id.clone();
            let sync_task = tokio::spawn(async move {
                let mut ticker = tokio::time::interval(sync_inner.sync_interval);
                loop {
                    tokio::select! {
                        _ = sync_cancel.cancelled() => break,
                        _ = ticker.tick() => {
                            let is_leader = sync_inner.leader_state.read().unwrap().leader;
                            if is_leader {
                                sync_as_leader(&sync_inner, &sync_self).await;
                            } else {
                                heartbeat_to_leader(&sync_inner, &sync_self).await;
                            }
                        }
                    }
                }
            });

            cancel.cancelled().await;

            let _ = accept_task.await;
            let _ = sync_task.await;

            lock_cancel.cancel();
            let _ = lock_handle.await;

            inner.pool.close_all();
            inner.active.store(false, Ordering::Release);
            *inner.leader_state.write().unwrap() = LeaderState {
                leader: false,
                token: 0,
            };
        });

        Ok(task)
    }

    pub(crate) fn is_running(&self) -> bool {
        self.inner.active.load(Ordering::Acquire)
    }

    pub(crate) fn host_port(&self) -> String {
        self.inner.bound_host_port.read().unwrap().clone()
    }

    pub(crate) fn has_lock(&self) -> (bool, i64) {
        let state = self.inner.leader_state.read().unwrap().clone();
        (state.leader, state.token)
    }

    pub(crate) async fn leader(&self) -> Result<String, Error> {
        if !self.is_running() {
            return Err(Error::NotRunning);
        }
        self.inner.backend.current_leader().await
    }

    pub(crate) fn members(&self) -> Vec<String> {
        if !self.is_running() {
            return Vec::new();
        }
        let members = self.inner.members.lock().unwrap();
        let mut out: Vec<String> = members.iter().cloned().collect();
        out.sort();
        out
    }

    pub(crate) async fn send(&self, msg: &[u8]) -> Result<Vec<u8>, Error> {
        if !self.is_running() {
            return Err(Error::NotRunning);
        }

        let leader = self.inner.backend.current_leader().await?;
        let line = format!("{CMD_SEND} {}\n", Base64::encode_string(msg));
        let reply = call_peer_pooled(&self.inner.pool, &leader, &line, self.inner.broadcast_timeout).await?;
        parse_reply(&reply)
    }

    pub(crate) async fn broadcast(&self, msg: &[u8], args: Option<BroadcastArgs>) -> Vec<BroadcastOutput> {
        if !self.is_running() {
            return vec![BroadcastOutput {
                id: self.host_port(),
                reply: Vec::new(),
                error: Some(Error::NotRunning.to_string()),
            }];
        }

        let (targets, timeout) = match args {
            Some(a) => {
                let targets = if a.only_send_to.is_empty() {
                    self.members()
                } else {
                    a.only_send_to
                };
                (targets, a.timeout.unwrap_or(self.inner.broadcast_timeout))
            }
            None => (self.members(), self.inner.broadcast_timeout),
        };

        let line = Arc::new(format!("{CMD_BROADCAST} {}\n", Base64::encode_string(msg)));
        let mut set = JoinSet::new();

        for target in targets {
            let pool = self.inner.pool.clone();
            let line = line.clone();
            set.spawn(async move {
                let res = call_peer_pooled(&pool, &target, &line, timeout).await;
                match res.and_then(|raw| parse_reply(&raw)) {
                    Ok(reply) => BroadcastOutput {
                        id: target,
                        reply,
                        error: None,
                    },
                    Err(e) => BroadcastOutput {
                        id: target,
                        reply: Vec::new(),
                        error: Some(e.to_string()),
                    },
                }
            });
        }

        let mut outputs = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(out) = joined {
                outputs.push(out);
            }
        }
        outputs.sort_by(|a, b| a.id.cmp(&b.id));
        outputs
    }

    #[cfg(test)]
    pub(crate) fn pool(&self) -> Arc<ConnPool> {
        self.inner.pool.clone()
    }
}

async fn call_peer_pooled(pool: &ConnPool, peer: &str, line: &str, timeout: Duration) -> Result<String, Error> {
    let (mut stream, reused) = pool.get(peer, timeout).await?;
    match exchange_line(&mut stream, line, timeout).await {
        Ok(reply) => {
            pool.put(peer, stream);
            Ok(reply)
        }
        Err(first_err) => {
            pool.discard(stream);
            if !reused {
                return Err(first_err);
            }
            // Retry once on a fresh connection when a pooled idle socket went stale.
            let (mut fresh, _) = pool.get(peer, timeout).await?;
            match exchange_line(&mut fresh, line, timeout).await {
                Ok(reply) => {
                    pool.put(peer, fresh);
                    Ok(reply)
                }
                Err(err) => {
                    pool.discard(fresh);
                    Err(err)
                }
            }
        }
    }
}

async fn sync_as_leader(inner: &EngineInner, self_id: &str) {
    let peers: Vec<String> = {
        let members = inner.members.lock().unwrap();
        members.iter().filter(|m| m.as_str() != self_id).cloned().collect()
    };

    let ping_line = format!("{CMD_PING}\n");
    let mut ping_tasks = JoinSet::new();
    for peer in peers {
        let pool = inner.pool.clone();
        let line = ping_line.clone();
        let timeout = inner.broadcast_timeout;
        ping_tasks.spawn(async move {
            let ok = call_peer_pooled(&pool, &peer, &line, timeout)
                .await
                .and_then(|r| parse_reply(&r))
                .is_ok();
            (peer, ok)
        });
    }

    let mut dead = Vec::new();
    while let Some(joined) = ping_tasks.join_next().await {
        if let Ok((peer, ok)) = joined
            && !ok
        {
            dead.push(peer);
        }
    }

    let (diff, encoded, survivors) = {
        let mut members = inner.members.lock().unwrap();
        let old_len = members.len() as i64;
        members.insert(self_id.to_string());
        for d in &dead {
            info!("[{self_id}] leader removing unreachable member {d}");
            members.remove(d);
            inner.pool.remove(d);
        }
        let new_len = members.len() as i64;
        let encoded = encode_members(&members);
        let survivors: Vec<String> = members.iter().filter(|m| m.as_str() != self_id).cloned().collect();
        (new_len - old_len, encoded, survivors)
    };

    if diff != 0
        && let Some(cb) = &inner.fn_members_changed
    {
        cb(diff).await;
    }

    let mem_line = format!("{CMD_MEMBERS} {encoded}\n");
    let mut push_tasks = JoinSet::new();
    for peer in survivors {
        let pool = inner.pool.clone();
        let line = mem_line.clone();
        let timeout = inner.broadcast_timeout;
        push_tasks.spawn(async move {
            let _ = call_peer_pooled(&pool, &peer, &line, timeout).await;
        });
    }
    while push_tasks.join_next().await.is_some() {}
}

async fn heartbeat_to_leader(inner: &EngineInner, self_id: &str) {
    let leader = match inner.backend.current_leader().await {
        Ok(l) => l,
        Err(e) => {
            debug!("[{self_id}] heartbeat skipped: {e}");
            return;
        }
    };

    if leader == self_id {
        return;
    }

    let line = format!("{CMD_PING} {self_id}\n");
    let reply = match call_peer_pooled(&inner.pool, &leader, &line, inner.broadcast_timeout).await {
        Ok(r) => r,
        Err(e) => {
            debug!("[{self_id}] heartbeat to leader {leader} failed: {e}");
            return;
        }
    };

    let bytes = match parse_reply(&reply) {
        Ok(b) => b,
        Err(e) => {
            debug!("[{self_id}] heartbeat reply error from {leader}: {e}");
            return;
        }
    };

    let mut next = match decode_members(&bytes) {
        Ok(m) => m,
        Err(e) => {
            debug!("[{self_id}] failed to decode members from {leader}: {e}");
            return;
        }
    };
    next.insert(self_id.to_string());

    let mut members = inner.members.lock().unwrap();
    *members = next;
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicI64;

    use super::*;
    use crate::common::{wrap_members_handler, wrap_msg_handler};

    struct SharedElection {
        leader: RwLock<Option<String>>,
        token: AtomicI64,
        callbacks: Mutex<Vec<(String, LeaderCallback)>>,
    }

    impl SharedElection {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                leader: RwLock::new(None),
                token: AtomicI64::new(0),
                callbacks: Mutex::new(Vec::new()),
            })
        }

        fn elect(&self, id: &str) {
            let tok = self.token.fetch_add(1, Ordering::AcqRel) + 1;
            *self.leader.write().unwrap() = Some(id.to_string());
            let cbs = self.callbacks.lock().unwrap().clone();
            for (node_id, cb) in cbs {
                let is_leader = node_id == id;
                cb(
                    CancellationToken::new(),
                    LeaderState {
                        leader: is_leader,
                        token: if is_leader { tok } else { 0 },
                    },
                );
            }
        }
    }

    struct FakeLeaderBackend {
        id: RwLock<String>,
        election: Arc<SharedElection>,
    }

    #[async_trait]
    impl LeaderBackend for FakeLeaderBackend {
        async fn start(&self, _cancel: CancellationToken, on_leader: LeaderCallback) -> Result<JoinHandle<()>, Error> {
            let id = self.id.read().unwrap().clone();
            self.election.callbacks.lock().unwrap().push((id, on_leader));
            Ok(tokio::spawn(async {}))
        }

        async fn current_leader(&self) -> Result<String, Error> {
            self.election.leader.read().unwrap().clone().ok_or(Error::NoLeader)
        }
    }

    fn make_node(
        election: Arc<SharedElection>,
        label: &'static str,
        members_diff: Arc<Mutex<Vec<i64>>>,
    ) -> (ClusterEngine, Arc<FakeLeaderBackend>) {
        let backend = Arc::new(FakeLeaderBackend {
            id: RwLock::new(String::new()),
            election,
        });
        let engine = ClusterEngine::new(ClusterConfig {
            host_port: "127.0.0.1:0".to_string(),
            sync_interval: Duration::from_millis(120),
            broadcast_pool_size: 2,
            broadcast_timeout: Duration::from_secs(2),
            cb_leader: None,
            fn_leader: Some(wrap_msg_handler(move |msg| async move {
                Ok(format!("{label}:{}", String::from_utf8_lossy(&msg)).into_bytes())
            })),
            fn_broadcast: Some(wrap_msg_handler(move |msg| async move {
                Ok(format!("bc-{label}:{}", String::from_utf8_lossy(&msg)).into_bytes())
            })),
            fn_members_changed: Some(wrap_members_handler(move |diff| {
                let members_diff = members_diff.clone();
                async move {
                    members_diff.lock().unwrap().push(diff);
                }
            })),
            backend: backend.clone(),
        });
        (engine, backend)
    }

    #[tokio::test]
    async fn three_node_cluster_membership_send_broadcast_failover_and_eviction() {
        let election = SharedElection::new();
        let diff1 = Arc::new(Mutex::new(Vec::new()));
        let diff2 = Arc::new(Mutex::new(Vec::new()));
        let diff3 = Arc::new(Mutex::new(Vec::new()));

        let (n1, b1) = make_node(election.clone(), "n1", diff1.clone());
        let (n2, b2) = make_node(election.clone(), "n2", diff2.clone());
        let (n3, b3) = make_node(election.clone(), "n3", diff3.clone());

        let c1 = CancellationToken::new();
        let c2 = CancellationToken::new();
        let c3 = CancellationToken::new();

        let h1 = n1.run(c1.clone()).await.unwrap();
        let h2 = n2.run(c2.clone()).await.unwrap();
        let h3 = n3.run(c3.clone()).await.unwrap();

        let id1 = n1.host_port();
        let id2 = n2.host_port();
        let id3 = n3.host_port();
        *b1.id.write().unwrap() = id1.clone();
        *b2.id.write().unwrap() = id2.clone();
        *b3.id.write().unwrap() = id3.clone();

        // Update backend registrations with actual ephemeral bound ports.
        {
            let mut cbs = election.callbacks.lock().unwrap();
            let ids = [id1.clone(), id2.clone(), id3.clone()];
            for (idx, (slot, _)) in cbs.iter_mut().enumerate() {
                *slot = ids[idx].clone();
            }
        }

        election.elect(&id1);
        assert!(n1.has_lock().0);
        assert!(!n2.has_lock().0);
        assert!(!n3.has_lock().0);

        // Wait for all 3 nodes to converge on 3 members.
        let mut converged = false;
        for _ in 0..30 {
            if n1.members().len() == 3 && n2.members().len() == 3 && n3.members().len() == 3 {
                converged = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            converged,
            "members did not converge: n1={:?} n2={:?} n3={:?}",
            n1.members(),
            n2.members(),
            n3.members()
        );

        // Follower send routes to leader n1.
        let rep = n2.send(b"hello").await.unwrap();
        assert_eq!(rep, b"n1:hello");

        // Broadcast reaches all 3 nodes and caches connections in the pool.
        let outs = n2.broadcast(b"wave", None).await;
        assert_eq!(outs.len(), 3);
        for o in &outs {
            assert!(o.error.is_none(), "unexpected broadcast error: {o:?}");
        }
        assert!(n2.pool().idle_len(&id1) >= 1);
        assert!(n2.pool().idle_len(&id3) >= 1);

        // Targeted broadcast hits only the specified peer.
        let targeted = n2
            .broadcast(
                b"only-n3",
                Some(BroadcastArgs {
                    only_send_to: vec![id3.clone()],
                    timeout: None,
                }),
            )
            .await;
        assert_eq!(targeted.len(), 1);
        assert_eq!(targeted[0].id, id3);
        assert_eq!(targeted[0].reply, b"bc-n3:only-n3");

        // Failover: elect n2 as new leader.
        election.elect(&id2);
        assert!(!n1.has_lock().0);
        assert!(n2.has_lock().0);
        let rep = n3.send(b"after-failover").await.unwrap();
        assert_eq!(rep, b"n2:after-failover");

        // Stop n3 and verify leader n2 evicts it and fires members_changed.
        c3.cancel();
        let _ = h3.await;

        let mut evicted = false;
        for _ in 0..30 {
            if !n2.members().contains(&id3) {
                evicted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(evicted, "expected leader n2 to evict dead n3: {:?}", n2.members());
        assert!(
            diff2.lock().unwrap().iter().any(|d| *d < 0),
            "expected negative diff on n2 after n3 eviction"
        );

        c1.cancel();
        c2.cancel();
        let _ = h1.await;
        let _ = h2.await;
    }
}
