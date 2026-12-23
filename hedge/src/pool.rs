//! Async per-peer TCP connection pool for broadcast and leader-routed RPCs.

use std::{collections::HashMap, sync::Mutex, time::Duration};

use tokio::net::TcpStream;

use crate::common::Error;

/// Client-side, per-peer TCP connection pool keyed by member address (`host:port`).
///
/// The wire protocol is an untagged, newline-terminated request/reply protocol,
/// so each connection carries at most one in-flight request at a time. A small
/// pool per peer enables concurrent requests without dial/close churn.
/// Setting `size` to `0` disables pooling and restores dial-per-call behavior.
pub(crate) struct ConnPool {
    size: usize,
    peers: Mutex<HashMap<String, Vec<TcpStream>>>,
}

impl ConnPool {
    pub(crate) fn new(size: usize) -> Self {
        Self {
            size,
            peers: Mutex::new(HashMap::new()),
        }
    }

    /// Checks out a connection to `peer`, returning `(stream, reused)`.
    pub(crate) async fn get(&self, peer: &str, timeout: Duration) -> Result<(TcpStream, bool), Error> {
        if self.size > 0 {
            let mut peers = self.peers.lock().unwrap();
            if let Some(bucket) = peers.get_mut(peer)
                && let Some(stream) = bucket.pop()
            {
                return Ok((stream, true));
            }
            // Ensure the bucket exists before dialing so put() can retain this
            // connection unless remove() dropped the peer in the meantime.
            peers.entry(peer.to_string()).or_default();
        }

        let stream = dial_peer(peer, timeout).await?;
        Ok((stream, false))
    }

    /// Returns a healthy connection to `peer`'s bucket if room remains; drops it otherwise.
    pub(crate) fn put(&self, peer: &str, stream: TcpStream) {
        if self.size == 0 {
            drop(stream);
            return;
        }

        let mut peers = self.peers.lock().unwrap();
        if let Some(bucket) = peers.get_mut(peer)
            && bucket.len() < self.size
        {
            bucket.push(stream);
            return;
        }
        drop(stream);
    }

    /// Drops a broken connection without returning it to the pool.
    pub(crate) fn discard(&self, stream: TcpStream) {
        drop(stream);
    }

    /// Closes and drops all idle connections for a departed peer.
    pub(crate) fn remove(&self, peer: &str) {
        let mut peers = self.peers.lock().unwrap();
        peers.remove(peer);
    }

    /// Closes and drops all idle connections across all peers.
    pub(crate) fn close_all(&self) {
        let mut peers = self.peers.lock().unwrap();
        peers.clear();
    }

    /// Returns the number of idle connections cached for `peer`.
    #[cfg(test)]
    pub(crate) fn idle_len(&self, peer: &str) -> usize {
        let peers = self.peers.lock().unwrap();
        peers.get(peer).map_or(0, Vec::len)
    }
}

async fn dial_peer(peer: &str, timeout: Duration) -> Result<TcpStream, Error> {
    let stream = tokio::time::timeout(timeout, TcpStream::connect(peer))
        .await
        .map_err(|_| Error::Timeout)??;
    let _ = stream.set_nodelay(true);
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::net::TcpListener;

    use super::*;

    async fn spawn_sink_server() -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = tokio::spawn(async move {
            let mut conns = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                conns.push(stream);
            }
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn pool_reuses_and_caps_idle_connections() {
        let (addr, server) = spawn_sink_server().await;
        let pool = ConnPool::new(2);
        let timeout = Duration::from_secs(2);

        let (c1, reused1) = pool.get(&addr, timeout).await.unwrap();
        assert!(!reused1);
        let (c2, reused2) = pool.get(&addr, timeout).await.unwrap();
        assert!(!reused2);
        let (c3, reused3) = pool.get(&addr, timeout).await.unwrap();
        assert!(!reused3);

        pool.put(&addr, c1);
        pool.put(&addr, c2);
        pool.put(&addr, c3); // exceeds cap of 2, dropped
        assert_eq!(pool.idle_len(&addr), 2);

        let (c4, reused4) = pool.get(&addr, timeout).await.unwrap();
        assert!(reused4);
        assert_eq!(pool.idle_len(&addr), 1);

        pool.discard(c4);
        assert_eq!(pool.idle_len(&addr), 1);

        pool.remove(&addr);
        assert_eq!(pool.idle_len(&addr), 0);

        server.abort();
    }

    #[tokio::test]
    async fn pool_size_zero_disables_reuse() {
        let (addr, server) = spawn_sink_server().await;
        let pool = ConnPool::new(0);
        let timeout = Duration::from_secs(2);

        let (c1, reused1) = pool.get(&addr, timeout).await.unwrap();
        assert!(!reused1);
        pool.put(&addr, c1);
        assert_eq!(pool.idle_len(&addr), 0);

        let (c2, reused2) = pool.get(&addr, timeout).await.unwrap();
        assert!(!reused2);
        pool.discard(c2);

        server.abort();
    }

    #[tokio::test]
    async fn pool_remove_prevents_inflight_put_and_close_all_clears() {
        let (addr1, s1) = spawn_sink_server().await;
        let (addr2, s2) = spawn_sink_server().await;
        let pool = Arc::new(ConnPool::new(2));
        let timeout = Duration::from_secs(2);

        let (c1, _) = pool.get(&addr1, timeout).await.unwrap();
        let (c2, _) = pool.get(&addr2, timeout).await.unwrap();

        pool.remove(&addr1);
        pool.put(&addr1, c1);
        assert_eq!(pool.idle_len(&addr1), 0);

        pool.put(&addr2, c2);
        assert_eq!(pool.idle_len(&addr2), 1);

        pool.close_all();
        assert_eq!(pool.idle_len(&addr2), 0);

        s1.abort();
        s2.abort();
    }

    #[tokio::test]
    async fn pool_handles_concurrent_checkouts() {
        let (addr, server) = spawn_sink_server().await;
        let pool = Arc::new(ConnPool::new(4));
        let mut tasks = Vec::new();

        for _ in 0..8 {
            let pool = pool.clone();
            let addr = addr.clone();
            tasks.push(tokio::spawn(async move {
                let (conn, _) = pool.get(&addr, Duration::from_secs(2)).await.unwrap();
                tokio::time::sleep(Duration::from_millis(10)).await;
                pool.put(&addr, conn);
            }));
        }

        for t in tasks {
            t.await.unwrap();
        }
        assert!(pool.idle_len(&addr) <= 4);
        assert!(pool.idle_len(&addr) >= 1);

        server.abort();
    }
}
