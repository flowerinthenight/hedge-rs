use std::{
    env,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use deadpool_postgres::{Config as PgConfig, Pool, Runtime};
use hedge_rs::clockbound::{Clock, ClockReading, ClockStatus, Op};
use tokio::net::TcpListener;
use tokio_postgres::NoTls;
use tokio_util::sync::CancellationToken;

struct TestClock;

impl Clock for TestClock {
    fn now(&self) -> Result<ClockReading, spindle_rs::clockbound::Error> {
        let now_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos() as i64;
        Ok(ClockReading {
            earliest_ns: now_ns - 1_000_000,
            latest_ns: now_ns + 1_000_000,
            status: ClockStatus::Synchronized,
        })
    }
}

async fn free_addr() -> String {
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    ln.local_addr().expect("local_addr").to_string()
}

fn make_pool(dsn: &str) -> Pool {
    let mut cfg = PgConfig::new();
    cfg.url = Some(dsn.to_string());
    cfg.create_pool(Some(Runtime::Tokio1), NoTls).expect("create pool")
}

#[tokio::test]
async fn test_postgres_two_node_cluster_and_failover() {
    let Ok(dsn) = env::var("POSTGRES_DSN") else {
        eprintln!("POSTGRES_DSN not set, skipping PostgreSQL integration test");
        return;
    };

    let pool = make_pool(&dsn);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time")
        .as_nanos()
        % 1_000_000_000;
    let table = format!("hedge_rs_test_{nanos}");

    let addr1 = free_addr().await;
    let addr2 = free_addr().await;
    let clock: Arc<dyn Clock> = Arc::new(TestClock);

    let op1 = Op::builder()
        .pool(pool.clone())
        .table(&table)
        .name("cluster-test")
        .id(&addr1)
        .duration(5)
        .sync_interval(Duration::from_secs(2))
        .ensure_table(true)
        .clock(clock.clone())
        .leader_handler(|msg| async move {
            let mut out = b"n1:".to_vec();
            out.extend_from_slice(&msg);
            Ok(out)
        })
        .broadcast_handler(|msg| async move {
            let mut out = b"bc1:".to_vec();
            out.extend_from_slice(&msg);
            Ok(out)
        })
        .build()
        .expect("build op1");

    let op2 = Op::builder()
        .pool(pool.clone())
        .table(&table)
        .name("cluster-test")
        .id(&addr2)
        .duration(5)
        .sync_interval(Duration::from_secs(2))
        .ensure_table(true)
        .clock(clock)
        .leader_handler(|msg| async move {
            let mut out = b"n2:".to_vec();
            out.extend_from_slice(&msg);
            Ok(out)
        })
        .broadcast_handler(|msg| async move {
            let mut out = b"bc2:".to_vec();
            out.extend_from_slice(&msg);
            Ok(out)
        })
        .build()
        .expect("build op2");

    let c1 = CancellationToken::new();
    let h1 = op1.run(c1.clone()).await.expect("run op1");

    // Wait for op1 to become leader before starting op2 for deterministic election.
    let mut op1_leader = false;
    for _ in 0..40 {
        if op1.has_lock().0 {
            op1_leader = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(op1_leader, "expected op1 to acquire leadership");
    let tok1 = op1.has_lock().1;

    let c2 = CancellationToken::new();
    let h2 = op2.run(c2.clone()).await.expect("run op2");

    // Wait for membership convergence across both nodes.
    let mut converged = false;
    for _ in 0..40 {
        if op1.members().len() == 2 && op2.members().len() == 2 {
            converged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        converged,
        "expected both nodes to see 2 members: op1={:?} op2={:?}",
        op1.members(),
        op2.members()
    );
    assert_eq!(op2.leader().await.expect("leader"), addr1);

    // Follower sends to leader.
    let reply = op2.send(b"hello").await.expect("send from op2 to op1");
    assert_eq!(reply, b"n1:hello");

    // Broadcast reaches both nodes.
    let outs = op2.broadcast(b"ping", None).await;
    assert_eq!(outs.len(), 2);
    for o in &outs {
        assert!(o.error.is_none(), "unexpected broadcast error: {o:?}");
    }

    // Cancel leader op1 and verify graceful failover to op2 with higher token.
    c1.cancel();
    let _ = h1.await;

    let mut op2_leader = false;
    for _ in 0..60 {
        if op2.has_lock().0 {
            op2_leader = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(op2_leader, "expected op2 to take over leadership after op1 exited");
    let tok2 = op2.has_lock().1;
    assert!(tok2 > tok1, "expected token {tok2} > {tok1}");
    assert_eq!(op2.leader().await.expect("leader"), addr2);

    let reply2 = op2.send(b"after").await.expect("send on new leader op2");
    assert_eq!(reply2, b"n2:after");

    c2.cancel();
    let _ = h2.await;

    let client = pool.get().await.expect("pg client");
    let _ = client.execute(&format!("DROP TABLE IF EXISTS {table}"), &[]).await;
}
