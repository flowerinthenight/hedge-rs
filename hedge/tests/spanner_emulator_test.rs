use std::{
    env,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use google_cloud_googleapis::spanner::admin::{
    database::v1::CreateDatabaseRequest,
    instance::v1::{CreateInstanceRequest, Instance},
};
use google_cloud_spanner::{
    admin::{AdminClientConfig, client::Client as AdminClient},
    client::{Client, ClientConfig},
};
use hedge_rs::Op;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const PROJECT_ID: &str = "test-project";
const INSTANCE_ID: &str = "test-instance";

async fn free_addr() -> String {
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    ln.local_addr().expect("local_addr").to_string()
}

async fn setup_emulator_db(extra_statements: Vec<String>) -> Option<(AdminClient, Client, String)> {
    if env::var("SPANNER_EMULATOR_HOST").unwrap_or_default().is_empty() {
        eprintln!("SPANNER_EMULATOR_HOST is not set. Skipping emulator integration test.");
        return None;
    }

    let admin_config = AdminClientConfig::default()
        .with_auth()
        .await
        .expect("admin config with_auth failed");
    let admin_client = AdminClient::new(admin_config)
        .await
        .expect("failed to create admin client");

    let create_inst_req = CreateInstanceRequest {
        parent: format!("projects/{PROJECT_ID}"),
        instance_id: INSTANCE_ID.to_string(),
        instance: Some(Instance {
            config: format!("projects/{PROJECT_ID}/instanceConfigs/emulator-config"),
            display_name: "Emulator Instance".to_string(),
            node_count: 1,
            ..Default::default()
        }),
    };

    match admin_client.instance().create_instance(create_inst_req, None).await {
        Ok(mut op) => {
            let _ = op.wait(None).await;
        }
        Err(status) => {
            eprintln!("CreateInstance err (might already exist): {status}");
        }
    }

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time")
        .as_nanos()
        % 1_000_000_000;
    let db_id = format!("hdb{nanos}");
    let db_path = format!("projects/{PROJECT_ID}/instances/{INSTANCE_ID}/databases/{db_id}");

    let create_db_req = CreateDatabaseRequest {
        parent: format!("projects/{PROJECT_ID}/instances/{INSTANCE_ID}"),
        create_statement: format!("CREATE DATABASE `{db_id}`"),
        extra_statements,
        ..Default::default()
    };

    match admin_client.database().create_database(create_db_req, None).await {
        Ok(mut op) => {
            op.wait(None).await.expect("CreateDatabase wait failed");
        }
        Err(status) if status.to_string().contains("AlreadyExists") => {}
        Err(status) => panic!("Failed to create database: {status}"),
    }

    let client_config = ClientConfig::default()
        .with_auth()
        .await
        .expect("client config with_auth failed");
    let spanner_client = Client::new(db_path.clone(), client_config)
        .await
        .expect("failed to create Spanner client");

    Some((admin_client, spanner_client, db_path))
}

#[tokio::test]
async fn test_spanner_emulator_single_node_cluster() {
    let table = "hedge_lock";
    let ddl = format!(
        "CREATE TABLE {table} (\
            name STRING(MAX) NOT NULL,\
            token TIMESTAMP OPTIONS (allow_commit_timestamp=true),\
            owner STRING(MAX)\
        ) PRIMARY KEY (name)"
    );
    let Some((_admin, client, db_path)) = setup_emulator_db(vec![ddl]).await else {
        return;
    };

    let addr = free_addr().await;
    let op = Op::builder()
        .client(client)
        .db(db_path)
        .table(table)
        .name("emu-test")
        .id(&addr)
        .duration(5)
        .sync_interval(Duration::from_secs(2))
        .leader_handler(|msg| async move {
            let mut out = b"pong:".to_vec();
            out.extend_from_slice(&msg);
            Ok(out)
        })
        .broadcast_handler(|msg| async move {
            let mut out = b"bc:".to_vec();
            out.extend_from_slice(&msg);
            Ok(out)
        })
        .build()
        .expect("build op");

    let cancel = CancellationToken::new();
    let handle = op.run(cancel.clone()).await.expect("run op");

    let mut became_leader = false;
    for _ in 0..40 {
        if op.has_lock().0 {
            became_leader = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(became_leader, "expected node to become leader");
    assert_eq!(op.leader().await.expect("leader"), addr);
    assert_eq!(op.send(b"hi").await.expect("send"), b"pong:hi");

    let outs = op.broadcast(b"all", None).await;
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].reply, b"bc:all");
    assert!(outs[0].error.is_none());

    cancel.cancel();
    let _ = handle.await;
}
