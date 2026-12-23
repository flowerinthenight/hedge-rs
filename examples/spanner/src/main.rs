use std::{env, time::Duration};

use anyhow::{Result, bail};
use hedge_rs::Op;
use log::{error, info};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args: Vec<String> = env::args().skip(1).collect();
    if args.len() < 4 {
        bail!("usage: example <spanner_db> <table> <host:port> <ctl_host:port>");
    }

    let db = args[0].clone();
    let table = args[1].clone();
    let id = args[2].clone();
    let ctl_addr = args[3].clone();

    let id_ldr = id.clone();
    let id_bc = id.clone();
    let id_cb = id.clone();
    let op = Op::builder()
        .db(db)
        .table(table)
        .name("hedge-rs")
        .id(id.clone())
        .duration(10)
        .sync_interval(Duration::from_secs(5))
        .debug(true)
        .leader_callback(move |_, state| {
            info!("[{id_cb}] leader={} token={}", state.leader, state.token);
        })
        .leader_handler(move |msg| {
            let id = id_ldr.clone();
            async move {
                let s = String::from_utf8_lossy(&msg);
                info!("[send] received: {s}");
                Ok(format!("echo '{s}' from leader:{id}").into_bytes())
            }
        })
        .broadcast_handler(move |msg| {
            let id = id_bc.clone();
            async move {
                let s = String::from_utf8_lossy(&msg);
                info!("[broadcast] received: {s}");
                Ok(format!("echo '{s}' from {id}").into_bytes())
            }
        })
        .members_changed_handler(|diff| async move {
            info!("[members] changed by {diff}");
        })
        .build()?;

    let cancel = CancellationToken::new();
    let handle = op.run(cancel.clone()).await?;

    let ctl_op = op.clone();
    let ctl_cancel = cancel.clone();
    tokio::spawn(async move {
        let listener = match TcpListener::bind(&ctl_addr).await {
            Ok(l) => l,
            Err(e) => {
                error!("control server bind failed on {ctl_addr}: {e}");
                return;
            }
        };
        info!("control server listening on {ctl_addr}");

        loop {
            let (mut stream, _) = tokio::select! {
                _ = ctl_cancel.cancelled() => break,
                res = listener.accept() => match res {
                    Ok(v) => v,
                    Err(e) => {
                        error!("control accept failed: {e}");
                        break;
                    }
                }
            };

            let mut line = String::new();
            let mut reader = BufReader::new(&mut stream);
            if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                continue;
            }
            let cmd = line.trim();
            let reply = if let Some(payload) = cmd.strip_prefix("send ") {
                match ctl_op.send(payload.as_bytes()).await {
                    Ok(bytes) => format!("ok: {}\n", String::from_utf8_lossy(&bytes)),
                    Err(e) => format!("err: {e}\n"),
                }
            } else if let Some(payload) = cmd.strip_prefix("broadcast ") {
                let outs = ctl_op.broadcast(payload.as_bytes(), None).await;
                let mut out = String::new();
                for o in outs {
                    match o.error {
                        Some(err) => out.push_str(&format!("{} err: {err}\n", o.id)),
                        None => out.push_str(&format!("{} ok: {}\n", o.id, String::from_utf8_lossy(&o.reply))),
                    }
                }
                out
            } else if cmd == "members" {
                format!("{}\n", ctl_op.members().join(","))
            } else if cmd == "leader" {
                match ctl_op.leader().await {
                    Ok(l) => format!("{l}\n"),
                    Err(e) => format!("err: {e}\n"),
                }
            } else if cmd == "q" {
                ctl_cancel.cancel();
                "bye\n".to_string()
            } else {
                "commands: send <msg>, broadcast <msg>, members, leader, q\n".to_string()
            };
            let _ = stream.write_all(reply.as_bytes()).await;
        }
    });

    wait_for_shutdown().await;
    cancel.cancel();
    let _ = handle.await;
    info!("[{id}] shut down");
    Ok(())
}

async fn wait_for_shutdown() {
    #[cfg(unix)]
    {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
