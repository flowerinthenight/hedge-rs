use std::{env, sync::Arc, time::Duration};

use anyhow::{Result, bail};
use hedge_rs::clockbound::{ClockBoundClock, Op};
use log::{error, info};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio_util::sync::CancellationToken;

fn print_usage() {
    eprintln!(
        "Usage: example-cb --dsn <postgres_dsn> [--table <name>] [--name <lock>] \
         [--id <host:port>] [--duration <secs>] [--sync-secs <secs>] \
         [--shm <path>] [--vmclock <path>] [--ctl <host:port>] [--dbg]"
    );
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args: Vec<String> = env::args().skip(1).collect();

    let mut dsn = env::var("POSTGRES_DSN").unwrap_or_default();
    let mut table = String::from("testlease");
    let mut name = String::from("hedge-cb");
    let mut id = String::from("127.0.0.1:8080");
    let mut duration: u64 = 10;
    let mut sync_secs: u64 = 5;
    let mut shm_path: Option<String> = None;
    let mut vmclock_path: Option<String> = None;
    let mut ctl_addr: Option<String> = None;
    let mut dbg = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-dsn" | "--dsn" if i + 1 < args.len() => {
                dsn = args[i + 1].clone();
                i += 2;
            }
            "-table" | "--table" if i + 1 < args.len() => {
                table = args[i + 1].clone();
                i += 2;
            }
            "-name" | "--name" if i + 1 < args.len() => {
                name = args[i + 1].clone();
                i += 2;
            }
            "-id" | "--id" if i + 1 < args.len() => {
                id = args[i + 1].clone();
                i += 2;
            }
            "-duration" | "--duration" if i + 1 < args.len() => {
                duration = args[i + 1].parse()?;
                i += 2;
            }
            "--sync-secs" if i + 1 < args.len() => {
                sync_secs = args[i + 1].parse()?;
                i += 2;
            }
            "--shm" if i + 1 < args.len() => {
                shm_path = Some(args[i + 1].clone());
                i += 2;
            }
            "--vmclock" if i + 1 < args.len() => {
                vmclock_path = Some(args[i + 1].clone());
                i += 2;
            }
            "--ctl" if i + 1 < args.len() => {
                ctl_addr = Some(args[i + 1].clone());
                i += 2;
            }
            "-dbg" | "--dbg" => {
                dbg = true;
                i += 1;
            }
            "-h" | "--help" => {
                print_usage();
                return Ok(());
            }
            other => {
                bail!("unknown argument: {other}");
            }
        }
    }

    if dsn.is_empty() {
        print_usage();
        bail!("provide --dsn or set POSTGRES_DSN");
    }

    let clock = match (shm_path.as_deref(), vmclock_path.as_deref()) {
        (Some(shm), Some(vm)) => Arc::new(ClockBoundClock::open_with_paths(shm, vm)?),
        (Some(shm), None) => Arc::new(ClockBoundClock::open_with_paths(shm, "/dev/vmclock0")?),
        (None, Some(vm)) => Arc::new(ClockBoundClock::open_with_paths("/var/run/clockbound/shm1", vm)?),
        (None, None) => Arc::new(ClockBoundClock::open()?),
    };

    let id_ldr = id.clone();
    let id_bc = id.clone();
    let id_cb = id.clone();
    let op = Op::builder()
        .dsn(dsn)
        .table(table)
        .name(name)
        .id(id.clone())
        .duration(duration)
        .sync_interval(Duration::from_secs(sync_secs))
        .ensure_table(true)
        .clock(clock)
        .debug(dbg)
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

    if let Some(ctl_addr) = ctl_addr {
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
    }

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
