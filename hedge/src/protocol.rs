//! Line-delimited persistent wire protocol for `hedge_rs` cluster nodes.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use base64ct::{Base64, Encoding};
use log::debug;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};
use tokio_util::sync::CancellationToken;

use crate::common::{Error, MembersChangedHandler, MsgHandler};

pub(crate) const CMD_LEADER: &str = "LDR";
pub(crate) const CMD_PING: &str = "HEY";
pub(crate) const CMD_MEMBERS: &str = "MEM";
pub(crate) const CMD_SEND: &str = "SND";
pub(crate) const CMD_BROADCAST: &str = "ALL";
pub(crate) const CMD_ACK: &str = "ACK";
pub(crate) const CMD_ERR: &str = "ERR";

#[derive(Clone)]
pub(crate) struct ProtocolContext {
    pub(crate) self_id: String,
    pub(crate) is_leader: Arc<dyn Fn() -> bool + Send + Sync>,
    pub(crate) members: Arc<Mutex<HashSet<String>>>,
    pub(crate) fn_leader: Option<MsgHandler>,
    pub(crate) fn_broadcast: Option<MsgHandler>,
    pub(crate) fn_members_changed: Option<MembersChangedHandler>,
}

/// Serves one persistent TCP connection, reading newline-terminated commands
/// until EOF, I/O error, or cancellation.
pub(crate) async fn serve_connection(stream: TcpStream, ctx: ProtocolContext, cancel: CancellationToken) {
    let _ = stream.set_nodelay(true);
    let mut reader = BufReader::new(stream);
    let mut line = String::new();

    loop {
        line.clear();
        let read_res = tokio::select! {
            _ = cancel.cancelled() => return,
            res = reader.read_line(&mut line) => res,
        };

        match read_res {
            Ok(0) => return,
            Ok(_) => {}
            Err(e) => {
                debug!("[{}] connection read error: {e}", ctx.self_id);
                return;
            }
        }

        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            continue;
        }

        let reply = dispatch(trimmed, &ctx).await;
        if let Err(e) = reader.get_mut().write_all(reply.as_bytes()).await {
            debug!("[{}] connection write error: {e}", ctx.self_id);
            return;
        }
        if let Err(e) = reader.get_mut().flush().await {
            debug!("[{}] connection flush error: {e}", ctx.self_id);
            return;
        }
    }
}

async fn dispatch(msg: &str, ctx: &ProtocolContext) -> String {
    let (cmd, arg) = match msg.split_once(' ') {
        Some((c, a)) => (c, Some(a)),
        None => (msg, None),
    };

    match cmd {
        CMD_LEADER => {
            if (ctx.is_leader)() {
                format!("{CMD_ACK}\n")
            } else {
                format_err("not leader")
            }
        }
        CMD_PING => match arg {
            None | Some("") => format!("{CMD_ACK}\n"),
            Some(member_id) => {
                let (diff, encoded) = {
                    let mut members = ctx.members.lock().unwrap();
                    let old_len = members.len() as i64;
                    members.insert(member_id.to_string());
                    let new_len = members.len() as i64;
                    let encoded = encode_members(&members);
                    (new_len - old_len, encoded)
                };

                if diff != 0
                    && let Some(cb) = &ctx.fn_members_changed
                {
                    cb(diff).await;
                }

                format!("{CMD_ACK} {encoded}\n")
            }
        },
        CMD_MEMBERS => {
            let Some(b64) = arg else {
                return format_err("missing members payload");
            };
            let decoded = match Base64::decode_vec(b64) {
                Ok(v) => v,
                Err(e) => return format_err(&format!("invalid base64: {e}")),
            };
            let mut next: HashSet<String> = match serde_json::from_slice(&decoded) {
                Ok(set) => set,
                Err(e) => return format_err(&format!("invalid members json: {e}")),
            };
            next.insert(ctx.self_id.clone());

            let diff = {
                let mut members = ctx.members.lock().unwrap();
                let old_len = members.len() as i64;
                *members = next;
                members.len() as i64 - old_len
            };

            if diff != 0
                && let Some(cb) = &ctx.fn_members_changed
            {
                cb(diff).await;
            }

            format!("{CMD_ACK}\n")
        }
        CMD_SEND => {
            if !(ctx.is_leader)() {
                return format_err(&Error::NoLeader.to_string());
            }
            let Some(handler) = &ctx.fn_leader else {
                return format_err(&Error::NoHandler.to_string());
            };
            let Some(b64) = arg else {
                return format_err("missing payload");
            };
            let decoded = match Base64::decode_vec(b64) {
                Ok(v) => v,
                Err(e) => return format_err(&format!("invalid base64: {e}")),
            };
            match handler(decoded).await {
                Ok(reply) => format!("{CMD_ACK} {}\n", Base64::encode_string(&reply)),
                Err(err) => format_err(&err),
            }
        }
        CMD_BROADCAST => {
            let Some(handler) = &ctx.fn_broadcast else {
                return format_err(&Error::NoHandler.to_string());
            };
            let Some(b64) = arg else {
                return format_err("missing payload");
            };
            let decoded = match Base64::decode_vec(b64) {
                Ok(v) => v,
                Err(e) => return format_err(&format!("invalid base64: {e}")),
            };
            match handler(decoded).await {
                Ok(reply) => format!("{CMD_ACK} {}\n", Base64::encode_string(&reply)),
                Err(err) => format_err(&err),
            }
        }
        _ => format_err("unknown command"),
    }
}

pub(crate) fn encode_members(members: &HashSet<String>) -> String {
    let mut list: Vec<&String> = members.iter().collect();
    list.sort();
    let json = serde_json::to_vec(&list).unwrap_or_else(|_| b"[]".to_vec());
    Base64::encode_string(&json)
}

pub(crate) fn decode_members(bytes: &[u8]) -> Result<HashSet<String>, Error> {
    let list: Vec<String> = serde_json::from_slice(bytes).map_err(|e| Error::Protocol(e.to_string()))?;
    Ok(list.into_iter().collect())
}

pub(crate) fn format_err(msg: &str) -> String {
    format!("{CMD_ERR} {}\n", Base64::encode_string(msg.as_bytes()))
}

/// Sends one newline-terminated command and reads one reply line within `timeout`.
pub(crate) async fn exchange_line(stream: &mut TcpStream, line: &str, timeout: Duration) -> Result<String, Error> {
    let res = tokio::time::timeout(timeout, async {
        stream.write_all(line.as_bytes()).await?;
        stream.flush().await?;
        let mut reader = BufReader::new(stream);
        let mut reply = String::new();
        let n = reader.read_line(&mut reply).await?;
        if n == 0 {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "peer closed connection",
            )));
        }
        Ok(reply)
    })
    .await;

    match res {
        Ok(inner) => inner,
        Err(_) => Err(Error::Timeout),
    }
}

/// Parses an `ACK [b64]` or `ERR <b64>` reply line.
pub(crate) fn parse_reply(line: &str) -> Result<Vec<u8>, Error> {
    let trimmed = line.trim_end_matches(['\r', '\n']);
    if trimmed == CMD_ACK {
        return Ok(Vec::new());
    }
    if let Some(rest) = trimmed.strip_prefix("ACK ") {
        return Base64::decode_vec(rest).map_err(|e| Error::Protocol(format!("invalid ack base64: {e}")));
    }
    if let Some(rest) = trimmed.strip_prefix("ERR ") {
        let bytes = Base64::decode_vec(rest).map_err(|e| Error::Protocol(format!("invalid err base64: {e}")))?;
        let msg = String::from_utf8_lossy(&bytes).into_owned();
        return Err(Error::Protocol(msg));
    }
    Err(Error::Protocol(format!("unexpected reply: {trimmed}")))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

    use tokio::net::TcpListener;

    use super::*;
    use crate::common::{wrap_members_handler, wrap_msg_handler};

    async fn spawn_protocol_server(
        is_leader: bool,
        with_handlers: bool,
    ) -> (
        String,
        Arc<AtomicBool>,
        Arc<Mutex<HashSet<String>>>,
        Arc<AtomicI64>,
        CancellationToken,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let leader_flag = Arc::new(AtomicBool::new(is_leader));
        let members = Arc::new(Mutex::new(HashSet::from([addr.clone()])));
        let last_diff = Arc::new(AtomicI64::new(0));
        let cancel = CancellationToken::new();

        let lf = leader_flag.clone();
        let ld = last_diff.clone();
        let ctx = ProtocolContext {
            self_id: addr.clone(),
            is_leader: Arc::new(move || lf.load(Ordering::Acquire)),
            members: members.clone(),
            fn_leader: with_handlers.then(|| {
                wrap_msg_handler(|msg| async move {
                    let mut out = b"leader:".to_vec();
                    out.extend_from_slice(&msg);
                    Ok(out)
                })
            }),
            fn_broadcast: with_handlers.then(|| {
                wrap_msg_handler(|msg| async move {
                    let mut out = b"bc:".to_vec();
                    out.extend_from_slice(&msg);
                    Ok(out)
                })
            }),
            fn_members_changed: Some(wrap_members_handler(move |diff| {
                let ld = ld.clone();
                async move {
                    ld.store(diff, Ordering::Release);
                }
            })),
        };

        let c = cancel.clone();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = c.cancelled() => break,
                    Ok((stream, _)) = listener.accept() => {
                        tokio::spawn(serve_connection(stream, ctx.clone(), c.clone()));
                    }
                }
            }
        });

        (addr, leader_flag, members, last_diff, cancel, handle)
    }

    #[tokio::test]
    async fn persistent_connection_handles_all_commands() {
        let (addr, leader_flag, members, last_diff, cancel, server) = spawn_protocol_server(true, true).await;
        let mut stream = TcpStream::connect(&addr).await.unwrap();
        let timeout = Duration::from_secs(2);

        // LDR
        let rep = exchange_line(&mut stream, "LDR\n", timeout).await.unwrap();
        assert_eq!(parse_reply(&rep).unwrap(), b"");

        // HEY liveness
        let rep = exchange_line(&mut stream, "HEY\n", timeout).await.unwrap();
        assert_eq!(parse_reply(&rep).unwrap(), b"");

        // HEY member heartbeat
        let rep = exchange_line(&mut stream, "HEY 127.0.0.1:9001\n", timeout)
            .await
            .unwrap();
        let list = decode_members(&parse_reply(&rep).unwrap()).unwrap();
        assert!(list.contains(&addr));
        assert!(list.contains("127.0.0.1:9001"));
        assert_eq!(last_diff.load(Ordering::Acquire), 1);

        // MEM replace (always keeps self)
        let next = HashSet::from(["127.0.0.1:9002".to_string(), "127.0.0.1:9003".to_string()]);
        let rep = exchange_line(&mut stream, &format!("MEM {}\n", encode_members(&next)), timeout)
            .await
            .unwrap();
        assert_eq!(parse_reply(&rep).unwrap(), b"");
        let cur = members.lock().unwrap().clone();
        assert!(cur.contains(&addr));
        assert!(cur.contains("127.0.0.1:9002"));
        assert!(cur.contains("127.0.0.1:9003"));

        // SND as leader
        let payload = Base64::encode_string(b"ping");
        let rep = exchange_line(&mut stream, &format!("SND {payload}\n"), timeout)
            .await
            .unwrap();
        assert_eq!(parse_reply(&rep).unwrap(), b"leader:ping");

        // ALL broadcast
        let rep = exchange_line(&mut stream, &format!("ALL {payload}\n"), timeout)
            .await
            .unwrap();
        assert_eq!(parse_reply(&rep).unwrap(), b"bc:ping");

        // SND after losing leadership returns error
        leader_flag.store(false, Ordering::Release);
        let rep = exchange_line(&mut stream, &format!("SND {payload}\n"), timeout)
            .await
            .unwrap();
        assert!(parse_reply(&rep).unwrap_err().to_string().contains("no leader"));

        // LDR as follower returns error
        let rep = exchange_line(&mut stream, "LDR\n", timeout).await.unwrap();
        assert!(parse_reply(&rep).is_err());

        // Invalid base64 returns error
        let rep = exchange_line(&mut stream, "ALL !!!not-b64!!!\n", timeout)
            .await
            .unwrap();
        assert!(parse_reply(&rep).is_err());

        // Unknown command returns error
        let rep = exchange_line(&mut stream, "NOPE\n", timeout).await.unwrap();
        assert!(parse_reply(&rep).is_err());

        cancel.cancel();
        let _ = server.await;
    }

    #[tokio::test]
    async fn missing_handlers_return_no_handler_error() {
        let (addr, _, _, _, cancel, server) = spawn_protocol_server(true, false).await;
        let mut stream = TcpStream::connect(&addr).await.unwrap();
        let timeout = Duration::from_secs(2);
        let payload = Base64::encode_string(b"x");

        let rep = exchange_line(&mut stream, &format!("SND {payload}\n"), timeout)
            .await
            .unwrap();
        assert!(
            parse_reply(&rep)
                .unwrap_err()
                .to_string()
                .contains("no message handler")
        );

        let rep = exchange_line(&mut stream, &format!("ALL {payload}\n"), timeout)
            .await
            .unwrap();
        assert!(
            parse_reply(&rep)
                .unwrap_err()
                .to_string()
                .contains("no message handler")
        );

        cancel.cancel();
        let _ = server.await;
    }
}
