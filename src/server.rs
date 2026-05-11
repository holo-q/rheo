//! Unix-socket server. One task per connection. Newline-delimited JSON.
//! Per-line dispatch into the admission engine. Subscribe holds the
//! connection open and tails the broadcast bus.

use std::path::{Path, PathBuf};

use rheo_protocol::{Message, Response};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};

use crate::admission::Admission;
use crate::events::BusEvent;

pub fn default_socket_path() -> PathBuf {
    if let Ok(s) = std::env::var("RHEOD_SOCK") {
        return PathBuf::from(s);
    }
    if let Ok(runtime) = std::env::var("XDG_RUNTIME_DIR") {
        return PathBuf::from(runtime).join("rheod.sock");
    }
    PathBuf::from("/tmp/rheod.sock")
}

pub async fn serve(socket: &Path, admission: Admission) -> anyhow::Result<()> {
    if let Some(parent) = socket.parent() {
        tokio::fs::create_dir_all(parent).await.ok();
    }
    // If a stale socket file exists, refuse if a daemon is alive, else clean.
    if socket.exists() {
        match UnixStream::connect(socket).await {
            Ok(_) => anyhow::bail!("rheod is already listening at {}", socket.display()),
            Err(_) => {
                tokio::fs::remove_file(socket).await.ok();
            }
        }
    }
    let listener = UnixListener::bind(socket)?;
    tracing::info!(socket = %socket.display(), "rheod listening");
    loop {
        let (stream, _) = listener.accept().await?;
        let admission = admission.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_conn(stream, admission).await {
                tracing::debug!(error = %e, "conn closed with error");
            }
        });
    }
}

async fn handle_conn(stream: UnixStream, admission: Admission) -> anyhow::Result<()> {
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read).lines();
    while let Some(line) = reader.next_line().await? {
        if line.is_empty() {
            continue;
        }
        let response = dispatch(&line, &admission, &mut write).await;
        match response {
            DispatchOutcome::Reply(resp) => {
                let mut text = serde_json::to_string(&resp)?;
                text.push('\n');
                write.write_all(text.as_bytes()).await?;
            }
            DispatchOutcome::ConsumedConnection => return Ok(()),
        }
    }
    Ok(())
}

enum DispatchOutcome {
    Reply(Response),
    ConsumedConnection,
}

async fn dispatch(
    line: &str,
    admission: &Admission,
    write: &mut tokio::net::unix::OwnedWriteHalf,
) -> DispatchOutcome {
    let msg: Message = match serde_json::from_str(line) {
        Ok(m) => m,
        Err(e) => {
            return DispatchOutcome::Reply(Response::Error {
                message: format!("parse: {e}"),
            });
        }
    };
    match msg {
        Message::Ping => DispatchOutcome::Reply(Response::Pong),
        Message::Submit { spec } => match admission.submit(spec).await {
            Ok(jid) => DispatchOutcome::Reply(Response::Accepted { jid }),
            Err(e) => DispatchOutcome::Reply(Response::Error { message: e.to_string() }),
        },
        Message::Await { jid } => match admission.await_grant(&jid).await {
            Ok(grant) => DispatchOutcome::Reply(Response::Grant { grant }),
            Err(e) => DispatchOutcome::Reply(Response::Error { message: e.to_string() }),
        },
        Message::Finish { lease_id, duration_ms, exit_code } => {
            match admission.finish(&lease_id, duration_ms, exit_code).await {
                Ok(_) => DispatchOutcome::Reply(Response::Ok),
                Err(e) => DispatchOutcome::Reply(Response::Error { message: e.to_string() }),
            }
        }
        Message::Inspect { kind, key } => {
            DispatchOutcome::Reply(admission.inspect(kind, key).await)
        }
        Message::Subscribe => {
            // Tail the bus until the connection closes. Returns
            // `ConsumedConnection` so the outer loop stops trying to read more
            // lines from this socket.
            let mut rx = admission.bus.subscribe();
            loop {
                match rx.recv().await {
                    Ok(event) => {
                        let resp = match event {
                            BusEvent::Job(event) => Response::Event { event },
                            BusEvent::Topology(event) => Response::Topology { event },
                        };
                        let mut text = match serde_json::to_string(&resp) {
                            Ok(s) => s,
                            Err(_) => return DispatchOutcome::ConsumedConnection,
                        };
                        text.push('\n');
                        if write.write_all(text.as_bytes()).await.is_err() {
                            return DispatchOutcome::ConsumedConnection;
                        }
                    }
                    Err(_) => return DispatchOutcome::ConsumedConnection,
                }
            }
        }
        Message::Release { lease_id } => match admission.release(&lease_id).await {
            Ok(_) => DispatchOutcome::Reply(Response::Ok),
            Err(e) => DispatchOutcome::Reply(Response::Error { message: e.to_string() }),
        },
        Message::Update { jid, progress_pct, message } => {
            match admission.update_job(&jid, progress_pct, message).await {
                Ok(_) => DispatchOutcome::Reply(Response::Ok),
                Err(e) => DispatchOutcome::Reply(Response::Error { message: e.to_string() }),
            }
        }
        Message::AnnounceRun { spec } => match admission.announce_run(spec).await {
            Ok(run_id) => DispatchOutcome::Reply(Response::RunAccepted { run_id }),
            Err(e) => DispatchOutcome::Reply(Response::Error { message: e.to_string() }),
        },
        Message::AnnounceNodes { run_id, nodes } => match admission.announce_nodes(&run_id, nodes).await {
            Ok(node_ids) => DispatchOutcome::Reply(Response::NodesAccepted { node_ids }),
            Err(e) => DispatchOutcome::Reply(Response::Error { message: e.to_string() }),
        },
        Message::UpdateNode { node_id, update } => match admission.update_node(&node_id, update).await {
            Ok(_) => DispatchOutcome::Reply(Response::Ok),
            Err(e) => DispatchOutcome::Reply(Response::Error { message: e.to_string() }),
        },
        Message::AttachJob { node_id, jid } => match admission.attach_job(&node_id, &jid).await {
            Ok(_) => DispatchOutcome::Reply(Response::Ok),
            Err(e) => DispatchOutcome::Reply(Response::Error { message: e.to_string() }),
        },
        Message::InspectGraph { run_id } => {
            DispatchOutcome::Reply(Response::Snapshot {
                snapshot: rheo_protocol::Snapshot::Graph {
                    nodes: admission.graph_snapshot(run_id.as_deref()).await,
                },
            })
        }
        Message::Cancel { .. }
        | Message::Routes
        | Message::Resume { .. } => DispatchOutcome::Reply(Response::Error {
            message: "not implemented".to_owned(),
        }),
    }
}
