//! `rheo` — admin / inspection CLI for the rheod admission daemon.
//!
//! Mirrors the unix daemon-CLI convention (sshd/ssh, systemd/systemctl,
//! journald/journalctl). One bin in this crate per role:
//!   - `rheod` — long-running daemon
//!   - `cargo-shim` — wrapper on PATH for cargo
//!   - `rheo` — user-facing admin surface (this file)
//!
//! Subcommands:
//!   - status   daemon health: pid, uptime, sockets, route count, jobs in flight
//!   - routes   list each route with quota breakdown and active jobs/lanes
//!   - show     full state + event history of one job by jid
//!   - rpc      send one protocol JSON message and print one response JSON line
//!   - watch    live tail of events; --json for raw, otherwise colored lines
//!   - ping     quick socket-reachability probe
//!
//! Connects to the same Unix socket as cargo-shim (`$RHEOD_SOCK` or
//! `$XDG_RUNTIME_DIR/rheod.sock`). Sync I/O — clap is the only dep beyond the
//! protocol crate; no tokio runtime needed for an admin CLI.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};
use rheo_protocol::{InspectKind, Message, Response, Snapshot};

#[derive(Parser, Debug)]
#[command(name = "rheo", version, about = "rheod admin / inspection CLI")]
struct Cli {
    /// Socket path override. Defaults to $RHEOD_SOCK or
    /// $XDG_RUNTIME_DIR/rheod.sock.
    #[arg(long)]
    socket: Option<PathBuf>,

    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// Daemon health summary — pid (best-effort via /proc), socket reachability,
    /// jobs in flight, route count, db path.
    Status,
    /// List each route with current quota usage and active jobs/lanes.
    Routes,
    /// Full state + event history for one job by jid.
    Show {
        jid: String,
    },
    /// Show announced work topology. Pass a run id to narrow the graph.
    Graph {
        run_id: Option<String>,
    },
    /// Send one raw protocol JSON message and print one response JSON line.
    ///
    /// This is the producer-side escape hatch for scripts that should not grow a
    /// Unix-socket client. `spaceship upgrade` uses it to announce topology
    /// before the first cargo job exists.
    Rpc {
        message: String,
    },
    /// Live tail of events. Default = colored line per event; --json = raw.
    Watch {
        #[arg(long)]
        json: bool,
    },
    /// Reachability probe. Exit 0 = socket alive, 1 = unreachable.
    Ping,
}

fn main() {
    let cli = Cli::parse();
    let socket = cli.socket.unwrap_or_else(default_socket);
    let exit = match cli.command {
        Cmd::Ping => cmd_ping(&socket),
        Cmd::Status => cmd_status(&socket),
        Cmd::Routes => cmd_routes(&socket),
        Cmd::Show { jid } => cmd_show(&socket, &jid),
        Cmd::Graph { run_id } => cmd_graph(&socket, run_id.as_deref()),
        Cmd::Rpc { message } => cmd_rpc(&socket, &message),
        Cmd::Watch { json } => cmd_watch(&socket, json),
    };
    std::process::exit(exit);
}

fn cmd_rpc(socket: &PathBuf, message: &str) -> i32 {
    let msg = match serde_json::from_str::<Message>(message) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("rheo: rpc: decode request: {e}");
            return 2;
        }
    };
    let mut conn = match Conn::open(socket) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("rheo: rpc: {e}");
            return 1;
        }
    };
    let resp = match conn.request(&msg) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("rheo: rpc: {e}");
            return 1;
        }
    };
    match serde_json::to_string(&resp) {
        Ok(line) => {
            println!("{line}");
            0
        }
        Err(e) => {
            eprintln!("rheo: rpc: encode response: {e}");
            1
        }
    }
}

fn cmd_graph(socket: &PathBuf, run_id: Option<&str>) -> i32 {
    let mut conn = match Conn::open(socket) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("rheo: graph: {e}");
            return 1;
        }
    };
    let resp = match conn.request(&Message::InspectGraph {
        run_id: run_id.map(str::to_owned),
    }) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("rheo: graph: {e}");
            return 1;
        }
    };
    match resp {
        Response::Snapshot {
            snapshot: Snapshot::Graph { nodes },
        } => {
            if nodes.is_empty() {
                println!("graph: (empty)");
                return 0;
            }
            for node in nodes {
                let indent = match node.kind {
                    rheo_protocol::WorkNodeKind::Run => "",
                    rheo_protocol::WorkNodeKind::Group => "  ",
                    rheo_protocol::WorkNodeKind::Step => "    ",
                };
                let progress = node
                    .progress_pct
                    .map(|p| format!(" {p}%"))
                    .unwrap_or_default();
                let jobs = if node.attached_jids.is_empty() {
                    String::new()
                } else {
                    format!(" jobs={}", node.attached_jids.join(","))
                };
                let msg = node
                    .message
                    .as_deref()
                    .map(|m| format!(" {m}"))
                    .unwrap_or_default();
                println!(
                    "{indent}{} [{}] {}{}{}{}",
                    node.label,
                    node.state.as_str(),
                    node.node_id,
                    progress,
                    jobs,
                    msg
                );
            }
            0
        }
        Response::Error { message } => {
            eprintln!("rheo: graph: {message}");
            1
        }
        other => {
            eprintln!("rheo: graph: unexpected response: {other:?}");
            1
        }
    }
}

// ---- subcommand impls ----

fn cmd_ping(socket: &PathBuf) -> i32 {
    let mut conn = match Conn::open(socket) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("rheo: unreachable: {e}");
            return 1;
        }
    };
    match conn.request(&Message::Ping) {
        Ok(Response::Pong) => {
            println!("pong");
            0
        }
        Ok(other) => {
            eprintln!("rheo: unexpected response: {other:?}");
            1
        }
        Err(e) => {
            eprintln!("rheo: ping failed: {e}");
            1
        }
    }
}

fn cmd_status(socket: &PathBuf) -> i32 {
    let mut conn = match Conn::open(socket) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("rheo: status: socket unreachable: {e}");
            println!("daemon: down");
            println!("socket: {}", socket.display());
            return 1;
        }
    };
    // Snapshot inspect for jobs/lanes count.
    let resp = match conn.request(&Message::Inspect {
        kind: InspectKind::Snapshot,
        key: None,
    }) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("rheo: status inspect failed: {e}");
            return 1;
        }
    };
    let (job_count, in_flight, lane_count) = match resp {
        Response::Snapshot {
            snapshot: Snapshot::Full { jobs, lanes },
        } => {
            let in_flight = jobs
                .iter()
                .filter(|j| {
                    matches!(
                        j.state,
                        rheo_protocol::JobState::Granted
                            | rheo_protocol::JobState::Running
                            | rheo_protocol::JobState::Waiting
                            | rheo_protocol::JobState::Queued
                    )
                })
                .count();
            (jobs.len(), in_flight, lanes.len())
        }
        Response::Error { message } => {
            eprintln!("rheo: status: {message}");
            return 1;
        }
        other => {
            eprintln!("rheo: status: unexpected response: {other:?}");
            return 1;
        }
    };
    // Try to find rheod's pid by walking /proc; lookup is best-effort and
    // entirely cosmetic. We match `comm == "rheod"`.
    let pid = find_pid_by_comm("rheod");
    println!("daemon: up");
    if let Some(p) = pid {
        println!("pid:    {p}");
    } else {
        println!("pid:    (not found in /proc)");
    }
    println!("socket: {}", socket.display());
    println!("jobs:   {job_count} ({in_flight} in flight)");
    println!("lanes:  {lane_count}");
    0
}

fn cmd_routes(socket: &PathBuf) -> i32 {
    let mut conn = match Conn::open(socket) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("rheo: routes: {e}");
            return 1;
        }
    };
    let resp = match conn.request(&Message::Inspect {
        kind: InspectKind::Route,
        key: None,
    }) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("rheo: routes: {e}");
            return 1;
        }
    };
    match resp {
        Response::Snapshot {
            snapshot: Snapshot::Routes { routes },
        } => {
            for r in routes {
                println!("route: {}", r.name);
                println!("  active_jobs: {}", r.active_jobs);
                if r.quotas.is_empty() {
                    println!("  quotas: (none)");
                } else {
                    println!("  quotas:");
                    let mut q: Vec<_> = r.quotas.iter().collect();
                    q.sort_by(|a, b| a.0.cmp(b.0));
                    for (name, b) in q {
                        // The reserve carve-out is the entire reason this CLI
                        // exists — print it prominently.
                        let bulk_cap = (b.capacity - b.reserved_for_focus).max(0.0);
                        println!(
                            "    {name}: total={:.0} reserved_for_focus={:.0} \
                             | focus_in_use={:.1} bulk_in_use={:.1} \
                             (bulk_cap={:.0})",
                            b.capacity,
                            b.reserved_for_focus,
                            b.in_use_focus,
                            b.in_use_bulk,
                            bulk_cap
                        );
                    }
                }
                if r.lanes.is_empty() {
                    println!("  lanes: (idle)");
                } else {
                    println!("  lanes:");
                    for l in r.lanes {
                        let holder = l.holder_jid.as_deref().unwrap_or("-");
                        println!(
                            "    {} holder={holder} waiting={}",
                            l.lane,
                            l.waiting.len()
                        );
                    }
                }
            }
            0
        }
        Response::Error { message } => {
            eprintln!("rheo: routes: {message}");
            1
        }
        other => {
            eprintln!("rheo: routes: unexpected response: {other:?}");
            1
        }
    }
}

fn cmd_show(socket: &PathBuf, jid: &str) -> i32 {
    let mut conn = match Conn::open(socket) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("rheo: show: {e}");
            return 1;
        }
    };
    let resp = match conn.request(&Message::Inspect {
        kind: InspectKind::Job,
        key: Some(jid.to_owned()),
    }) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("rheo: show: {e}");
            return 1;
        }
    };
    match resp {
        Response::Snapshot {
            snapshot: Snapshot::Job { job },
        } => {
            // Note: the daemon's Inspect::Job returns the in-memory snapshot
            // only. Event history would need a follow-up query; for Cut 2 we
            // print the live state + a tail line. (Adding a Message::Events
            // variant for full audit trail is a Cut 3 polish item.)
            println!("jid:          {}", job.jid);
            println!("route:        {}", job.route.as_str());
            println!("band:         {}", job.band.as_str());
            println!("state:        {}", job.state.as_str());
            if let Some(lane) = &job.lane {
                println!("lane:         {lane}");
            }
            println!("submitted_ms: {}", job.submitted_ms);
            if let Some(g) = job.granted_ms {
                println!("granted_ms:   {g} (queue_ms={})", g.saturating_sub(job.submitted_ms));
            }
            if let Some(f) = job.finished_ms {
                let total = f.saturating_sub(job.submitted_ms);
                let run = job.granted_ms.map(|g| f.saturating_sub(g));
                println!(
                    "finished_ms:  {f} (total_ms={total}{})",
                    run.map(|r| format!(" run_ms={r}")).unwrap_or_default()
                );
            }
            if let Some(ec) = job.exit_code {
                println!("exit_code:    {ec}");
            }
            if let Some(cwd) = &job.cwd {
                println!("cwd:          {cwd}");
            }
            if !job.argv.is_empty() {
                println!("argv:         {}", job.argv.join(" "));
            }
            0
        }
        Response::Error { message } => {
            eprintln!("rheo: show: {message}");
            1
        }
        other => {
            eprintln!("rheo: show: unexpected response: {other:?}");
            1
        }
    }
}

fn cmd_watch(socket: &PathBuf, json: bool) -> i32 {
    let stream = match UnixStream::connect(socket) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("rheo: watch: connect: {e}");
            return 1;
        }
    };
    let mut writer = match stream.try_clone() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("rheo: watch: clone: {e}");
            return 1;
        }
    };
    let mut reader = BufReader::new(stream);
    let sub = Message::Subscribe;
    let mut s = match serde_json::to_string(&sub) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("rheo: watch: encode: {e}");
            return 1;
        }
    };
    s.push('\n');
    if let Err(e) = writer.write_all(s.as_bytes()) {
        eprintln!("rheo: watch: write subscribe: {e}");
        return 1;
    }
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => return 0,
            Ok(_) => {}
            Err(e) => {
                eprintln!("rheo: watch: read: {e}");
                return 1;
            }
        }
        if json {
            // Pass-through.
            print!("{line}");
            let _ = std::io::stdout().flush();
            continue;
        }
        match serde_json::from_str::<Response>(&line) {
            Ok(Response::Event { event }) => {
                // Colored line format. Color escapes are inline so we don't
                // need a colored-text dep — keep the bin tiny.
                let kind_color = match event.kind {
                    rheo_protocol::EventKind::Submitted => "\x1b[36m", // cyan
                    rheo_protocol::EventKind::Queued => "\x1b[34m",    // blue
                    rheo_protocol::EventKind::Granted => "\x1b[32m",   // green
                    rheo_protocol::EventKind::Started => "\x1b[32m",
                    rheo_protocol::EventKind::Progress => "\x1b[37m",  // grey
                    rheo_protocol::EventKind::Released => "\x1b[33m",  // yellow
                    rheo_protocol::EventKind::Finished => "\x1b[32m",
                    rheo_protocol::EventKind::Canceled => "\x1b[33m",
                    rheo_protocol::EventKind::Failed => "\x1b[31m",    // red
                };
                let reset = "\x1b[0m";
                let kind = format!("{:?}", event.kind);
                let msg_suffix = event
                    .message
                    .as_deref()
                    .map(|m| format!(" {m}"))
                    .unwrap_or_default();
                println!(
                    "{} {kind_color}{:>9}{reset} {} state={}{msg_suffix}",
                    fmt_ts(event.ts_ms),
                    kind,
                    event.jid,
                    event.state.as_str()
                );
                let _ = std::io::stdout().flush();
            }
            Ok(_) => {
                // Other response types arrive only if the daemon goes weird.
                print!("{line}");
            }
            Err(_) => {
                // Bad JSON — daemon noise; print raw.
                print!("{line}");
            }
        }
    }
}

// ---- shared plumbing ----

struct Conn {
    writer: UnixStream,
    reader: BufReader<UnixStream>,
}

impl Conn {
    fn open(path: &PathBuf) -> std::io::Result<Self> {
        let stream = UnixStream::connect(path)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let writer = stream.try_clone()?;
        Ok(Self {
            writer,
            reader: BufReader::new(stream),
        })
    }

    fn request(&mut self, msg: &Message) -> std::io::Result<Response> {
        let mut s = serde_json::to_string(msg).map_err(std::io::Error::other)?;
        s.push('\n');
        self.writer.write_all(s.as_bytes())?;
        let mut line = String::new();
        self.reader.read_line(&mut line)?;
        if line.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "rheod closed connection",
            ));
        }
        serde_json::from_str(&line).map_err(std::io::Error::other)
    }
}

fn default_socket() -> PathBuf {
    if let Ok(s) = std::env::var("RHEOD_SOCK") {
        return PathBuf::from(s);
    }
    if let Ok(runtime) = std::env::var("XDG_RUNTIME_DIR") {
        return PathBuf::from(runtime).join("rheod.sock");
    }
    PathBuf::from("/tmp/rheod.sock")
}

/// Best-effort pid lookup: scan /proc for a comm match. Used by `rheo status`
/// only — never load-bearing.
fn find_pid_by_comm(target: &str) -> Option<i32> {
    let entries = std::fs::read_dir("/proc").ok()?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let pid: i32 = match name.parse() {
            Ok(p) => p,
            Err(_) => continue,
        };
        let comm_path = format!("/proc/{pid}/comm");
        if let Ok(comm) = std::fs::read_to_string(&comm_path) {
            if comm.trim() == target {
                return Some(pid);
            }
        }
    }
    None
}

/// Render a unix-ms timestamp as HH:MM:SS.mmm. Cheap, no chrono dep.
fn fmt_ts(ts_ms: u64) -> String {
    let secs = (ts_ms / 1000) as i64;
    let ms = (ts_ms % 1000) as u32;
    // POSIX-only localtime via libc — pulling chrono just for this is silly.
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let t = secs as libc::time_t;
    unsafe { libc::localtime_r(&t, &mut tm) };
    format!(
        "{:02}:{:02}:{:02}.{:03}",
        tm.tm_hour, tm.tm_min, tm.tm_sec, ms
    )
}
