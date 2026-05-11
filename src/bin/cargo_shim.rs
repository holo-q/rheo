//! `cargo-shim` — front for `~/Workspace/Bin/cargo`.
//!
//! Hot path. Avoid pulling in the tokio runtime; sync `UnixStream` with a
//! 100ms connect timeout is plenty for "is rheod alive?". If yes, send
//! `Submit` → wait for `Grant` → exec `cargo` with the env patch → on exit
//! send `Finish`. If no (or any wire error pre-grant), fall through to
//! `cargo-gate` (the existing bash flock script) so the rollback path stays
//! intact.
//!
//! NOTE: rheod itself preserves correctness even if it dies after granting —
//! cargo's own build-dir lock catches actual races, and the daemon will
//! best-effort release stale leases on restart (Cut 2). This shim doesn't
//! need to do anything special on rheod death after grant.
//!
//! ## Cut 2: auto-banding (no `--band` flag, ever)
//!
//! Bands are inferred via a precedence chain (first match wins):
//!
//!   1. `RHEO_BAND` env var (`focus` | `bulk`) — explicit override
//!   2. Parent process tree contains a "bulk parent" pattern — bulk
//!      (e.g. `spaceship-upgrade`, `babeld upgrade`)
//!   3. `stderr` is NOT a TTY — bulk (assumed scripted/pipelined)
//!   4. Otherwise — focus
//!
//! The bulk-parents list is configurable in `routes.toml` but defaults to
//! `["spaceship-upgrade", "spaceship", "babeld"]`. We walk `/proc/<ppid>` up
//! to PID 1 (or until we exit our cgroup namespace, which appears as parent
//! 0). No tokio, no async, no allocations beyond a few short Strings.

use std::collections::HashMap;
use std::env;
use std::fs;
use std::io::{BufRead, BufReader, IsTerminal, Read, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use rheo_protocol::{
    Band, JobSpec, Message, NodeSpec, NodeUpdate, Response, Route, RunSpec, WorkNodeKind,
    WorkNodeState,
};

const CONNECT_TIMEOUT: Duration = Duration::from_millis(100);
const FALLBACK_PATH: &str = "/home/nuck/Workspace/src/spaceship/cargo-gate";

/// Default bulk-parent process names. Mirrors `routes.toml` defaults but
/// lives here so `cargo-shim` doesn't need a config-file dependency on the
/// hot path. Override via `RHEO_BULK_PARENTS=comma,sep,list` (the daemon's
/// config drives the live policy; this is the wrapper's last-mile heuristic).
const DEFAULT_BULK_PARENTS: &[&str] = &["spaceship-upgrade", "spaceship", "babeld"];

fn main() {
    // Re-entrancy guard: cargo-gate sets HQ_CARGO_GATE_ACTIVE=1; rheo's grant
    // env_patch also sets it. Either way, we shouldn't try to admit again.
    if env::var_os("HQ_CARGO_GATE_ACTIVE").is_some_and(|v| v == "1") {
        exec_real_cargo();
    }

    let argv: Vec<String> = env::args().skip(1).collect();
    let cwd = env::current_dir()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|_| ".".to_owned());

    let socket_path = resolve_socket();

    // Try to admit via rheod; on any failure pre-grant, fall through.
    match try_admit(&socket_path, &argv, &cwd) {
        AdmitOutcome::Granted { jid, lease_id, env_patch, run_id, mut stream } => {
            let start = Instant::now();
            let exit_code = exec_with_env_patch(&argv, &env_patch, &jid, &lease_id, run_id.as_deref(), &socket_path);
            let duration_ms = start.elapsed().as_millis() as u64;
            // Best-effort finish; if the daemon died, we don't care.
            let _ = send_finish(&mut stream, &lease_id, duration_ms, exit_code);
            std::process::exit(exit_code);
        }
        AdmitOutcome::Bypass { lease_id, mut stream } => {
            // Metadata-class command — daemon admits immediately, no env
            // patch. Run cargo, then send Finish for accurate audit trail.
            let start = Instant::now();
            let exit_code = exec_no_env(&argv);
            let duration_ms = start.elapsed().as_millis() as u64;
            let _ = send_finish(&mut stream, &lease_id, duration_ms, exit_code);
            std::process::exit(exit_code);
        }
        AdmitOutcome::Fallback(reason) => {
            eprintln!("rheo: rheod unavailable ({reason}); falling back to cargo-gate flock");
            fallback_to_cargo_gate(argv);
        }
    }
}

enum AdmitOutcome {
    Granted {
        jid: String,
        lease_id: String,
        env_patch: HashMap<String, String>,
        run_id: Option<String>,
        stream: UnixStream,
    },
    Bypass {
        lease_id: String,
        stream: UnixStream,
    },
    Fallback(String),
}

fn try_admit(socket: &std::path::Path, argv: &[String], cwd: &str) -> AdmitOutcome {
    // Connect with timeout. tokio is overkill — sync nonblocking dance with a
    // small budget is enough for liveness probing.
    let stream = match connect_with_timeout(socket, CONNECT_TIMEOUT) {
        Ok(s) => s,
        Err(e) => return AdmitOutcome::Fallback(format!("connect: {e}")),
    };
    if let Err(e) = stream.set_read_timeout(Some(Duration::from_secs(60 * 60))) {
        return AdmitOutcome::Fallback(format!("set_read_timeout: {e}"));
    }
    let mut writer = match stream.try_clone() {
        Ok(s) => s,
        Err(e) => return AdmitOutcome::Fallback(format!("clone: {e}")),
    };
    let mut reader = BufReader::new(stream);

    // Cargo is now a topology producer, not just an admission client. If the
    // caller did not already place us under a run/node, pre-announce a run so
    // the jid is attached before the daemon mints grants and emits progress.
    let mut run_id = env::var("RHEO_RUN_ID").ok();
    let mut node_id = env::var("RHEO_NODE_ID").ok();
    if run_id.is_none() && node_id.is_none() && cargo_json_progress_supported(argv) {
        let spec = RunSpec {
            run_id: None,
            label: cargo_run_label(argv),
            metadata: cargo_run_metadata(argv, cwd),
        };
        if let Err(e) = write_msg(&mut writer, &Message::AnnounceRun { spec }) {
            return AdmitOutcome::Fallback(format!("announce run write: {e}"));
        }
        match read_response(&mut reader) {
            Ok(Response::RunAccepted { run_id: accepted }) => {
                node_id = Some(accepted.clone());
                run_id = Some(accepted);
            }
            Ok(Response::Error { message }) => {
                eprintln!("rheo cargo-shim: topology disabled for this run: {message}");
            }
            Ok(_) => {
                eprintln!("rheo cargo-shim: topology disabled: unexpected announce response");
            }
            Err(e) => return AdmitOutcome::Fallback(format!("announce run read: {e}")),
        }
    }

    // Submit.
    let band = pick_band(argv);
    let spec = JobSpec {
        route: Route::Cargo,
        band,
        parent_jid: None,
        cwd: cwd.to_owned(),
        argv: argv.to_vec(),
        metadata: Default::default(),
        estimate_hint: None,
        holder_pid: Some(std::process::id() as i64),
        holder_start_ticks: process_start_ticks(std::process::id() as i64),
        run_id: run_id.clone(),
        node_id: node_id.clone(),
    };
    let submit = Message::Submit { spec };
    if let Err(e) = write_msg(&mut writer, &submit) {
        return AdmitOutcome::Fallback(format!("submit write: {e}"));
    }
    let jid = match read_response(&mut reader) {
        Ok(Response::Accepted { jid }) => jid,
        Ok(Response::Error { message }) => return AdmitOutcome::Fallback(format!("submit error: {message}")),
        Ok(_) => return AdmitOutcome::Fallback("unexpected submit response".to_owned()),
        Err(e) => return AdmitOutcome::Fallback(format!("submit read: {e}")),
    };

    // Await grant.
    let await_msg = Message::Await { jid: jid.clone() };
    if let Err(e) = write_msg(&mut writer, &await_msg) {
        return AdmitOutcome::Fallback(format!("await write: {e}"));
    }
    match read_response(&mut reader) {
        Ok(Response::Grant { grant }) => {
            // Stream needs to stay alive for Finish; reassemble it.
            let stream = match reader.into_inner().try_clone() {
                Ok(s) => s,
                Err(e) => return AdmitOutcome::Fallback(format!("post-grant clone: {e}")),
            };
            if grant.claims.is_empty() && grant.env_patch.is_empty() {
                AdmitOutcome::Bypass {
                    lease_id: grant.lease_id,
                    stream,
                }
            } else {
                AdmitOutcome::Granted {
                    jid,
                    lease_id: grant.lease_id,
                    env_patch: grant.env_patch,
                    run_id,
                    stream,
                }
            }
        }
        Ok(Response::Error { message }) => AdmitOutcome::Fallback(format!("grant error: {message}")),
        Ok(_) => AdmitOutcome::Fallback("unexpected grant response".to_owned()),
        Err(e) => AdmitOutcome::Fallback(format!("grant read: {e}")),
    }
}

/// Determine the admission band for this invocation. Detection chain (first
/// match wins) — see module docs for rationale.
///
/// The user explicitly rejected a `--band` flag during Cut 1 review: bands
/// are not a thing the user thinks about; the wrapper infers, the daemon
/// honors. Power-user override is `RHEO_BAND=focus|bulk`.
fn pick_band(_argv: &[String]) -> Band {
    // 1. Explicit env override.
    if let Ok(v) = env::var("RHEO_BAND") {
        return match v.as_str() {
            "focus" => Band::Focus,
            "bulk" => Band::Bulk,
            // Unknown value falls through to heuristics; we don't want a typo
            // to silently force one band forever.
            _ => infer_band(),
        };
    }
    infer_band()
}

fn infer_band() -> Band {
    // 2. Parent process tree.
    if parent_chain_has_bulk_parent() {
        return Band::Bulk;
    }
    // 3. Stderr TTY check. If stderr is not a tty, we're being piped/scripted
    // — assume bulk. `libc::isatty(2)` returns 1 for tty; we negate.
    let stderr_is_tty = unsafe { libc::isatty(libc::STDERR_FILENO) } == 1;
    if !stderr_is_tty {
        return Band::Bulk;
    }
    // 4. Default: focus (interactive terminal, no upgrade orchestrator
    // ancestry, no scripted pipeline).
    Band::Focus
}

/// Walk up `/proc/<pid>/status` PPid lines starting from our parent, capping
/// at 16 hops to avoid pathological loops. For each ancestor read
/// `/proc/<pid>/comm` and check if it matches any bulk-parent pattern.
fn parent_chain_has_bulk_parent() -> bool {
    let bulk_parents = bulk_parent_list();
    if bulk_parents.is_empty() {
        return false;
    }
    let mut pid: i32 = unsafe { libc::getppid() };
    for _ in 0..16 {
        if pid <= 1 {
            return false;
        }
        let comm_path = format!("/proc/{pid}/comm");
        if let Ok(comm) = fs::read_to_string(&comm_path) {
            let comm = comm.trim();
            if bulk_parents.iter().any(|p| comm == p || comm.starts_with(p.as_str())) {
                return true;
            }
        }
        let status_path = format!("/proc/{pid}/status");
        let status = match fs::read_to_string(&status_path) {
            Ok(s) => s,
            Err(_) => return false,
        };
        let mut next: Option<i32> = None;
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("PPid:") {
                next = rest.trim().parse().ok();
                break;
            }
        }
        pid = match next {
            Some(p) if p != pid => p,
            _ => return false,
        };
    }
    false
}

fn bulk_parent_list() -> Vec<String> {
    if let Ok(s) = env::var("RHEO_BULK_PARENTS") {
        return s
            .split(',')
            .map(|p| p.trim().to_owned())
            .filter(|p| !p.is_empty())
            .collect();
    }
    DEFAULT_BULK_PARENTS.iter().map(|s| (*s).to_owned()).collect()
}

fn process_start_ticks(pid: i64) -> Option<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    parse_start_ticks(&stat)
}

fn parse_start_ticks(stat: &str) -> Option<u64> {
    // Field 2 (`comm`) is parenthesized and may contain spaces, so split after
    // the final `) `. Field 22 is process starttime; after removing pid+comm,
    // it is token index 19 in the remaining field list.
    let rest = stat.rsplit_once(") ")?.1;
    rest.split_whitespace().nth(19)?.parse().ok()
}

fn connect_with_timeout(path: &std::path::Path, _timeout: Duration) -> std::io::Result<UnixStream> {
    // std::os::unix::net::UnixStream lacks connect_timeout, but on Linux
    // local socket connect is essentially instant or fails fast — the kernel
    // refuses immediately when nothing is listening. So plain `connect` is
    // fine for the liveness probe.
    UnixStream::connect(path)
}

fn write_msg(stream: &mut UnixStream, msg: &Message) -> std::io::Result<()> {
    let mut s = serde_json::to_string(msg).map_err(std::io::Error::other)?;
    s.push('\n');
    stream.write_all(s.as_bytes())
}

fn read_response(reader: &mut BufReader<UnixStream>) -> std::io::Result<Response> {
    let mut line = String::new();
    reader.read_line(&mut line)?;
    if line.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "rheod closed connection",
        ));
    }
    serde_json::from_str(&line).map_err(std::io::Error::other)
}

fn send_finish(
    stream: &mut UnixStream,
    lease_id: &str,
    duration_ms: u64,
    exit_code: i32,
) -> std::io::Result<()> {
    let msg = Message::Finish {
        lease_id: lease_id.to_owned(),
        duration_ms,
        exit_code,
    };
    write_msg(stream, &msg)?;
    // Read and discard ack so the sqlite write completes before we exit; but
    // any error here we eat (rheod-late-death is non-fatal).
    let mut reader = BufReader::new(stream.try_clone()?);
    let _ = read_response(&mut reader);
    Ok(())
}

fn send_one_shot(socket: &std::path::Path, msg: &Message) -> std::io::Result<Response> {
    let stream = connect_with_timeout(socket, CONNECT_TIMEOUT)?;
    let mut writer = stream.try_clone()?;
    write_msg(&mut writer, msg)?;
    let mut reader = BufReader::new(stream);
    read_response(&mut reader)
}

fn send_update(
    socket: &std::path::Path,
    jid: &str,
    progress_pct: Option<u8>,
    message: String,
) -> std::io::Result<()> {
    let msg = Message::Update {
        jid: jid.to_owned(),
        progress_pct,
        message: Some(message),
    };
    let _ = send_one_shot(socket, &msg)?;
    Ok(())
}

fn send_release(socket: &std::path::Path, lease_id: &str) -> std::io::Result<()> {
    let msg = Message::Release {
        lease_id: lease_id.to_owned(),
    };
    let _ = send_one_shot(socket, &msg)?;
    Ok(())
}

fn send_announce_nodes(
    socket: &std::path::Path,
    run_id: &str,
    nodes: Vec<NodeSpec>,
) -> std::io::Result<Vec<String>> {
    let msg = Message::AnnounceNodes {
        run_id: run_id.to_owned(),
        nodes,
    };
    match send_one_shot(socket, &msg)? {
        Response::NodesAccepted { node_ids } => Ok(node_ids),
        Response::Error { message } => Err(std::io::Error::other(message)),
        _ => Err(std::io::Error::other("unexpected announce-nodes response")),
    }
}

fn send_update_node(
    socket: &std::path::Path,
    node_id: &str,
    update: NodeUpdate,
) -> std::io::Result<()> {
    let msg = Message::UpdateNode {
        node_id: node_id.to_owned(),
        update,
    };
    let _ = send_one_shot(socket, &msg)?;
    Ok(())
}

fn exec_with_env_patch(
    argv: &[String],
    env_patch: &HashMap<String, String>,
    jid: &str,
    lease_id: &str,
    run_id: Option<&str>,
    socket: &std::path::Path,
) -> i32 {
    let real_cargo = env::var("HQ_REAL_CARGO").unwrap_or_else(|_| "/usr/bin/cargo".to_owned());
    let capture = CargoJsonCapture::for_invocation(argv, jid, run_id);
    let cargo_argv = if capture.as_ref().is_some_and(|c| c.auto_injected) {
        argv_with_json_message_format(argv)
    } else {
        argv.to_vec()
    };
    let mut cmd = Command::new(real_cargo);
    cmd.args(&cargo_argv);
    for (k, v) in env_patch {
        cmd.env(k, v);
    }
    run_cargo_with_progress(cmd, jid, lease_id, socket, is_cargo_run(argv), capture)
}

fn run_cargo_with_progress(
    mut cmd: Command,
    jid: &str,
    lease_id: &str,
    socket: &std::path::Path,
    release_on_finished: bool,
    json_capture: Option<CargoJsonCapture>,
) -> i32 {
    cmd.stderr(Stdio::piped());
    if json_capture.is_some() {
        cmd.stdout(Stdio::piped());
    }
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(e) => {
            eprintln!("rheo cargo-shim: failed to exec cargo: {e}");
            return 127;
        }
    };
    let mut stderr = child.stderr.take();
    let mut stdout = child.stdout.take();
    let lease_id = lease_id.to_owned();
    let jid = jid.to_owned();
    let socket = socket.to_path_buf();
    let stderr_socket = socket.clone();
    let stderr_jid = jid.clone();
    let stderr_thread = thread::spawn(move || {
        let Some(stderr) = stderr.take() else {
            return;
        };
        let mut reader = BufReader::new(stderr);
        let mut progress = CargoProgress::default();
        let relay_live_progress = std::io::stderr().is_terminal();
        let mut released = false;
        let mut frame = Vec::new();
        let mut byte = [0_u8; 1];
        loop {
            let read = match reader.read(&mut byte) {
                Ok(n) => n,
                Err(_) => return,
            };
            if read == 0 {
                let is_progress = process_cargo_stderr_frame(
                    &frame,
                    &stderr_socket,
                    &stderr_jid,
                    &lease_id,
                    release_on_finished,
                    &mut released,
                    &mut progress,
                );
                relay_cargo_stderr_frame(&frame, None, is_progress, relay_live_progress);
                return;
            }
            let b = byte[0];
            if b == b'\r' || b == b'\n' {
                let is_progress = process_cargo_stderr_frame(
                    &frame,
                    &stderr_socket,
                    &stderr_jid,
                    &lease_id,
                    release_on_finished,
                    &mut released,
                    &mut progress,
                );
                relay_cargo_stderr_frame(&frame, Some(b), is_progress, relay_live_progress);
                frame.clear();
            } else {
                frame.push(b);
            }
        }
    });
    let stdout_thread = json_capture.map(|capture| {
        let socket = socket.clone();
        let jid = jid.clone();
        thread::spawn(move || {
            let Some(stdout) = stdout.take() else {
                return;
            };
            let mut progress = CargoJsonProgress::new(socket, jid, capture);
            let mut relay = std::io::stdout();
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else {
                    return;
                };
                let is_cargo_json = progress.process_line(&line);
                if !(progress.capture.suppress_json && is_cargo_json) {
                    let _ = relay.write_all(line.as_bytes());
                    let _ = relay.write_all(b"\n");
                }
            }
        })
    });
    let code = match child.wait() {
        Ok(status) => status.code().unwrap_or(128),
        Err(e) => {
            eprintln!("rheo cargo-shim: failed to wait for cargo: {e}");
            127
        }
    };
    let _ = stderr_thread.join();
    if let Some(stdout_thread) = stdout_thread {
        let _ = stdout_thread.join();
    }
    code
}

#[derive(Clone)]
struct CargoJsonCapture {
    run_id: Option<String>,
    suppress_json: bool,
    auto_injected: bool,
}

impl CargoJsonCapture {
    fn for_invocation(argv: &[String], jid: &str, run_id: Option<&str>) -> Option<Self> {
        if jid.is_empty() || is_cargo_run(argv) {
            return None;
        }
        if let Some(format) = cargo_message_format(argv) {
            if format.split(',').any(|part| part.trim().starts_with("json")) {
                return Some(Self {
                    run_id: run_id.map(str::to_owned),
                    suppress_json: false,
                    auto_injected: false,
                });
            }
            return None;
        }
        (cargo_json_progress_supported(argv) && cargo_json_auto_enabled()).then(|| Self {
            run_id: run_id.map(str::to_owned),
            suppress_json: true,
            auto_injected: true,
        })
    }
}

struct CargoJsonProgress {
    socket: PathBuf,
    jid: String,
    capture: CargoJsonCapture,
    group_node_id: Option<String>,
    units: Vec<CargoUnitTrack>,
    total: usize,
    done: usize,
}

struct CargoUnitTrack {
    node_id: Option<String>,
    pkg_id: String,
    target_name: String,
    mode: String,
    label: String,
    done: bool,
}

impl CargoJsonProgress {
    fn new(socket: PathBuf, jid: String, capture: CargoJsonCapture) -> Self {
        Self {
            socket,
            jid,
            capture,
            group_node_id: None,
            units: Vec::new(),
            total: 0,
            done: 0,
        }
    }

    fn process_line(&mut self, line: &str) -> bool {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
            return false;
        };
        let Some(reason) = value.get("reason").and_then(|v| v.as_str()) else {
            return false;
        };
        match reason {
            "build-plan" => self.accept_build_plan(&value),
            "compiler-artifact" => self.accept_compiler_artifact(&value),
            "build-script-executed" => self.accept_build_script(&value),
            "build-finished" => self.accept_build_finished(&value),
            _ => {}
        }
        true
    }

    fn accept_build_plan(&mut self, value: &serde_json::Value) {
        let units = value
            .get("units")
            .and_then(|v| v.as_array())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        self.total = value
            .get("unit_count")
            .and_then(|v| v.as_u64())
            .map(|n| n as usize)
            .unwrap_or(units.len());
        self.units = units
            .iter()
            .enumerate()
            .map(|(idx, unit)| cargo_unit_track(unit, idx, self.capture.run_id.as_deref()))
            .collect();

        let message = format!("cargo plan {} unit(s)", self.total);
        let _ = send_update(&self.socket, &self.jid, Some(0), message.clone());

        let Some(run_id) = self.capture.run_id.as_deref() else {
            return;
        };
        let group_id = format!("{run_id}:cargo-units");
        self.group_node_id = Some(group_id.clone());
        let mut nodes = Vec::with_capacity(self.units.len() + 1);
        nodes.push(NodeSpec {
            node_id: Some(group_id.clone()),
            parent_id: Some(run_id.to_owned()),
            kind: WorkNodeKind::Group,
            label: format!("Cargo units ({})", self.total),
            ordinal: 0,
            metadata: HashMap::from([
                ("producer".to_owned(), "cargo-json".to_owned()),
                ("unit_count".to_owned(), self.total.to_string()),
            ]),
        });
        for (idx, unit) in self.units.iter().enumerate() {
            let mut metadata = HashMap::new();
            metadata.insert("producer".to_owned(), "cargo-json".to_owned());
            metadata.insert("pkg_id".to_owned(), unit.pkg_id.clone());
            metadata.insert("target".to_owned(), unit.target_name.clone());
            metadata.insert("mode".to_owned(), unit.mode.clone());
            nodes.push(NodeSpec {
                node_id: unit.node_id.clone(),
                parent_id: Some(group_id.clone()),
                kind: WorkNodeKind::Step,
                label: unit.label.clone(),
                ordinal: idx as i64,
                metadata,
            });
        }
        let _ = send_announce_nodes(&self.socket, run_id, nodes);
        let _ = send_update_node(
            &self.socket,
            &group_id,
            NodeUpdate {
                state: Some(WorkNodeState::Running),
                progress_pct: Some(0),
                message: Some(message),
            },
        );
    }

    fn accept_compiler_artifact(&mut self, value: &serde_json::Value) {
        let Some(pkg_id) = value.get("package_id").and_then(|v| v.as_str()) else {
            return;
        };
        let target_name = value
            .get("target")
            .and_then(|v| v.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let fresh = value.get("fresh").and_then(|v| v.as_bool()).unwrap_or(false);
        let message = if fresh { "fresh" } else { "built" };
        self.mark_unit_done(pkg_id, Some(target_name), false, message);
    }

    fn accept_build_script(&mut self, value: &serde_json::Value) {
        let Some(pkg_id) = value.get("package_id").and_then(|v| v.as_str()) else {
            return;
        };
        self.mark_unit_done(pkg_id, None, true, "build script");
    }

    fn accept_build_finished(&mut self, value: &serde_json::Value) {
        let success = value.get("success").and_then(|v| v.as_bool()).unwrap_or(false);
        if success {
            for idx in 0..self.units.len() {
                if !self.units[idx].done {
                    self.finish_unit(idx, "finished");
                }
            }
            let _ = send_update(&self.socket, &self.jid, Some(100), "cargo build finished".to_owned());
            if let Some(group_id) = self.group_node_id.as_deref() {
                let _ = send_update_node(
                    &self.socket,
                    group_id,
                    NodeUpdate {
                        state: Some(WorkNodeState::Done),
                        progress_pct: Some(100),
                        message: Some("cargo build finished".to_owned()),
                    },
                );
            }
        } else {
            let _ = send_update(&self.socket, &self.jid, None, "cargo build failed".to_owned());
            if let Some(group_id) = self.group_node_id.as_deref() {
                let _ = send_update_node(
                    &self.socket,
                    group_id,
                    NodeUpdate {
                        state: Some(WorkNodeState::Failed),
                        progress_pct: None,
                        message: Some("cargo build failed".to_owned()),
                    },
                );
            }
        }
    }

    fn mark_unit_done(
        &mut self,
        pkg_id: &str,
        target_name: Option<&str>,
        build_script: bool,
        message: &str,
    ) {
        let Some(idx) = self.units.iter().position(|unit| {
            if unit.done || unit.pkg_id != pkg_id {
                return false;
            }
            if build_script {
                unit.mode == "run-custom-build"
            } else {
                target_name.is_some_and(|target| unit.target_name == target)
            }
        }) else {
            return;
        };
        self.finish_unit(idx, message);
    }

    fn finish_unit(&mut self, idx: usize, message: &str) {
        if self.units[idx].done {
            return;
        }
        self.units[idx].done = true;
        self.done = self.done.saturating_add(1);
        let percent = cargo_percent(self.done, self.total);
        let label = self.units[idx].label.clone();
        let _ = send_update(
            &self.socket,
            &self.jid,
            Some(percent),
            format!("cargo units {}/{}  {label}", self.done, self.total),
        );
        if let Some(node_id) = self.units[idx].node_id.as_deref() {
            let _ = send_update_node(
                &self.socket,
                node_id,
                NodeUpdate {
                    state: Some(WorkNodeState::Done),
                    progress_pct: Some(100),
                    message: Some(message.to_owned()),
                },
            );
        }
    }
}

fn cargo_percent(done: usize, total: usize) -> u8 {
    if total == 0 {
        return 0;
    }
    if done >= total {
        99
    } else {
        ((done.saturating_mul(100)) / total).min(99) as u8
    }
}

fn cargo_unit_track(unit: &serde_json::Value, idx: usize, run_id: Option<&str>) -> CargoUnitTrack {
    let pkg_id = unit
        .get("pkg_id")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_owned();
    let target_name = unit
        .get("target")
        .and_then(|v| v.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("target")
        .to_owned();
    let mode = unit
        .get("mode")
        .and_then(|v| v.as_str())
        .unwrap_or("build")
        .to_owned();
    let package = short_pkg_id(&pkg_id);
    let label = format!("{mode} {package}::{target_name}");
    CargoUnitTrack {
        node_id: run_id.map(|id| format!("{id}:unit:{idx}")),
        pkg_id,
        target_name,
        mode,
        label,
        done: false,
    }
}

fn short_pkg_id(pkg_id: &str) -> String {
    let tail = pkg_id.rsplit('#').next().unwrap_or(pkg_id);
    tail.split('@').next().unwrap_or(tail).to_owned()
}

fn cargo_run_label(argv: &[String]) -> String {
    match cargo_subcommand(argv) {
        Some(cmd) => format!("cargo {cmd}"),
        None => "cargo".to_owned(),
    }
}

fn cargo_run_metadata(argv: &[String], cwd: &str) -> HashMap<String, String> {
    let mut metadata = HashMap::new();
    metadata.insert("producer".to_owned(), "cargo-shim".to_owned());
    metadata.insert("cwd".to_owned(), cwd.to_owned());
    if let Some(cmd) = cargo_subcommand(argv) {
        metadata.insert("command".to_owned(), cmd.to_owned());
    }
    metadata
}

fn cargo_json_progress_supported(argv: &[String]) -> bool {
    matches!(
        cargo_subcommand(argv),
        Some(
            "build" | "b"
                | "check" | "c"
                | "doc" | "d"
                | "test" | "t"
                | "bench"
                | "fix"
                | "clippy"
                | "rustc"
                | "rustdoc"
        )
    )
}

fn cargo_json_auto_enabled() -> bool {
    if let Ok(value) = env::var("RHEO_CARGO_JSON_PROGRESS") {
        return matches!(value.as_str(), "1" | "true" | "yes" | "on");
    }
    // Development/test-drive route: when the caller explicitly points the
    // shim at a patched Cargo binary, use the upgraded JSON stream. Stock
    // Cargo does not yet emit `build-plan`, so auto-injecting JSON there would
    // suppress Cargo's native i/n stderr meter without giving us a total.
    env::var("HQ_REAL_CARGO")
        .ok()
        .is_some_and(|path| path != "/usr/bin/cargo")
}

fn cargo_subcommand(argv: &[String]) -> Option<&str> {
    let mut skip_next = false;
    for arg in argv {
        if skip_next {
            skip_next = false;
            continue;
        }
        if arg == "--" {
            return None;
        }
        if arg.starts_with('+') {
            continue;
        }
        if matches!(arg.as_str(), "--color" | "--config" | "-C" | "-Z") {
            skip_next = true;
            continue;
        }
        if arg.starts_with("--color=")
            || arg.starts_with("--config=")
            || arg.starts_with("-Z")
        {
            continue;
        }
        if arg.starts_with('-') {
            continue;
        }
        return Some(arg.as_str());
    }
    None
}

fn cargo_message_format(argv: &[String]) -> Option<String> {
    let mut iter = argv.iter();
    while let Some(arg) = iter.next() {
        if arg == "--" {
            return None;
        }
        if arg == "--message-format" {
            return iter.next().cloned();
        }
        if let Some(value) = arg.strip_prefix("--message-format=") {
            return Some(value.to_owned());
        }
    }
    None
}

fn argv_with_json_message_format(argv: &[String]) -> Vec<String> {
    let mut out = argv.to_vec();
    let insert_at = out.iter().position(|arg| arg == "--").unwrap_or(out.len());
    out.insert(insert_at, "--message-format=json-render-diagnostics".to_owned());
    out
}

#[derive(Default)]
struct CargoProgress {
    last_percent: Option<u8>,
    last_message: String,
}

impl CargoProgress {
    fn should_send(&mut self, percent: u8, message: &str) -> bool {
        if self.last_percent == Some(percent) && self.last_message == message {
            return false;
        }
        self.last_percent = Some(percent);
        self.last_message.clear();
        self.last_message.push_str(message);
        true
    }
}

fn relay_cargo_stderr_frame(
    frame: &[u8],
    separator: Option<u8>,
    is_progress: bool,
    relay_live_progress: bool,
) {
    if frame.is_empty() && separator.is_none() {
        return;
    }
    if separator == Some(b'\r') && !relay_live_progress {
        return;
    }
    if is_progress && !relay_live_progress {
        return;
    }

    let mut stderr = std::io::stderr();
    let _ = stderr.write_all(frame);
    if let Some(separator) = separator {
        let _ = stderr.write_all(&[separator]);
    }
}

fn process_cargo_stderr_frame(
    frame: &[u8],
    socket: &std::path::Path,
    jid: &str,
    lease_id: &str,
    release_on_finished: bool,
    released: &mut bool,
    progress: &mut CargoProgress,
) -> bool {
    if frame.is_empty() {
        return false;
    }
    let Ok(line) = std::str::from_utf8(frame) else {
        return false;
    };
    let clean = clean_cargo_stderr_frame(line);
    if clean.is_empty() {
        return false;
    }

    let is_progress = if let Some((percent, message)) = parse_cargo_progress(&clean) {
        if progress.should_send(percent, &message) {
            let _ = send_update(socket, jid, Some(percent), message);
        }
        true
    } else {
        false
    };

    if is_cargo_phase_line(&clean) {
        let percent = if clean.contains("Finished") {
            Some(100)
        } else {
            None
        };
        let _ = send_update(socket, jid, percent, clean.to_owned());
    }
    if release_on_finished && !*released && clean.contains("Finished") {
        let _ = send_release(socket, lease_id);
        *released = true;
    }
    is_progress
}

fn clean_cargo_stderr_frame(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            if chars.peek() == Some(&'[') {
                let _ = chars.next();
                for c in chars.by_ref() {
                    if c.is_ascii_alphabetic() {
                        break;
                    }
                }
            }
            continue;
        }
        if ch != '\r' && ch != '\n' {
            out.push(ch);
        }
    }
    out.trim().to_owned()
}

fn parse_cargo_progress(line: &str) -> Option<(u8, String)> {
    // `--message-format=json` is useful for future crate/artifact topology,
    // but Cargo's native "i/n" build meter is not exposed there. The total
    // unit count only appears in the terminal progress frames on stderr.
    let phase = line.split_ascii_whitespace().next()?;
    if !matches!(phase, "Building" | "Checking" | "Compiling" | "Running") || !line.contains('[') {
        return None;
    }

    for token in line.split_ascii_whitespace() {
        let ratio = token.trim_end_matches(':');
        let Some((done, total)) = ratio.split_once('/') else {
            continue;
        };
        let Ok(done) = done.parse::<u64>() else {
            continue;
        };
        let Ok(total) = total.parse::<u64>() else {
            continue;
        };
        if total == 0 {
            return None;
        }
        // Cargo can print n/n before the final Finished line. Keep 100 as the
        // semantic completion marker emitted by Finish, not by the live meter.
        let percent = if done >= total {
            99
        } else {
            ((done.saturating_mul(100)) / total).min(99) as u8
        };
        return Some((percent, line.to_owned()));
    }
    None
}

fn is_cargo_run(argv: &[String]) -> bool {
    matches!(
        argv.iter().find(|a| !a.starts_with('-')).map(|s| s.as_str()),
        Some("run" | "r")
    )
}

fn is_cargo_phase_line(line: &str) -> bool {
    let trimmed = line.trim_start();
    trimmed.starts_with("Compiling ")
        || trimmed.starts_with("Checking ")
        || trimmed.starts_with("Finished ")
}

fn exec_no_env(argv: &[String]) -> i32 {
    exec_with_env_patch(argv, &Default::default(), "", "", None, &resolve_socket())
}

fn exec_real_cargo() -> ! {
    let real_cargo = env::var("HQ_REAL_CARGO").unwrap_or_else(|_| "/usr/bin/cargo".to_owned());
    let argv: Vec<String> = env::args().skip(1).collect();
    let err = Command::new(real_cargo).args(&argv).exec();
    eprintln!("rheo cargo-shim: exec failed: {err}");
    std::process::exit(127);
}

fn fallback_to_cargo_gate(argv: Vec<String>) -> ! {
    let path = env::var("RHEO_FALLBACK_CARGO_GATE")
        .unwrap_or_else(|_| FALLBACK_PATH.to_owned());
    let err = Command::new(path).args(&argv).exec();
    // exec only returns on error.
    eprintln!("rheo cargo-shim: fallback exec failed: {err}");
    std::process::exit(127);
}

fn resolve_socket() -> PathBuf {
    if let Ok(s) = env::var("RHEOD_SOCK") {
        return PathBuf::from(s);
    }
    if let Ok(runtime) = env::var("XDG_RUNTIME_DIR") {
        return PathBuf::from(runtime).join("rheod.sock");
    }
    PathBuf::from("/tmp/rheod.sock")
}
