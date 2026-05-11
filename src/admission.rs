//! The admission engine. Owns lane state, quota, jobs, leases, the event bus,
//! and the store handle. All mutable router state passes through here under a
//! single `Mutex` — the daemon is decisively single-threaded for admission
//! decisions to keep ordering simple. Concurrency is in the I/O layer
//! (per-connection tokio tasks), not in policy.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use rheo_protocol::{
    Band, Claim, Event, EventKind, Grant, InspectKind, Job, JobSpec, JobState, Lane, LaneStatus,
    NodeSpec, NodeUpdate, Quota, QuotaBucketStatus, Response, Route, RouteStatus, RunSpec,
    Snapshot, TopologyEvent, TopologyEventKind, WorkNode, WorkNodeKind, WorkNodeState,
};
use tokio::sync::Mutex;
use tokio::sync::oneshot;

use crate::config::RouterConfig;
use crate::events::EventBus;
use crate::jobs::JobTable;
use crate::lane::{Holder, LaneState};
use crate::quota::QuotaTracker;
use crate::route::dispatch;
use crate::store::Store;
use crate::ts::ts_ms;

/// Read-only context handed to a route's `env_patch` so it can branch on live
/// admission counters without us having to thread them through every method.
///
/// Cut 2 adds:
/// - `estimate_ms`: EMA hit (or `None` for cold keys). Cargo route uses this to
///   pick a size tier (small/medium/large) for `CARGO_BUILD_JOBS`.
/// - `band`: the admission band the job was admitted under. Cargo route caps
///   bulk-band grants at `total - reserved_for_focus` so a fat bulk grant can't
///   blow past the focus reserve via env-patch parallelism.
/// - `cpu_total` / `cpu_reserved_for_focus`: the live `rust.cpu` shape so the
///   route's env_patch can reason about it without a second config lookup.
pub struct AdmissionContext {
    pub active_cargo_grants: u32,
    pub estimate_ms: Option<f64>,
    pub band: Band,
    pub cpu_total: f64,
    pub cpu_reserved_for_focus: f64,
    /// Quota slice this grant actually got. Routes that want to derive
    /// `CARGO_BUILD_JOBS` from "what we were given" rather than "what we
    /// requested" read this.
    pub quota_slice: HashMap<String, f64>,
}

#[derive(Clone)]
pub struct Admission {
    inner: Arc<Mutex<AdmissionInner>>,
    pub bus: EventBus,
    pub store: Store,
}

struct AdmissionInner {
    cfg: RouterConfig,
    jobs: JobTable,
    lanes: HashMap<Lane, LaneState>,
    quota: QuotaTracker,
    /// lease_id -> (jid, claims, quotas)
    leases: HashMap<String, LeaseRecord>,
    /// jid -> waiter that fires once the job has a Grant.
    waiters: HashMap<String, oneshot::Sender<Grant>>,
    /// jid -> grant produced before the client called `await` yet. The
    /// `await_grant` method drains this map first; only if empty does it
    /// install a waiter. Without this buffer, an admission that completes
    /// inside `submit()` (the common case for the first job in a fresh lane)
    /// would silently drop its grant on the floor.
    ready: HashMap<String, Grant>,
    /// jid -> (claims, quotas, band) cached at submit-time so re-evaluation
    /// after a release doesn't re-classify.
    pending: HashMap<String, PendingAdmit>,
    /// jids parked only because quota was full while all claimed lanes were
    /// otherwise free. Lane queues alone cannot wake these jobs because quota
    /// may be released by an unrelated lane.
    quota_waiting: VecDeque<String>,
    /// Producer-announced work topology. This is the renderer contract: Bob and
    /// other clients consume this tree instead of inferring groups from labels.
    work_nodes: HashMap<String, WorkNode>,
}

struct LeaseRecord {
    jid: String,
    claims: Vec<Claim>,
    quotas: Vec<Quota>,
    /// Band the lease was admitted under. Required at release time so the
    /// quota tracker decrements the correct (focus|bulk) counter — without
    /// this, focus reserves drift permanently after every release.
    band: Band,
    holder_pid: i64,
    holder_start_ticks: u64,
}

struct PendingAdmit {
    spec: JobSpec,
    claims: Vec<Claim>,
    quotas: Vec<Quota>,
    band: Band,
}

impl Admission {
    pub fn new(cfg: RouterConfig, store: Store) -> Self {
        // Configure default buckets from cfg before any traffic lands. This
        // is the single chokepoint where `routes.toml` shape becomes live
        // policy — a config reload Cut would re-call `quota.configure` here.
        let mut quota = QuotaTracker::new();
        if let Some(q) = cfg.cargo.quotas.get("rust_cpu") {
            quota.configure("rust.cpu", q.total, q.reserved_for_focus);
        } else if let (Some(total), Some(reserve)) =
            (cfg.cargo.cpu_total, cfg.cargo.cpu_reserved_for_focus)
        {
            quota.configure("rust.cpu", total, reserve);
        }
        Self {
            inner: Arc::new(Mutex::new(AdmissionInner {
                cfg,
                jobs: JobTable::default(),
                lanes: HashMap::new(),
                quota,
                leases: HashMap::new(),
                waiters: HashMap::new(),
                ready: HashMap::new(),
                pending: HashMap::new(),
                quota_waiting: VecDeque::new(),
                work_nodes: HashMap::new(),
            })),
            bus: EventBus::new(),
            store,
        }
    }

    /// Snapshot of the current quota tracker for inspection. Cloned so callers
    /// can format without holding the admission lock.
    pub async fn quota_snapshot(&self) -> HashMap<String, crate::quota::Bucket> {
        let g = self.inner.lock().await;
        g.quota.snapshot()
    }

    pub async fn announce_run(&self, spec: RunSpec) -> anyhow::Result<String> {
        let run_id = spec.run_id.unwrap_or_else(mint_run);
        let node = WorkNode {
            node_id: run_id.clone(),
            run_id: run_id.clone(),
            parent_id: None,
            kind: WorkNodeKind::Run,
            label: spec.label,
            state: WorkNodeState::Planned,
            progress_pct: None,
            message: None,
            ordinal: 0,
            created_ms: ts_ms(),
            started_ms: None,
            finished_ms: None,
            metadata: spec.metadata,
            attached_jids: Vec::new(),
        };
        {
            let mut g = self.inner.lock().await;
            g.work_nodes.insert(run_id.clone(), node.clone());
        }
        self.store.upsert_work_node(&node).await?;
        self.emit_topology(TopologyEvent {
            node_id: node.node_id.clone(),
            run_id: node.run_id.clone(),
            kind: TopologyEventKind::Announced,
            ts_ms: ts_ms(),
            node: Some(node),
            jid: None,
            message: None,
        });
        Ok(run_id)
    }

    pub async fn announce_nodes(&self, run_id: &str, specs: Vec<NodeSpec>) -> anyhow::Result<Vec<String>> {
        let mut nodes = Vec::with_capacity(specs.len());
        for spec in specs {
            let node_id = spec.node_id.unwrap_or_else(mint_node);
            nodes.push(WorkNode {
                node_id,
                run_id: run_id.to_owned(),
                parent_id: spec.parent_id,
                kind: spec.kind,
                label: spec.label,
                state: WorkNodeState::Planned,
                progress_pct: None,
                message: None,
                ordinal: spec.ordinal,
                created_ms: ts_ms(),
                started_ms: None,
                finished_ms: None,
                metadata: spec.metadata,
                attached_jids: Vec::new(),
            });
        }
        let ids = nodes.iter().map(|n| n.node_id.clone()).collect::<Vec<_>>();
        {
            let mut g = self.inner.lock().await;
            for node in &nodes {
                g.work_nodes.insert(node.node_id.clone(), node.clone());
            }
        }
        for node in nodes {
            self.store.upsert_work_node(&node).await?;
            self.emit_topology(TopologyEvent {
                node_id: node.node_id.clone(),
                run_id: node.run_id.clone(),
                kind: TopologyEventKind::Announced,
                ts_ms: ts_ms(),
                node: Some(node),
                jid: None,
                message: None,
            });
        }
        Ok(ids)
    }

    pub async fn update_node(&self, node_id: &str, update: NodeUpdate) -> anyhow::Result<()> {
        let (node, parents) = {
            let mut g = self.inner.lock().await;
            let (node, parent_id) = {
                let node = g
                    .work_nodes
                    .get_mut(node_id)
                    .ok_or_else(|| anyhow::anyhow!("unknown node_id: {node_id}"))?;
                if let Some(state) = update.state {
                    node.state = state;
                    if matches!(state, WorkNodeState::Running) && node.started_ms.is_none() {
                        node.started_ms = Some(ts_ms());
                    }
                    if state.is_terminal() && node.finished_ms.is_none() {
                        node.finished_ms = Some(ts_ms());
                    }
                }
                if let Some(progress) = update.progress_pct {
                    node.progress_pct = Some(progress.min(100));
                }
                if let Some(message) = update.message {
                    node.message = Some(message);
                }
                (node.clone(), node.parent_id.clone())
            };
            let parents = aggregate_parent_nodes(&mut g, parent_id);
            (node, parents)
        };
        self.store.upsert_work_node(&node).await?;
        self.emit_topology(TopologyEvent {
            node_id: node.node_id.clone(),
            run_id: node.run_id.clone(),
            kind: TopologyEventKind::Updated,
            ts_ms: ts_ms(),
            node: Some(node),
            jid: None,
            message: None,
        });
        for parent in parents {
            self.store.upsert_work_node(&parent).await?;
            self.emit_topology(TopologyEvent {
                node_id: parent.node_id.clone(),
                run_id: parent.run_id.clone(),
                kind: TopologyEventKind::Updated,
                ts_ms: ts_ms(),
                node: Some(parent),
                jid: None,
                message: Some("aggregate".to_owned()),
            });
        }
        Ok(())
    }

    pub async fn attach_job(&self, node_id: &str, jid: &str) -> anyhow::Result<()> {
        let node = {
            let mut g = self.inner.lock().await;
            let run_id = {
                let node = g
                    .work_nodes
                    .get_mut(node_id)
                    .ok_or_else(|| anyhow::anyhow!("unknown node_id: {node_id}"))?;
                if !node.attached_jids.iter().any(|j| j == jid) {
                    node.attached_jids.push(jid.to_owned());
                }
                node.run_id.clone()
            };
            if let Some(job) = g.jobs.get_mut(jid) {
                job.run_id = Some(run_id);
                job.node_id = Some(node_id.to_owned());
            }
            g.work_nodes.get(node_id).cloned().expect("node checked above")
        };
        self.store.attach_work_job(node_id, jid).await?;
        self.store.upsert_work_node(&node).await?;
        self.emit_topology(TopologyEvent {
            node_id: node.node_id.clone(),
            run_id: node.run_id.clone(),
            kind: TopologyEventKind::Attached,
            ts_ms: ts_ms(),
            node: Some(node),
            jid: Some(jid.to_owned()),
            message: None,
        });
        Ok(())
    }

    pub async fn graph_snapshot(&self, run_id: Option<&str>) -> Vec<WorkNode> {
        let mut nodes = {
            let g = self.inner.lock().await;
            g.work_nodes
                .values()
                .filter(|n| run_id.is_none_or(|id| n.run_id == id))
                .cloned()
                .collect::<Vec<_>>()
        };
        sort_work_nodes(&mut nodes);
        nodes
    }

    pub async fn recover_topology(&self) -> anyhow::Result<u64> {
        let nodes = self.store.list_work_nodes().await?;
        let count = nodes.len() as u64;
        let mut g = self.inner.lock().await;
        for node in nodes {
            g.work_nodes.insert(node.node_id.clone(), node);
        }
        Ok(count)
    }

    /// Recover leases written by a prior daemon process. Live holder processes
    /// are reconstructed into lane/quota pressure so a rheod restart does not
    /// briefly admit work as if the machine were idle. PID reuse is guarded by
    /// matching `/proc/<pid>/stat` start ticks captured by the shim at Submit.
    pub async fn recover_stale_leases(&self) -> anyhow::Result<u64> {
        let leases = self.store.list_leases().await?;
        let mut dropped = 0u64;
        let mut recovered = 0u64;
        for lease in leases {
            if !holder_process_matches(lease.holder_pid, lease.holder_start_ticks) {
                self.store.delete_lease(&lease.lease_id).await.ok();
                dropped += 1;
                continue;
            }
            let Some(mut job) = self.store.find_job(&lease.jid).await? else {
                self.store.delete_lease(&lease.lease_id).await.ok();
                dropped += 1;
                continue;
            };
            if job.state.is_terminal() {
                self.store.delete_lease(&lease.lease_id).await.ok();
                dropped += 1;
                continue;
            }
            let spec = JobSpec {
                route: job.route,
                band: job.band,
                parent_jid: None,
                cwd: job.cwd.clone().unwrap_or_default(),
                argv: job.argv.clone(),
                metadata: Default::default(),
                estimate_hint: None,
                holder_pid: Some(lease.holder_pid),
                holder_start_ticks: Some(lease.holder_start_ticks),
                run_id: job.run_id.clone(),
                node_id: job.node_id.clone(),
            };
            let classification = match dispatch(job.route).classify(&spec)? {
                Some(c) => c,
                None => {
                    self.store.delete_lease(&lease.lease_id).await.ok();
                    dropped += 1;
                    continue;
                }
            };

            let mut g = self.inner.lock().await;
            if g.leases.contains_key(&lease.lease_id) {
                continue;
            }
            for q in &classification.quotas {
                g.quota.reserve_exact(&q.name, q.units, classification.band);
            }
            for c in &classification.claims {
                let state = g.lanes.entry(c.lane.clone()).or_default();
                state.holders.push(Holder {
                    jid: lease.jid.clone(),
                    lease_id: lease.lease_id.clone(),
                    mode: c.mode,
                });
            }
            job.state = JobState::Granted;
            if job.lane.is_none() {
                job.lane = classification.claims.first().map(|c| c.lane.clone());
            }
            g.jobs.insert_recovered(job);
            g.leases.insert(
                lease.lease_id.clone(),
                LeaseRecord {
                    jid: lease.jid,
                    claims: classification.claims,
                    quotas: classification.quotas,
                    band: classification.band,
                    holder_pid: lease.holder_pid,
                    holder_start_ticks: lease.holder_start_ticks,
                },
            );
            recovered += 1;
        }
        if recovered > 0 {
            tracing::info!(recovered, "rheo: restored live leases");
        }
        Ok(dropped)
    }

    /// Reap in-memory leases whose shim holder exited after this daemon started.
    /// This covers recovered leases (the old shim cannot send Finish to the new
    /// socket) and the Submit→Await orphan path.
    pub async fn reap_dead_holders(&self) -> anyhow::Result<u64> {
        let stale = {
            let g = self.inner.lock().await;
            g.leases
                .iter()
                .filter(|(_, rec)| !holder_process_matches(rec.holder_pid, rec.holder_start_ticks))
                .map(|(lease_id, _)| lease_id.clone())
                .collect::<Vec<_>>()
        };
        let mut reaped = 0u64;
        for lease_id in stale {
            self.stale_release(&lease_id).await?;
            reaped += 1;
        }
        Ok(reaped)
    }

    /// Submit. Returns the jid; the client should follow up with `await` to
    /// block on the grant. If the job is a metadata-class bypass (route
    /// returns `None` from classify), we mint an immediate empty Grant and
    /// the next `await` resolves instantly.
    pub async fn submit(&self, spec: JobSpec) -> anyhow::Result<String> {
        let jid = mint_jid(spec.route);
        let route_impl = dispatch(spec.route);
        let classification = route_impl.classify(&spec)?;

        let mut g = self.inner.lock().await;
        let job = g.jobs.insert_submitted(jid.clone(), &spec);
        let attached_node = spec.node_id.as_ref().and_then(|node_id| {
            let node = g.work_nodes.get_mut(node_id)?;
            if !node.attached_jids.iter().any(|j| j == &jid) {
                node.attached_jids.push(jid.clone());
            }
            if matches!(node.state, WorkNodeState::Planned) {
                node.state = WorkNodeState::Queued;
            }
            Some(node.clone())
        });
        self.persist_job(&job).await;
        if let Some(node) = attached_node {
            let store = self.store.clone();
            let node_for_store = node.clone();
            let jid_for_store = jid.clone();
            tokio::spawn(async move {
                let _ = store.attach_work_job(&node_for_store.node_id, &jid_for_store).await;
                let _ = store.upsert_work_node(&node_for_store).await;
            });
            self.emit_topology(TopologyEvent {
                node_id: node.node_id.clone(),
                run_id: node.run_id.clone(),
                kind: TopologyEventKind::Attached,
                ts_ms: ts_ms(),
                node: Some(node),
                jid: Some(jid.clone()),
                message: None,
            });
        }
        self.emit(Event {
            jid: jid.clone(),
            kind: EventKind::Submitted,
            ts_ms: ts_ms(),
            state: JobState::Submitted,
            message: None,
        });

        match classification {
            None => {
                // Bypass: instant empty grant. lease_id is still issued so the
                // client can call `Finish` to update timing — useful for
                // post-hoc UX. Cut 1 also accepts a no-op Finish.
                let lease_id = mint_lease();
                g.leases.insert(
                    lease_id.clone(),
                    LeaseRecord {
                        jid: jid.clone(),
                        claims: vec![],
                        quotas: vec![],
                        band: spec.band,
                        holder_pid: spec.holder_pid.unwrap_or(0),
                        holder_start_ticks: spec.holder_start_ticks.unwrap_or(0),
                    },
                );
                if let Some(j) = g.jobs.get_mut(&jid) {
                    j.state = JobState::Granted;
                    j.granted_ms = Some(ts_ms());
                }
                let job_now = g.jobs.get(&jid).cloned();
                drop(g);
                if let Some(j) = job_now {
                    self.persist_job(&j).await;
                }
                self.emit(Event {
                    jid: jid.clone(),
                    kind: EventKind::Granted,
                    ts_ms: ts_ms(),
                    state: JobState::Granted,
                    message: Some("bypass".to_owned()),
                });
                let grant = Grant {
                    lease_id,
                    claims: vec![],
                    quota_slice: HashMap::new(),
                    env_patch: HashMap::new(),
                };
                // Stash the grant for the eventual `await_grant` to pick up.
                let mut g2 = self.inner.lock().await;
                g2.ready.insert(jid.clone(), grant);
                return Ok(jid);
            }
            Some(c) => {
                g.pending.insert(
                    jid.clone(),
                    PendingAdmit {
                        spec: spec.clone(),
                        claims: c.claims.clone(),
                        quotas: c.quotas.clone(),
                        band: c.band,
                    },
                );
                if let Some(j) = g.jobs.get_mut(&jid) {
                    j.state = JobState::Queued;
                    j.lane = c.claims.first().map(|cl| cl.lane.clone());
                }
                // Try immediate admission; otherwise enqueue.
                self.try_admit_locked(&mut g, &jid).await;
            }
        }

        Ok(jid)
    }

    /// Block-await a grant. Returns once the daemon has admitted `jid`. If
    /// the grant has already landed (admission completed inside `submit()`),
    /// drains it from the `ready` buffer immediately. Otherwise installs a
    /// oneshot waiter and parks until the next admission pass fires it.
    pub async fn await_grant(&self, jid: &str) -> anyhow::Result<Grant> {
        let rx = {
            let mut g = self.inner.lock().await;
            if let Some(grant) = g.ready.remove(jid) {
                return Ok(grant);
            }
            // Already-granted job whose grant was already drained? Rebuild
            // from the lease record (covers reconnect-after-grant for clients
            // that lost the socket between submit and await).
            if let Some(job) = g.jobs.get(jid) {
                if matches!(job.state, JobState::Granted | JobState::Running) {
                    if let Some((lease_id, claims)) = g
                        .leases
                        .iter()
                        .find(|(_, r)| r.jid == jid)
                        .map(|(k, v)| (k.clone(), v.claims.clone()))
                    {
                        return Ok(Grant {
                            lease_id,
                            claims,
                            quota_slice: HashMap::new(),
                            env_patch: HashMap::new(),
                        });
                    }
                }
            }
            let (tx, rx) = oneshot::channel();
            g.waiters.insert(jid.to_owned(), tx);
            rx
        };
        Ok(rx.await?)
    }

    pub async fn update_job(
        &self,
        jid: &str,
        progress_pct: Option<u8>,
        message: Option<String>,
    ) -> anyhow::Result<()> {
        let (job, node_id) = {
            let mut g = self.inner.lock().await;
            let job = g
                .jobs
                .get_mut(jid)
                .ok_or_else(|| anyhow::anyhow!("unknown jid: {jid}"))?;
            if let Some(progress) = progress_pct {
                job.progress_pct = Some(progress.min(100));
            }
            (job.clone(), job.node_id.clone())
        };
        self.persist_job(&job).await;
        self.emit(Event {
            jid: jid.to_owned(),
            kind: EventKind::Progress,
            ts_ms: ts_ms(),
            state: job.state,
            message: message.clone(),
        });
        if let Some(node_id) = node_id {
            self.update_node(
                &node_id,
                NodeUpdate {
                    state: Some(WorkNodeState::Running),
                    progress_pct,
                    message,
                },
            )
            .await
            .ok();
        }
        Ok(())
    }

    /// Finalize a lease. Releases claims, quota, updates EMA in the store.
    pub async fn finish(&self, lease_id: &str, duration_ms: u64, exit_code: i32) -> anyhow::Result<()> {
        let (released_jid, lane_keys, ema_key, ema_route) = {
            let mut g = self.inner.lock().await;
            let rec = match g.leases.remove(lease_id) {
                Some(r) => r,
                None => anyhow::bail!("unknown lease_id: {lease_id}"),
            };
            // Release quotas under the lease's recorded band so focus/bulk
            // counters decrement to the right place.
            for q in &rec.quotas {
                g.quota.release(&q.name, q.units, rec.band);
            }
            // Release lane holders. Collect lane keys for re-admission pass.
            let mut lanes_touched = Vec::new();
            for c in &rec.claims {
                if let Some(state) = g.lanes.get_mut(&c.lane) {
                    state.holders.retain(|h| h.lease_id != lease_id);
                    lanes_touched.push(c.lane.clone());
                }
            }
            // Update job record + collect estimate key for ema persist below.
            let mut ema_key: Option<String> = None;
            let mut ema_route: Option<String> = None;
            if let Some(job) = g.jobs.get_mut(&rec.jid) {
                job.state = if exit_code == 0 { JobState::Done } else { JobState::Failed };
                job.finished_ms = Some(ts_ms());
                job.exit_code = Some(exit_code);
                // Derive the EMA key from the route. Cargo route exposes a
                // canonical "(target_root, op_class, profile)" key; other
                // routes will get their own helper. Only update the EMA on
                // success — failed builds are dominated by error-render
                // outliers and would skew the duration trace.
                if exit_code == 0 {
                    let route_impl = dispatch(job.route);
                    if let Some(key) = route_impl.estimate_key(&JobSpec {
                        route: job.route,
                        band: job.band,
                        parent_jid: None,
                        cwd: job.cwd.clone().unwrap_or_default(),
                        argv: job.argv.clone(),
                        metadata: Default::default(),
                        estimate_hint: None,
                        holder_pid: None,
                        holder_start_ticks: None,
                        run_id: job.run_id.clone(),
                        node_id: job.node_id.clone(),
                    }) {
                        ema_key = Some(key);
                        ema_route = Some(job.route.as_str().to_owned());
                    }
                }
            }
            // Drop the in-memory pending entry if the job was a no-grant
            // bypass that already finished (rare race: a metadata bypass
            // submitted twice in a row through a flaky client).
            g.pending.remove(&rec.jid);
            (rec.jid, lanes_touched, ema_key, ema_route)
        };

        // Mark the persisted lease row as released (best-effort).
        let store = self.store.clone();
        let lid = lease_id.to_owned();
        tokio::spawn(async move { let _ = store.delete_lease(&lid).await; });

        // Persist event + EMA outside the lock.
        self.emit(Event {
            jid: released_jid.clone(),
            kind: EventKind::Finished,
            ts_ms: ts_ms(),
            state: if exit_code == 0 { JobState::Done } else { JobState::Failed },
            message: Some(format!("exit={exit_code} dur_ms={duration_ms}")),
        });
        let snapshot_job = {
            let g = self.inner.lock().await;
            g.jobs.get(&released_jid).cloned()
        };
        if let Some(j) = snapshot_job {
            let node_id = j.node_id.clone();
            let node_state = if exit_code == 0 {
                WorkNodeState::Done
            } else {
                WorkNodeState::Failed
            };
            self.persist_job(&j).await;
            if let Some(node_id) = node_id {
                self.update_node(
                    &node_id,
                    NodeUpdate {
                        state: Some(node_state),
                        progress_pct: Some(100),
                        message: Some(format!("exit={exit_code}")),
                    },
                )
                .await
                .ok();
            }
        }
        // EMA update for size-aware grants. Alpha = 0.2 (cfg-overrideable);
        // matches the design doc's smoothing recipe. Async-fire so admission
        // isn't blocked by the sqlite write.
        if let (Some(key), Some(route_str)) = (ema_key, ema_route) {
            let alpha = {
                let g = self.inner.lock().await;
                g.cfg.cargo.estimate.alpha
            };
            let store = self.store.clone();
            let dur = duration_ms as f64;
            tokio::spawn(async move {
                let _ = store.update_ema(&route_str, &key, dur, alpha).await;
            });
        }

        // Re-admission sweep on both dimensions that just gained capacity:
        // touched lanes and the global quota pool. Quota-only waiters are not
        // associated with the releasing lane, so they need their own sweep.
        self.sweep_lanes(lane_keys).await;
        self.sweep_quota_waiters().await;
        Ok(())
    }

    /// Release lane + quota mid-run without finalizing the job. Used by
    /// `cargo run`: once cargo emits "Finished" the compile phase is over,
    /// but the launched binary keeps running and we don't want it to hold the
    /// build-dir lane for its entire lifetime. The job stays `Running` in the
    /// table; the eventual Finish (which only updates state + EMA) is a no-op
    /// for lanes/quota since `release()` already cleared them.
    pub async fn release(&self, lease_id: &str) -> anyhow::Result<()> {
        let (released_jid, lane_keys) = {
            let mut g = self.inner.lock().await;
            // Remove the pressure but keep an empty in-memory lease so the
            // eventual Finish can still finalize the job state and EMA.
            let rec = match g.leases.remove(lease_id) {
                Some(r) => r,
                None => anyhow::bail!("unknown lease_id: {lease_id}"),
            };
            for q in &rec.quotas {
                g.quota.release(&q.name, q.units, rec.band);
            }
            let mut lanes_touched = Vec::new();
            for c in &rec.claims {
                if let Some(state) = g.lanes.get_mut(&c.lane) {
                    state.holders.retain(|h| h.lease_id != lease_id);
                    lanes_touched.push(c.lane.clone());
                }
            }
            // Keep the job record as Running — the binary is still alive even
            // though the compile-phase lane is freed.
            if let Some(job) = g.jobs.get_mut(&rec.jid) {
                job.state = JobState::Running;
            }
            g.leases.insert(
                lease_id.to_owned(),
                LeaseRecord {
                    jid: rec.jid.clone(),
                    claims: Vec::new(),
                    quotas: Vec::new(),
                    band: rec.band,
                    holder_pid: rec.holder_pid,
                    holder_start_ticks: rec.holder_start_ticks,
                },
            );
            // Bus emit happens outside the lock.
            (rec.jid, lanes_touched)
        };

        let store = self.store.clone();
        let lid = lease_id.to_owned();
        tokio::spawn(async move { let _ = store.delete_lease(&lid).await; });

        self.emit(Event {
            jid: released_jid,
            kind: EventKind::Released,
            ts_ms: ts_ms(),
            state: JobState::Running,
            message: Some(format!("lease={lease_id}")),
        });

        self.sweep_lanes(lane_keys).await;
        self.sweep_quota_waiters().await;
        Ok(())
    }

    pub async fn inspect(&self, kind: InspectKind, key: Option<String>) -> Response {
        let g = self.inner.lock().await;
        match kind {
            InspectKind::Snapshot => {
                let lanes: Vec<LaneStatus> = g
                    .lanes
                    .iter()
                    .map(|(lane, st)| LaneStatus {
                        lane: lane.clone(),
                        holder_jid: st.holders.first().map(|h| h.jid.clone()),
                        waiting: st.waiting.iter().cloned().collect(),
                    })
                    .collect();
                Response::Snapshot {
                    snapshot: Snapshot::Full {
                        jobs: g.jobs.snapshot(),
                        lanes,
                    },
                }
            }
            InspectKind::Job => {
                let key = match key {
                    Some(k) => k,
                    None => return Response::Error { message: "missing key".to_owned() },
                };
                match g.jobs.get(&key) {
                    Some(j) => Response::Snapshot { snapshot: Snapshot::Job { job: j.clone() } },
                    None => Response::Error { message: format!("unknown jid: {key}") },
                }
            }
            InspectKind::Lane => {
                let key = match key {
                    Some(k) => k,
                    None => return Response::Error { message: "missing key".to_owned() },
                };
                let lane = Lane::new(&key);
                match g.lanes.get(&lane) {
                    Some(st) => Response::Snapshot {
                        snapshot: Snapshot::Lane {
                            lane: LaneStatus {
                                lane: lane.clone(),
                                holder_jid: st.holders.first().map(|h| h.jid.clone()),
                                waiting: st.waiting.iter().cloned().collect(),
                            },
                        },
                    },
                    None => Response::Error { message: format!("unknown lane: {key}") },
                }
            }
            InspectKind::Route => {
                // For Cut 2 we ship one route (cargo). When git/llm join in
                // later cuts, this will iterate over a registry. The shape is
                // stable: per-route quotas + active lanes + active job count.
                let snapshot = g.quota.snapshot();
                let mut quotas = HashMap::new();
                for (name, b) in snapshot {
                    quotas.insert(
                        name,
                        QuotaBucketStatus {
                            capacity: b.capacity,
                            reserved_for_focus: b.reserved_for_focus,
                            in_use_focus: b.in_use_focus,
                            in_use_bulk: b.in_use_bulk,
                        },
                    );
                }
                let lanes: Vec<LaneStatus> = g
                    .lanes
                    .iter()
                    .filter(|(lane, _)| lane.as_str().starts_with("cargo:"))
                    .map(|(lane, st)| LaneStatus {
                        lane: lane.clone(),
                        holder_jid: st.holders.first().map(|h| h.jid.clone()),
                        waiting: st.waiting.iter().cloned().collect(),
                    })
                    .collect();
                let active_jobs = g
                    .leases
                    .values()
                    .filter(|r| r.claims.iter().any(|c| c.lane.as_str().starts_with("cargo:")))
                    .count() as u32;
                let route = RouteStatus {
                    name: "cargo".to_owned(),
                    quotas,
                    lanes,
                    active_jobs,
                };
                Response::Snapshot { snapshot: Snapshot::Routes { routes: vec![route] } }
            }
            InspectKind::Graph => {
                let mut nodes = g
                    .work_nodes
                    .values()
                    .filter(|n| key.as_deref().is_none_or(|id| n.run_id == id))
                    .cloned()
                    .collect::<Vec<_>>();
                sort_work_nodes(&mut nodes);
                Response::Snapshot {
                    snapshot: Snapshot::Graph { nodes },
                }
            }
        }
    }

    // ---- internals ----

    /// Try to admit `jid` from `pending`. If lanes are free and quota is
    /// available, mints a Grant and resolves the waiter. Otherwise enqueues
    /// the jid on every claimed lane and leaves the waiter pending.
    ///
    /// Implementation note: we snapshot the pending entry up front (clone the
    /// small Vec<Claim>/Vec<Quota>) so the rest of the function can mutate
    /// `g.lanes` / `g.quota` / `g.jobs` freely without fighting the borrow
    /// checker over a shared `pending` reference.
    async fn try_admit_locked(&self, g: &mut tokio::sync::MutexGuard<'_, AdmissionInner>, jid: &str) {
        let (claims_snap, quotas_snap, band_snap) = match g.pending.get(jid) {
            Some(p) => (p.claims.clone(), p.quotas.clone(), p.band),
            None => return,
        };
        // Lane availability check.
        let mut all_admittable = true;
        for c in &claims_snap {
            let st = g.lanes.entry(c.lane.clone()).or_default();
            if !st.can_admit(c.mode) {
                all_admittable = false;
                break;
            }
        }
        if !all_admittable {
            g.quota_waiting.retain(|j| j != jid);
            for cl in &claims_snap {
                let s = g.lanes.entry(cl.lane.clone()).or_default();
                if matches!(band_snap, Band::Focus) {
                    s.prepend_focus(jid.to_owned());
                } else {
                    s.enqueue_back(jid.to_owned());
                }
            }
            if let Some(j) = g.jobs.get_mut(jid) {
                j.state = JobState::Waiting;
            }
            return;
        }
        // Quota availability check, band-aware (THE Cut-2 fix). Bulk jobs
        // can't dip into the focus reserve; focus jobs can. On partial reserve
        // we roll back atomically so the bucket counter never observes a
        // half-applied admission.
        let mut reserved: Vec<(String, f64)> = Vec::new();
        let mut quota_ok = true;
        for q in &quotas_snap {
            let got = g.quota.try_reserve(&q.name, q.units, band_snap);
            if got < q.units {
                quota_ok = false;
                if got > 0.0 {
                    reserved.push((q.name.clone(), got));
                }
                break;
            }
            reserved.push((q.name.clone(), got));
        }
        if !quota_ok {
            for (n, u) in reserved {
                g.quota.release(&n, u, band_snap);
            }
            if !g.quota_waiting.iter().any(|j| j == jid) {
                if matches!(band_snap, Band::Focus) {
                    g.quota_waiting.push_front(jid.to_owned());
                } else {
                    g.quota_waiting.push_back(jid.to_owned());
                }
            }
            if let Some(j) = g.jobs.get_mut(jid) {
                j.state = JobState::Waiting;
            }
            return;
        }

        // We can admit. Take the lease.
        g.quota_waiting.retain(|j| j != jid);
        let pending = g.pending.remove(jid).expect("pending vanished mid-admit");
        let lease_id = mint_lease();
        for c in &pending.claims {
            let st = g.lanes.entry(c.lane.clone()).or_default();
            st.holders.push(Holder {
                jid: jid.to_owned(),
                lease_id: lease_id.clone(),
                mode: c.mode,
            });
            st.dequeue(jid);
        }
        // Build the env patch via the route impl, after all bookkeeping is in
        // place so it sees the updated counts. Cut 2 also threads:
        //   - estimate_ms (EMA hit) for size-aware grants
        //   - band + cpu shape so the route can cap bulk grants under reserve
        //   - quota_slice we just took (input to size tier math)
        let active_cargo_grants = g
            .leases
            .values()
            .filter(|r| matches!(pending.spec.route, Route::Cargo) && r.claims.iter().any(|c| c.lane.as_str().starts_with("cargo:")))
            .count() as u32
            + 1;
        let route_impl = dispatch(pending.spec.route);
        // EMA lookup is sync-against-the-store-pool, but we're inside the
        // admission mutex here. Punt to a blocking probe via `tokio::task::block_in_place`?
        // No — admission is on the multi-thread runtime; we do the cheap path:
        // skip EMA in the env_patch context for the synchronous decision and
        // let the route fall through to medium tier on cache miss. The
        // estimate_hint can ride the JobSpec.metadata for explicit override.
        let estimate_ms: Option<f64> = pending
            .spec
            .estimate_hint
            .as_ref()
            .and_then(|h| h.parse::<f64>().ok());
        let (cpu_total, cpu_reserved) = g
            .quota
            .snapshot()
            .get("rust.cpu")
            .map(|b| (b.capacity, b.reserved_for_focus))
            .unwrap_or((4.0, 1.0));
        let quota_slice_map: HashMap<String, f64> = reserved.iter().cloned().collect();
        let env_patch = route_impl.env_patch(
            &pending.spec,
            &AdmissionContext {
                active_cargo_grants,
                estimate_ms,
                band: band_snap,
                cpu_total,
                cpu_reserved_for_focus: cpu_reserved,
                quota_slice: quota_slice_map,
            },
        );
        // Update job.
        if let Some(j) = g.jobs.get_mut(jid) {
            j.state = JobState::Granted;
            j.granted_ms = Some(ts_ms());
            j.lane = pending.claims.first().map(|c| c.lane.clone());
        }
        let topology_nodes = pending
            .spec
            .node_id
            .as_ref()
            .and_then(|node_id| {
                let (node, parent_id) = {
                    let node = g.work_nodes.get_mut(node_id)?;
                    node.state = WorkNodeState::Running;
                    if node.started_ms.is_none() {
                        node.started_ms = Some(ts_ms());
                    }
                    (node.clone(), node.parent_id.clone())
                };
                let mut nodes = vec![node];
                nodes.extend(aggregate_parent_nodes(g, parent_id));
                Some(nodes)
            })
            .unwrap_or_default();
        // Record lease. Band is captured here so `finish`/`release` route
        // the quota decrement to the correct (focus|bulk) counter — the
        // simplest invariant that makes the reserve carve-out actually hold.
        g.leases.insert(
            lease_id.clone(),
            LeaseRecord {
                jid: jid.to_owned(),
                claims: pending.claims.clone(),
                quotas: pending.quotas.clone(),
                band: band_snap,
                holder_pid: pending.spec.holder_pid.unwrap_or(0),
                holder_start_ticks: pending.spec.holder_start_ticks.unwrap_or(0),
            },
        );
        // Persist the lease for cold-boot recovery. Includes holder pid (the
        // shim's pid) so a daemon restart can scan /proc and drop ghosts.
        let holder_pid = pending.spec.holder_pid.unwrap_or(0);
        let holder_start_ticks = pending.spec.holder_start_ticks.unwrap_or(0);
        let store = self.store.clone();
        let lid = lease_id.clone();
        let jid_owned = jid.to_owned();
        let lane_str = pending
            .claims
            .first()
            .map(|c| c.lane.as_str().to_owned());
        let granted_at = ts_ms();
        tokio::spawn(async move {
            let _ = store
                .insert_lease(
                    &lid,
                    &jid_owned,
                    lane_str.as_deref(),
                    granted_at as i64,
                    holder_pid,
                    holder_start_ticks,
                )
                .await;
        });

        let grant = Grant {
            lease_id,
            claims: pending.claims,
            quota_slice: reserved.into_iter().collect(),
            env_patch,
        };
        // Resolve waiter if one is parked; otherwise stash for the next
        // `await_grant`. Either path delivers the grant exactly once.
        if let Some(tx) = g.waiters.remove(jid) {
            let _ = tx.send(grant.clone());
        } else {
            g.ready.insert(jid.to_owned(), grant.clone());
        }
        // Note: we're still inside the caller's MutexGuard. The event emit is
        // fire-and-forget (spawns its own task for the sqlite write) so it
        // doesn't need the lock to be released here.
        self.emit(Event {
            jid: jid.to_owned(),
            kind: EventKind::Granted,
            ts_ms: ts_ms(),
            state: JobState::Granted,
            message: None,
        });
        for node in topology_nodes {
            let store = self.store.clone();
            let node_for_store = node.clone();
            tokio::spawn(async move {
                let _ = store.upsert_work_node(&node_for_store).await;
            });
            self.emit_topology(TopologyEvent {
                node_id: node.node_id.clone(),
                run_id: node.run_id.clone(),
                kind: TopologyEventKind::Updated,
                ts_ms: ts_ms(),
                node: Some(node),
                jid: Some(jid.to_owned()),
                message: Some("granted".to_owned()),
            });
        }
    }

    async fn sweep_lanes(&self, lane_keys: Vec<Lane>) {
        for lane in lane_keys {
            let candidates = {
                let g = self.inner.lock().await;
                g.lanes
                    .get(&lane)
                    .map(|s| s.waiting.iter().cloned().collect::<Vec<_>>())
                    .unwrap_or_default()
            };
            for jid in candidates {
                let mut g = self.inner.lock().await;
                self.try_admit_locked(&mut g, &jid).await;
            }
        }
    }

    async fn sweep_quota_waiters(&self) {
        let candidates = {
            let mut g = self.inner.lock().await;
            g.quota_waiting.drain(..).collect::<Vec<_>>()
        };
        for jid in candidates {
            let mut g = self.inner.lock().await;
            self.try_admit_locked(&mut g, &jid).await;
        }
    }

    async fn stale_release(&self, lease_id: &str) -> anyhow::Result<()> {
        let (jid, lane_keys) = {
            let mut g = self.inner.lock().await;
            let Some(rec) = g.leases.remove(lease_id) else {
                return Ok(());
            };
            for q in &rec.quotas {
                g.quota.release(&q.name, q.units, rec.band);
            }
            let mut lanes_touched = Vec::new();
            for c in &rec.claims {
                if let Some(state) = g.lanes.get_mut(&c.lane) {
                    state.holders.retain(|h| h.lease_id != lease_id);
                    lanes_touched.push(c.lane.clone());
                }
            }
            if let Some(job) = g.jobs.get_mut(&rec.jid) {
                job.state = JobState::Stale;
                job.finished_ms = Some(ts_ms());
            }
            g.ready.remove(&rec.jid);
            g.waiters.remove(&rec.jid);
            (rec.jid, lanes_touched)
        };

        self.store.delete_lease(lease_id).await.ok();
        self.emit(Event {
            jid: jid.clone(),
            kind: EventKind::Failed,
            ts_ms: ts_ms(),
            state: JobState::Stale,
            message: Some(format!("holder process exited lease={lease_id}")),
        });
        let snapshot_job = {
            let g = self.inner.lock().await;
            g.jobs.get(&jid).cloned()
        };
        if let Some(j) = snapshot_job {
            self.persist_job(&j).await;
        }
        self.sweep_lanes(lane_keys).await;
        self.sweep_quota_waiters().await;
        Ok(())
    }

    fn emit(&self, event: Event) {
        // Persist asynchronously; failures here aren't fatal — events are
        // belt-and-suspenders for the live wire.
        let store = self.store.clone();
        let evt = event.clone();
        tokio::spawn(async move {
            let _ = store
                .record_event(
                    &evt.jid,
                    match evt.kind {
                        EventKind::Submitted => "submitted",
                        EventKind::Queued => "queued",
                        EventKind::Granted => "granted",
                        EventKind::Started => "started",
                        EventKind::Progress => "progress",
                        EventKind::Released => "released",
                        EventKind::Finished => "finished",
                        EventKind::Canceled => "canceled",
                        EventKind::Failed => "failed",
                    },
                    evt.state.as_str(),
                    evt.ts_ms as i64,
                    evt.message.as_deref(),
                )
                .await;
        });
        self.bus.emit(event);
    }

    fn emit_topology(&self, event: TopologyEvent) {
        self.bus.emit_topology(event);
    }

    async fn persist_job(&self, job: &Job) {
        let argv_json = serde_json::to_string(&job.argv).unwrap_or_else(|_| "[]".to_owned());
        let route_str = job.route.as_str().to_owned();
        let lane_str = job.lane.as_ref().map(|l| l.as_str().to_owned());
        let band_str = job.band.as_str().to_owned();
        let state_str = job.state.as_str().to_owned();
        let cwd_clone = job.cwd.clone();
        let store = self.store.clone();
        let jid = job.jid.clone();
        let submitted_ms = job.submitted_ms as i64;
        let granted_ms = job.granted_ms.map(|v| v as i64);
        let finished_ms = job.finished_ms.map(|v| v as i64);
        let exit_code = job.exit_code;
        let run_id = job.run_id.clone();
        let node_id = job.node_id.clone();
        // Fire-and-forget so admission isn't blocked by sqlite writes.
        tokio::spawn(async move {
            let _ = store
                .upsert_job(
                    &jid,
                    &route_str,
                    lane_str.as_deref(),
                    &band_str,
                    &state_str,
                    submitted_ms,
                    granted_ms,
                    finished_ms,
                    exit_code,
                    cwd_clone.as_deref(),
                    &argv_json,
                    run_id.as_deref(),
                    node_id.as_deref(),
                )
                .await;
        });
    }
}

fn mint_jid(route: Route) -> String {
    format!("{}-{}", route.as_str(), nanoid::nanoid!(10))
}

fn mint_lease() -> String {
    format!("lease-{}", nanoid::nanoid!(12))
}

fn mint_run() -> String {
    format!("run-{}", nanoid::nanoid!(10))
}

fn mint_node() -> String {
    format!("node-{}", nanoid::nanoid!(10))
}

fn sort_work_nodes(nodes: &mut [WorkNode]) {
    nodes.sort_by(|a, b| {
        a.run_id
            .cmp(&b.run_id)
            .then_with(|| a.parent_id.cmp(&b.parent_id))
            .then_with(|| a.ordinal.cmp(&b.ordinal))
            .then_with(|| a.node_id.cmp(&b.node_id))
    });
}

fn aggregate_parent_nodes(g: &mut AdmissionInner, mut parent_id: Option<String>) -> Vec<WorkNode> {
    let mut changed = Vec::new();
    while let Some(pid) = parent_id {
        let children = g
            .work_nodes
            .values()
            .filter(|node| node.parent_id.as_deref() == Some(pid.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        if children.is_empty() {
            break;
        }
        let Some(parent) = g.work_nodes.get_mut(&pid) else {
            break;
        };
        let next_parent = parent.parent_id.clone();
        parent.state = aggregate_work_state(&children);
        if matches!(parent.state, WorkNodeState::Running) && parent.started_ms.is_none() {
            parent.started_ms = Some(ts_ms());
        }
        if parent.state.is_terminal() && parent.finished_ms.is_none() {
            parent.finished_ms = Some(ts_ms());
        }
        let progress = children
            .iter()
            .map(|child| {
                child.progress_pct.unwrap_or_else(|| {
                    // Planned/queued children are real remaining work. If we
                    // average only children that have emitted progress, a
                    // 184-unit Cargo plan jumps to 100% as soon as the first
                    // crate finishes. Done-without-explicit-progress counts
                    // as complete; every other unknown child contributes 0.
                    if child.state == WorkNodeState::Done { 100 } else { 0 }
                })
            })
            .collect::<Vec<_>>();
        if !progress.is_empty() {
            let sum = progress.iter().map(|p| *p as u64).sum::<u64>();
            parent.progress_pct = Some((sum / progress.len() as u64).min(100) as u8);
        }
        changed.push(parent.clone());
        parent_id = next_parent;
    }
    changed
}

fn aggregate_work_state(children: &[WorkNode]) -> WorkNodeState {
    if children.iter().all(|child| child.state == WorkNodeState::Done) {
        return WorkNodeState::Done;
    }
    if children.iter().any(|child| child.state == WorkNodeState::Failed) {
        return WorkNodeState::Failed;
    }
    if children.iter().all(|child| child.state.is_terminal()) {
        if children.iter().any(|child| child.state == WorkNodeState::Stale) {
            return WorkNodeState::Stale;
        }
        if children.iter().any(|child| child.state == WorkNodeState::Canceled) {
            return WorkNodeState::Canceled;
        }
    }
    if children.iter().any(|child| child.state == WorkNodeState::Running) {
        return WorkNodeState::Running;
    }
    if children.iter().any(|child| child.state == WorkNodeState::Queued) {
        return WorkNodeState::Queued;
    }
    if children.iter().any(|child| child.state != WorkNodeState::Planned) {
        return WorkNodeState::Running;
    }
    WorkNodeState::Planned
}

fn holder_process_matches(pid: i64, start_ticks: u64) -> bool {
    if pid <= 0 || start_ticks == 0 {
        return false;
    }
    let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
        return false;
    };
    parse_start_ticks(&stat) == Some(start_ticks)
}

fn parse_start_ticks(stat: &str) -> Option<u64> {
    let rest = stat.rsplit_once(") ")?.1;
    rest.split_whitespace().nth(19)?.parse().ok()
}
