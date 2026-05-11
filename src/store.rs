//! sqlx-backed durable store. Tables created idempotently on startup. Schema
//! is intentionally minimal — `jobs` for inspection, `events` for the audit
//! trail, `estimates` for the EMA cache, `leases` for crash recovery.
//!
//! Cut 2 expansions:
//! - **`import_history`**: parse `~/Workspace/.data/build-admission/cargo.tsv`
//!   on cold-start and seed the `estimates` table. The TSV is the spaceship
//!   cargo-gate trace mirror; `end` records carry `run_s + cwd + cmd`, which
//!   we group by `(target_root, op_class, profile)` and average to seed the
//!   EMA. Subsequent finishes update via `update_ema`.
//! - **`update_ema`**: alpha-smoothed update keyed by `(route, key)`. Caps
//!   sample retention to last 100 (an eviction policy on the events table is
//!   left for a later cut; the EMA itself stores only the running mean +
//!   sample count, so it doesn't grow unboundedly).
//! - **`find_estimate`**: read-side helper for inspect / size-aware grants.
//! - **leases**: pid column added so stale-lease recovery can probe `/proc`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use rheo_protocol::{Band, Job, JobState, Lane, Route, WorkNode, WorkNodeKind, WorkNodeState};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};

#[derive(Clone)]
pub struct Store {
    pub pool: SqlitePool,
}

pub struct PersistedLease {
    pub lease_id: String,
    pub jid: String,
    pub holder_pid: i64,
    pub holder_start_ticks: u64,
}

impl Store {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal);
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(opts)
            .await?;
        Self::migrate(&pool).await?;
        Ok(Self { pool })
    }

    async fn migrate(pool: &SqlitePool) -> anyhow::Result<()> {
        // Idempotent CREATE TABLE — no migration framework yet, schema is small.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS jobs (
                jid          TEXT PRIMARY KEY,
                route        TEXT NOT NULL,
                lane         TEXT,
                band         TEXT NOT NULL,
                state        TEXT NOT NULL,
                submitted_ms INTEGER NOT NULL,
                granted_ms   INTEGER,
                finished_ms  INTEGER,
                exit_code    INTEGER,
                cwd          TEXT,
                argv_json    TEXT NOT NULL DEFAULT '[]',
                run_id       TEXT,
                node_id      TEXT
            );
            "#,
        )
        .execute(pool)
        .await?;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS events (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                jid     TEXT NOT NULL,
                kind    TEXT NOT NULL,
                state   TEXT NOT NULL,
                ts_ms   INTEGER NOT NULL,
                message TEXT
            );
            "#,
        )
        .execute(pool)
        .await?;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS estimates (
                route        TEXT NOT NULL,
                key          TEXT NOT NULL,
                duration_ms  REAL NOT NULL,
                samples      INTEGER NOT NULL,
                PRIMARY KEY (route, key)
            );
            "#,
        )
        .execute(pool)
        .await?;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS leases (
                lease_id   TEXT PRIMARY KEY,
                jid        TEXT NOT NULL,
                lane       TEXT,
                granted_ms INTEGER NOT NULL,
                holder_pid INTEGER NOT NULL DEFAULT 0,
                holder_start_ticks INTEGER NOT NULL DEFAULT 0
            );
            "#,
        )
        .execute(pool)
        .await?;
        // Best-effort migration for Cut 1 dbs that lacked holder_pid. SQLite
        // refuses ALTER if the column already exists; we eat the error.
        let _ = sqlx::query("ALTER TABLE leases ADD COLUMN holder_pid INTEGER NOT NULL DEFAULT 0")
            .execute(pool)
            .await;
        let _ = sqlx::query("ALTER TABLE leases ADD COLUMN holder_start_ticks INTEGER NOT NULL DEFAULT 0")
            .execute(pool)
            .await;
        let _ = sqlx::query("ALTER TABLE jobs ADD COLUMN run_id TEXT")
            .execute(pool)
            .await;
        let _ = sqlx::query("ALTER TABLE jobs ADD COLUMN node_id TEXT")
            .execute(pool)
            .await;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS work_nodes (
                node_id       TEXT PRIMARY KEY,
                run_id        TEXT NOT NULL,
                parent_id     TEXT,
                kind          TEXT NOT NULL,
                label         TEXT NOT NULL,
                state         TEXT NOT NULL,
                progress_pct  INTEGER,
                message       TEXT,
                ordinal       INTEGER NOT NULL DEFAULT 0,
                created_ms    INTEGER NOT NULL,
                started_ms    INTEGER,
                finished_ms   INTEGER,
                metadata_json TEXT NOT NULL DEFAULT '{}'
            );
            "#,
        )
        .execute(pool)
        .await?;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS work_node_jobs (
                node_id TEXT NOT NULL,
                jid     TEXT NOT NULL,
                PRIMARY KEY (node_id, jid)
            );
            "#,
        )
        .execute(pool)
        .await?;
        Ok(())
    }

    pub async fn record_event(
        &self,
        jid: &str,
        kind: &str,
        state: &str,
        ts_ms: i64,
        message: Option<&str>,
    ) -> anyhow::Result<()> {
        sqlx::query("INSERT INTO events (jid, kind, state, ts_ms, message) VALUES (?, ?, ?, ?, ?)")
            .bind(jid)
            .bind(kind)
            .bind(state)
            .bind(ts_ms)
            .bind(message)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn upsert_job(
        &self,
        jid: &str,
        route: &str,
        lane: Option<&str>,
        band: &str,
        state: &str,
        submitted_ms: i64,
        granted_ms: Option<i64>,
        finished_ms: Option<i64>,
        exit_code: Option<i32>,
        cwd: Option<&str>,
        argv_json: &str,
        run_id: Option<&str>,
        node_id: Option<&str>,
    ) -> anyhow::Result<()> {
        sqlx::query(
            r#"
            INSERT INTO jobs (jid, route, lane, band, state, submitted_ms, granted_ms, finished_ms, exit_code, cwd, argv_json, run_id, node_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(jid) DO UPDATE SET
                lane = excluded.lane,
                state = excluded.state,
                granted_ms = excluded.granted_ms,
                finished_ms = excluded.finished_ms,
                exit_code = excluded.exit_code,
                run_id = excluded.run_id,
                node_id = excluded.node_id
            "#,
        )
        .bind(jid)
        .bind(route)
        .bind(lane)
        .bind(band)
        .bind(state)
        .bind(submitted_ms)
        .bind(granted_ms)
        .bind(finished_ms)
        .bind(exit_code)
        .bind(cwd)
        .bind(argv_json)
        .bind(run_id)
        .bind(node_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn find_job(&self, jid: &str) -> anyhow::Result<Option<Job>> {
        let row = sqlx::query(
            r#"
            SELECT jid, route, lane, band, state, submitted_ms, granted_ms,
                   finished_ms, exit_code, cwd, argv_json, run_id, node_id
            FROM jobs
            WHERE jid = ?
            "#,
        )
        .bind(jid)
        .fetch_optional(&self.pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let route = parse_route(row.try_get::<String, _>("route").unwrap_or_default().as_str())?;
        let band = parse_band(row.try_get::<String, _>("band").unwrap_or_default().as_str())?;
        let state = parse_state(row.try_get::<String, _>("state").unwrap_or_default().as_str())?;
        let lane = row
            .try_get::<Option<String>, _>("lane")
            .ok()
            .flatten()
            .map(Lane::new);
        let argv_json = row
            .try_get::<String, _>("argv_json")
            .unwrap_or_else(|_| "[]".to_owned());
        let argv = serde_json::from_str(&argv_json).unwrap_or_default();

        Ok(Some(Job {
            jid: row.try_get("jid").unwrap_or_default(),
            route,
            lane,
            band,
            state,
            submitted_ms: row.try_get::<i64, _>("submitted_ms").unwrap_or(0).max(0) as u64,
            granted_ms: row
                .try_get::<Option<i64>, _>("granted_ms")
                .ok()
                .flatten()
                .map(|v| v.max(0) as u64),
            finished_ms: row
                .try_get::<Option<i64>, _>("finished_ms")
                .ok()
                .flatten()
                .map(|v| v.max(0) as u64),
            estimate: None,
            progress_pct: None,
            argv,
            cwd: row.try_get::<Option<String>, _>("cwd").ok().flatten(),
            exit_code: row.try_get::<Option<i32>, _>("exit_code").ok().flatten(),
            run_id: row.try_get::<Option<String>, _>("run_id").ok().flatten(),
            node_id: row.try_get::<Option<String>, _>("node_id").ok().flatten(),
        }))
    }

    pub async fn upsert_work_node(&self, node: &WorkNode) -> anyhow::Result<()> {
        let metadata_json = serde_json::to_string(&node.metadata).unwrap_or_else(|_| "{}".to_owned());
        sqlx::query(
            r#"
            INSERT INTO work_nodes (
                node_id, run_id, parent_id, kind, label, state, progress_pct,
                message, ordinal, created_ms, started_ms, finished_ms, metadata_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(node_id) DO UPDATE SET
                run_id = excluded.run_id,
                parent_id = excluded.parent_id,
                kind = excluded.kind,
                label = excluded.label,
                state = excluded.state,
                progress_pct = excluded.progress_pct,
                message = excluded.message,
                ordinal = excluded.ordinal,
                started_ms = excluded.started_ms,
                finished_ms = excluded.finished_ms,
                metadata_json = excluded.metadata_json
            "#,
        )
        .bind(&node.node_id)
        .bind(&node.run_id)
        .bind(node.parent_id.as_deref())
        .bind(node.kind.as_str())
        .bind(&node.label)
        .bind(node.state.as_str())
        .bind(node.progress_pct.map(|v| v as i64))
        .bind(node.message.as_deref())
        .bind(node.ordinal)
        .bind(node.created_ms as i64)
        .bind(node.started_ms.map(|v| v as i64))
        .bind(node.finished_ms.map(|v| v as i64))
        .bind(metadata_json)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn attach_work_job(&self, node_id: &str, jid: &str) -> anyhow::Result<()> {
        sqlx::query("INSERT OR IGNORE INTO work_node_jobs (node_id, jid) VALUES (?, ?)")
            .bind(node_id)
            .bind(jid)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn list_work_nodes(&self) -> anyhow::Result<Vec<WorkNode>> {
        let rows = sqlx::query(
            r#"
            SELECT node_id, run_id, parent_id, kind, label, state, progress_pct,
                   message, ordinal, created_ms, started_ms, finished_ms, metadata_json
            FROM work_nodes
            ORDER BY run_id, parent_id, ordinal, node_id
            "#,
        )
        .fetch_all(&self.pool)
        .await?;
        let link_rows = sqlx::query("SELECT node_id, jid FROM work_node_jobs")
            .fetch_all(&self.pool)
            .await?;
        let mut links: HashMap<String, Vec<String>> = HashMap::new();
        for row in link_rows {
            let node_id: String = row.try_get("node_id").unwrap_or_default();
            let jid: String = row.try_get("jid").unwrap_or_default();
            if !node_id.is_empty() && !jid.is_empty() {
                links.entry(node_id).or_default().push(jid);
            }
        }

        let mut nodes = Vec::with_capacity(rows.len());
        for row in rows {
            let node_id: String = row.try_get("node_id").unwrap_or_default();
            let metadata_json = row
                .try_get::<String, _>("metadata_json")
                .unwrap_or_else(|_| "{}".to_owned());
            let metadata = serde_json::from_str(&metadata_json).unwrap_or_default();
            nodes.push(WorkNode {
                attached_jids: links.remove(&node_id).unwrap_or_default(),
                node_id,
                run_id: row.try_get("run_id").unwrap_or_default(),
                parent_id: row.try_get::<Option<String>, _>("parent_id").ok().flatten(),
                kind: parse_work_node_kind(row.try_get::<String, _>("kind").unwrap_or_default().as_str())?,
                label: row.try_get("label").unwrap_or_default(),
                state: parse_work_node_state(row.try_get::<String, _>("state").unwrap_or_default().as_str())?,
                progress_pct: row
                    .try_get::<Option<i64>, _>("progress_pct")
                    .ok()
                    .flatten()
                    .map(|v| v.clamp(0, 100) as u8),
                message: row.try_get::<Option<String>, _>("message").ok().flatten(),
                ordinal: row.try_get("ordinal").unwrap_or(0),
                created_ms: row.try_get::<i64, _>("created_ms").unwrap_or(0).max(0) as u64,
                started_ms: row
                    .try_get::<Option<i64>, _>("started_ms")
                    .ok()
                    .flatten()
                    .map(|v| v.max(0) as u64),
                finished_ms: row
                    .try_get::<Option<i64>, _>("finished_ms")
                    .ok()
                    .flatten()
                    .map(|v| v.max(0) as u64),
                metadata,
            });
        }
        Ok(nodes)
    }

    pub fn default_path() -> PathBuf {
        let home = std::env::var_os("HOME").unwrap_or_else(|| ".".into());
        PathBuf::from(home).join("Workspace/.data/router/rheo.db")
    }

    // ---- estimates / EMA ----

    /// Update the EMA for `(route, key)` with a new sample. Standard
    /// alpha-smoothed running mean: `new = alpha * sample + (1-alpha) * old`.
    /// First sample seeds the mean. Sample count saturates at u32::MAX.
    pub async fn update_ema(
        &self,
        route: &str,
        key: &str,
        sample_ms: f64,
        alpha: f64,
    ) -> anyhow::Result<()> {
        // Two-step: read current, write merged. Race-free under sqlite WAL
        // because we run inside a transaction.
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT duration_ms, samples FROM estimates WHERE route = ? AND key = ?")
            .bind(route)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await?;
        let (new_dur, new_samples) = match row {
            Some(r) => {
                let cur_dur: f64 = r.try_get("duration_ms")?;
                let cur_samples: i64 = r.try_get("samples")?;
                let merged = alpha * sample_ms + (1.0 - alpha) * cur_dur;
                (merged, (cur_samples as i64 + 1).min(i64::MAX - 1))
            }
            None => (sample_ms, 1i64),
        };
        sqlx::query(
            r#"
            INSERT INTO estimates (route, key, duration_ms, samples)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(route, key) DO UPDATE SET
                duration_ms = excluded.duration_ms,
                samples = excluded.samples
            "#,
        )
        .bind(route)
        .bind(key)
        .bind(new_dur)
        .bind(new_samples)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Read the current EMA for `(route, key)`. Returns `None` for cold keys.
    pub async fn find_estimate(&self, route: &str, key: &str) -> anyhow::Result<Option<(f64, u32)>> {
        let row = sqlx::query("SELECT duration_ms, samples FROM estimates WHERE route = ? AND key = ?")
            .bind(route)
            .bind(key)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| {
            let dur: f64 = r.try_get("duration_ms").unwrap_or(0.0);
            let samples: i64 = r.try_get("samples").unwrap_or(0);
            (dur, samples as u32)
        }))
    }

    /// Total estimate rows. Used at startup to decide whether to seed from
    /// `cargo.tsv`.
    pub async fn count_estimates(&self) -> anyhow::Result<u64> {
        let row = sqlx::query("SELECT COUNT(*) AS n FROM estimates")
            .fetch_one(&self.pool)
            .await?;
        let n: i64 = row.try_get("n").unwrap_or(0);
        Ok(n as u64)
    }

    /// Bulk-import EMA seeds from cargo.tsv. The file is the spaceship
    /// cargo-gate trace; `end` records contain `run_s + cwd + cmd` which we
    /// group by `(target_root, op_class, profile)` and average. Robust to
    /// malformed lines (skip silently); cargo.tsv is human-readable trace, not
    /// a strict schema, so partial imports are acceptable.
    pub async fn import_history(&self, tsv_path: &Path, route: &str) -> anyhow::Result<u64> {
        let text = match std::fs::read_to_string(tsv_path) {
            Ok(t) => t,
            Err(e) => {
                tracing::info!(?tsv_path, error = %e, "rheo: cargo.tsv unreadable, skipping EMA seed");
                return Ok(0);
            }
        };

        // Group: key -> (sum_ms, count)
        use std::collections::HashMap;
        let mut groups: HashMap<String, (f64, u64)> = HashMap::new();

        // The TSV has multi-line records (the `start` record's mem/load
        // sometimes includes embedded \n from /proc reads). We only care
        // about lines that START with an ISO timestamp AND have `\tend\t`
        // — those carry the run duration. Everything else is ignored.
        for line in text.lines() {
            // Cheap reject: timestamp prefix is YYYY-...
            if line.len() < 25 || !line.starts_with("20") {
                continue;
            }
            let mut fields = line.split('\t');
            let _ts = fields.next();
            let kind = match fields.next() {
                Some(k) => k,
                None => continue,
            };
            if kind != "end" {
                continue;
            }
            // Following fields are key=value pairs (free-form order in
            // practice, but cargo-gate writes them stably).
            let mut run_s: Option<u64> = None;
            let mut code: Option<i64> = None;
            let mut cwd: Option<&str> = None;
            let mut cmd: Option<&str> = None;
            for f in fields {
                if let Some(v) = f.strip_prefix("run_s=") {
                    run_s = v.parse().ok();
                } else if let Some(v) = f.strip_prefix("code=") {
                    code = v.parse().ok();
                } else if let Some(v) = f.strip_prefix("cwd=") {
                    cwd = Some(v);
                } else if let Some(v) = f.strip_prefix("cmd=") {
                    cmd = Some(v);
                }
            }
            // Skip failures and malformed records.
            if code != Some(0) {
                continue;
            }
            let (Some(run_s), Some(cwd), Some(cmd)) = (run_s, cwd, cmd) else {
                continue;
            };
            // Build the key. We don't have the manifest path here so target
            // root = `<cwd>/target` (matching cargo-gate's trace context).
            // Workspace climbing requires fs access; the live route does it
            // on classify, but for seed bootstrap we accept the cwd-based
            // approximation — it's close enough for cold-start grants and
            // converges to the true key after a few real finishes.
            let argv: Vec<String> = cmd.split_whitespace().map(|s| s.to_owned()).collect();
            let subcmd = match argv.iter().find(|a| !a.starts_with('-')) {
                Some(s) => s.as_str(),
                None => continue,
            };
            // Skip metadata-class records.
            if matches!(
                subcmd,
                "config" | "metadata" | "fmt" | "tree" | "locate-project"
                | "version" | "--version" | "-V" | "help" | "--help"
                | "--list" | "search" | "login" | "logout" | "owner"
                | "yank" | "publish-dry" | "verify-project"
            ) {
                continue;
            }
            let op = match subcmd {
                "build" | "b" => "build",
                "check" | "c" => "check",
                "test" | "t" => "test",
                "bench" => "bench",
                "run" | "r" => "run",
                "doc" | "rustdoc" => "doc",
                "clippy" => "clippy",
                "install" => "install",
                _ => "other",
            };
            let profile = if argv.iter().any(|a| a == "--release" || a == "-r") {
                "release"
            } else {
                "dev"
            };
            // Same shape as `CargoRoute::estimate_key`. This is the
            // contract: seeded keys must collide with live keys, otherwise
            // the EMA is reset every time a real finish lands.
            let key = format!("{}/target|{}|{}", cwd, op, profile);
            let entry = groups.entry(key).or_insert((0.0, 0));
            entry.0 += (run_s as f64) * 1000.0;
            entry.1 += 1;
        }

        // Insert/update.
        let mut inserted = 0u64;
        for (key, (sum_ms, count)) in groups {
            let avg = sum_ms / (count as f64);
            // Cap retention at 100 samples for the seeded estimate so a
            // historical avalanche doesn't drown out fresh signal.
            let samples = (count.min(100)) as i64;
            sqlx::query(
                r#"
                INSERT INTO estimates (route, key, duration_ms, samples)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(route, key) DO UPDATE SET
                    duration_ms = excluded.duration_ms,
                    samples = MAX(estimates.samples, excluded.samples)
                "#,
            )
            .bind(route)
            .bind(&key)
            .bind(avg)
            .bind(samples)
            .execute(&self.pool)
            .await?;
            inserted += 1;
        }
        Ok(inserted)
    }

    // ---- leases ----

    pub async fn insert_lease(
        &self,
        lease_id: &str,
        jid: &str,
        lane: Option<&str>,
        granted_ms: i64,
        holder_pid: i64,
        holder_start_ticks: u64,
    ) -> anyhow::Result<()> {
        sqlx::query(
            r#"
            INSERT INTO leases (lease_id, jid, lane, granted_ms, holder_pid, holder_start_ticks)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(lease_id) DO UPDATE SET
                lane = excluded.lane,
                granted_ms = excluded.granted_ms,
                holder_pid = excluded.holder_pid,
                holder_start_ticks = excluded.holder_start_ticks
            "#,
        )
        .bind(lease_id)
        .bind(jid)
        .bind(lane)
        .bind(granted_ms)
        .bind(holder_pid)
        .bind(holder_start_ticks as i64)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn delete_lease(&self, lease_id: &str) -> anyhow::Result<()> {
        sqlx::query("DELETE FROM leases WHERE lease_id = ?")
            .bind(lease_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn list_leases(&self) -> anyhow::Result<Vec<PersistedLease>> {
        let rows = sqlx::query("SELECT lease_id, jid, holder_pid, holder_start_ticks FROM leases")
            .fetch_all(&self.pool)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(PersistedLease {
                lease_id: r.try_get("lease_id").unwrap_or_default(),
                jid: r.try_get("jid").unwrap_or_default(),
                holder_pid: r.try_get::<i64, _>("holder_pid").unwrap_or(0),
                holder_start_ticks: r
                    .try_get::<i64, _>("holder_start_ticks")
                    .unwrap_or(0)
                    .max(0) as u64,
            });
        }
        Ok(out)
    }

    /// Recent events for a job, ordered by ts_ms ascending. Used by `rheo
    /// show <jid>` to print the transition history.
    pub async fn events_for_job(&self, jid: &str) -> anyhow::Result<Vec<(i64, String, String, Option<String>)>> {
        let rows = sqlx::query("SELECT ts_ms, kind, state, message FROM events WHERE jid = ? ORDER BY ts_ms ASC")
            .bind(jid)
            .fetch_all(&self.pool)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push((
                r.try_get("ts_ms").unwrap_or(0i64),
                r.try_get("kind").unwrap_or_default(),
                r.try_get("state").unwrap_or_default(),
                r.try_get("message").ok(),
            ));
        }
        Ok(out)
    }
}

fn parse_route(s: &str) -> anyhow::Result<Route> {
    match s {
        "cargo" => Ok(Route::Cargo),
        _ => anyhow::bail!("unknown persisted route: {s}"),
    }
}

fn parse_band(s: &str) -> anyhow::Result<Band> {
    match s {
        "focus" => Ok(Band::Focus),
        "bulk" => Ok(Band::Bulk),
        _ => anyhow::bail!("unknown persisted band: {s}"),
    }
}

fn parse_state(s: &str) -> anyhow::Result<JobState> {
    match s {
        "submitted" => Ok(JobState::Submitted),
        "queued" => Ok(JobState::Queued),
        "waiting" => Ok(JobState::Waiting),
        "granted" => Ok(JobState::Granted),
        "running" => Ok(JobState::Running),
        "done" => Ok(JobState::Done),
        "failed" => Ok(JobState::Failed),
        "stale" => Ok(JobState::Stale),
        "canceled" => Ok(JobState::Canceled),
        _ => anyhow::bail!("unknown persisted job state: {s}"),
    }
}

fn parse_work_node_kind(s: &str) -> anyhow::Result<WorkNodeKind> {
    match s {
        "run" => Ok(WorkNodeKind::Run),
        "group" => Ok(WorkNodeKind::Group),
        "step" => Ok(WorkNodeKind::Step),
        _ => anyhow::bail!("unknown persisted work node kind: {s}"),
    }
}

fn parse_work_node_state(s: &str) -> anyhow::Result<WorkNodeState> {
    match s {
        "planned" => Ok(WorkNodeState::Planned),
        "queued" => Ok(WorkNodeState::Queued),
        "running" => Ok(WorkNodeState::Running),
        "done" => Ok(WorkNodeState::Done),
        "failed" => Ok(WorkNodeState::Failed),
        "stale" => Ok(WorkNodeState::Stale),
        "canceled" => Ok(WorkNodeState::Canceled),
        _ => anyhow::bail!("unknown persisted work node state: {s}"),
    }
}
