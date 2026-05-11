//! Cargo route. Lane key = effective target dir (the dir cargo actually locks
//! per `cargo/core/compiler/layout.rs:226-283`). Metadata-class commands
//! bypass entirely. Compile-class commands take an exclusive claim on the
//! lane and a `rust.cpu` quota slice.
//!
//! Cut 2 changes:
//! - **Workspace-root climbing**: walk up to 8 levels from cwd looking for a
//!   `Cargo.toml` containing `[workspace]`; if found, the target lane uses
//!   `<workspace_root>/target` instead of `<cwd>/target`. This matches cargo's
//!   own resolution and prevents per-member cargo invocations from minting
//!   distinct lane keys when they share the same workspace target dir.
//! - **Size-aware `CARGO_BUILD_JOBS`**: env_patch consults the EMA-derived
//!   `estimate_ms` from `AdmissionContext`. Small (<5s) → 2 jobs; medium
//!   (5-60s) → quota_slice; large (>60s, bulk band) → quota_slice capped at
//!   `cpu_total - cpu_reserved_for_focus` so a fat bulk grant cannot
//!   re-introduce the focus-starvation that the reserve was meant to prevent.
//! - **`estimate_key()`**: returns `target_root|op_class|profile` for EMA
//!   bucketing, the same shape `import_history` uses when seeding from
//!   cargo.tsv.

use std::{collections::HashMap, fs, path::{Path, PathBuf}};

use rheo_protocol::{Claim, ClaimMode, JobSpec, Lane, Quota};

use crate::admission::AdmissionContext;

use super::i_route::{Classification, RouteImpl};

/// Subcommands that never touch the build dir → bypass admission.
/// Mirrors the bypass list from `~/Workspace/src/spaceship/cargo-gate:34`.
const METADATA_SUBCOMMANDS: &[&str] = &[
    "config", "metadata", "fmt", "tree", "locate-project",
    "version", "--version", "-V", "help", "--help", "--list",
    "search", "login", "logout", "owner", "yank", "publish-dry",
    "verify-project",
];

/// Compile-class subcommands (the lane-claiming, quota-consuming set). Every
/// other non-metadata subcommand falls through to the same exclusive claim,
/// but classifying these explicitly lets us derive `op_class` for the EMA
/// bucket (build vs. check vs. test vs. run).
fn op_class(subcmd: &str) -> &'static str {
    match subcmd {
        "build" | "b" => "build",
        "check" | "c" => "check",
        "test" | "t" => "test",
        "bench" => "bench",
        "run" | "r" => "run",
        "doc" | "rustdoc" => "doc",
        "clippy" => "clippy",
        "install" => "install",
        _ => "other",
    }
}

/// Return `release` if --release is in argv, else `dev`. Profile is part of
/// the EMA key because release vs dev runtimes differ wildly (release LTO
/// builds are ~3x slower for the same crate set).
fn profile_of(argv: &[String]) -> &'static str {
    if argv.iter().any(|a| a == "--release" || a == "-r") {
        "release"
    } else if let Some(idx) = argv.iter().position(|a| a == "--profile") {
        match argv.get(idx + 1).map(|s| s.as_str()) {
            Some("release") => "release",
            Some("dev") | Some("test") | None => "dev",
            Some(_) => "custom",
        }
    } else {
        "dev"
    }
}

pub struct CargoRoute;

impl RouteImpl for CargoRoute {
    fn classify(&self, spec: &JobSpec) -> anyhow::Result<Option<Classification>> {
        let subcmd = spec.argv.iter().find(|a| !a.starts_with('-')).cloned();
        match subcmd.as_deref() {
            // Empty argv (bare `cargo`) and metadata subcommands → bypass.
            None => return Ok(None),
            Some(s) if METADATA_SUBCOMMANDS.contains(&s) => return Ok(None),
            _ => {}
        }

        let target = effective_target_dir(spec);
        let lane = Lane::new(format!("cargo:target:{}", target.display()));

        Ok(Some(Classification {
            claims: vec![Claim { lane, mode: ClaimMode::Exclusive }],
            // `rust.cpu` reserves a fractional CPU slice. v1 takes 1.0 (one
            // logical job slot); the env patch in `env_patch` is what actually
            // dials rustc parallelism. Cut 2 reads back cpu_total + reserve
            // from the admission context to size the grant.
            quotas: vec![Quota::new("rust.cpu", 1.0)],
            band: spec.band,
        }))
    }

    fn env_patch(&self, _spec: &JobSpec, ctx: &AdmissionContext) -> HashMap<String, String> {
        // Size tier. Cold key (no estimate) → medium. Configurable thresholds
        // live in `cargo.estimate.{small,large}_threshold_ms`; we read them
        // off the AdmissionContext shape that the admission engine already
        // populated from cfg. For now the constants below match the design
        // doc's 5s/60s split — when cfg propagation lands, swap these for
        // `ctx.cfg.cargo.estimate.small_threshold_ms` etc.
        const SMALL_MS: f64 = 5_000.0;
        const LARGE_MS: f64 = 60_000.0;

        let cpus = ctx.cpu_total.max(1.0) as u32;
        let reserve = ctx.cpu_reserved_for_focus.max(0.0) as u32;
        let active = ctx.active_cargo_grants.max(1);
        // Default fair-share slice when no estimate. Floor at 2 so a single
        // rustc still has parallelism to chew through codegen.
        let fair_share = (cpus / active).max(2);

        let jobs: u32 = match ctx.estimate_ms {
            Some(ms) if ms < SMALL_MS => 2,
            Some(ms) if ms > LARGE_MS => {
                // Large + bulk band: cap at `cpus - reserve` so the focus
                // pool stays ungrabbable. Large + focus: full cpus (this is
                // exactly the case the reserve was sized for).
                match ctx.band {
                    rheo_protocol::Band::Bulk => fair_share.min(cpus.saturating_sub(reserve).max(2)),
                    rheo_protocol::Band::Focus => fair_share,
                }
            }
            // Medium / cold key.
            _ => fair_share,
        };

        let mut map = HashMap::new();
        map.insert("CARGO_BUILD_JOBS".to_owned(), jobs.to_string());
        // Mark downstream cargo-shim and the shell-level cargo-gate as already
        // gated, so re-entrant cargo invocations don't double-admit.
        map.insert("HQ_CARGO_GATE_ACTIVE".to_owned(), "1".to_owned());
        map
    }

    fn estimate_key(&self, spec: &JobSpec) -> Option<String> {
        let subcmd = spec.argv.iter().find(|a| !a.starts_with('-'))?;
        if METADATA_SUBCOMMANDS.contains(&subcmd.as_str()) {
            return None;
        }
        let target = effective_target_dir(spec);
        let op = op_class(subcmd);
        let prof = profile_of(&spec.argv);
        Some(format!("{}|{}|{}", target.display(), op, prof))
    }
}

/// Resolve the effective `target` dir, in the same precedence cargo uses:
///   1. `--target-dir <path>` in argv, relative to the submitted cargo cwd
///   2. `--manifest-path <p>` → climb from the manifest's parent to the
///      workspace root, then use `<workspace_root>/target`
///   3. Walk up from cwd looking for a `Cargo.toml` with `[workspace]` (Cut 2
///      addition; cap at 8 levels)
///   4. `<cwd>/target` (single-crate fallback)
///
/// Note: `CARGO_TARGET_DIR` env override is intentionally NOT consulted here.
/// The user's vision rejected centralizing target dirs globally — it caused
/// noise in Cut 1 and was reverted. Per-invocation resolution only.
fn effective_target_dir(spec: &JobSpec) -> PathBuf {
    let cwd = Path::new(&spec.cwd);
    let mut iter = spec.argv.iter();
    let mut target_dir: Option<PathBuf> = None;
    let mut manifest_path: Option<PathBuf> = None;
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--target-dir" => {
                if let Some(v) = iter.next() { target_dir = Some(PathBuf::from(v)); }
            }
            s if s.starts_with("--target-dir=") => {
                target_dir = Some(PathBuf::from(&s[13..]));
            }
            "--manifest-path" => {
                if let Some(v) = iter.next() { manifest_path = Some(PathBuf::from(v)); }
            }
            s if s.starts_with("--manifest-path=") => {
                manifest_path = Some(PathBuf::from(&s[16..]));
            }
            _ => {}
        }
    }
    if let Some(t) = target_dir {
        return canonicalize_or(resolve_arg_path(cwd, t));
    }
    if let Some(mp) = manifest_path {
        // `--manifest-path Cargo.toml` is a hot Spaceship path. Resolve it
        // against the submitted cwd, then climb from the manifest directory so
        // member manifests share the same lane as workspace-root invocations.
        let manifest = resolve_arg_path(cwd, mp);
        if let Some(parent) = manifest.parent() {
            let root = climb_to_workspace_root(parent).unwrap_or_else(|| parent.to_path_buf());
            return canonicalize_or(root.join("target"));
        }
    }
    if let Some(ws_root) = climb_to_workspace_root(cwd) {
        return canonicalize_or(ws_root.join("target"));
    }
    canonicalize_or(cwd.join("target"))
}

/// Walk up at most 8 levels from `start` looking for a `Cargo.toml` whose
/// content contains a `[workspace]` table. Capped depth prevents runaway on
/// pathological dir layouts (symlink loops, deeply nested chroot, etc.). The
/// presence check is a substring match — toml parsing is overkill for this
/// hot path, and false positives ("[workspace]" in a comment) are harmless
/// because they'd still resolve to a stable lane key.
fn climb_to_workspace_root(start: &Path) -> Option<PathBuf> {
    let mut current = Some(start);
    for _ in 0..8 {
        let dir = current?;
        let manifest = dir.join("Cargo.toml");
        if let Ok(text) = fs::read_to_string(&manifest) {
            if text.contains("[workspace]") || text.contains("[workspace ]") {
                return Some(dir.to_path_buf());
            }
        }
        current = dir.parent();
    }
    None
}

fn resolve_arg_path(cwd: &Path, p: PathBuf) -> PathBuf {
    if p.is_absolute() {
        p
    } else {
        cwd.join(p)
    }
}

fn canonicalize_or(p: PathBuf) -> PathBuf {
    // canonicalize fails if the dir doesn't exist yet; that's fine — fall back
    // to the raw path. The lane key only needs to be stable across calls, not
    // to point at an existing inode.
    p.canonicalize().unwrap_or(p)
}
