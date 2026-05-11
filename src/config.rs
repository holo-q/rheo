//! `~/Workspace/Config/router/routes.toml` reader. Missing file → defaults
//! that match the Cut 2 design vision (25% rust.cpu reserve, 0.2 EMA alpha,
//! 5s/60s size-tier thresholds). The daemon is read-only against config so
//! the user retains full ownership of policy.
//!
//! Schema (v1):
//!
//! ```toml
//! [meta]
//! version = "1.0"
//!
//! [routes.cargo.quotas.rust_cpu]
//! total = 8                  # nproc
//! reserved_for_focus = 2     # 25% by default
//!
//! [routes.cargo.banding]
//! bulk_parents = ["spaceship-upgrade", "spaceship", "babeld"]
//!
//! [routes.cargo.estimate]
//! alpha = 0.2
//! small_threshold_ms = 5000
//! large_threshold_ms = 60000
//! ```
//!
//! Bands and `bulk_parents` are read by `cargo-shim` (it has the process
//! context); the daemon honors whatever band the JobSpec carries — so the
//! daemon's only consumer of this section is `rheo routes` (for display).

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize, Default)]
pub struct RouterConfig {
    #[serde(default)]
    pub meta: MetaConfig,
    /// Top-level table is `[routes.<name>]`. We flatten cargo onto a direct
    /// field for ergonomics; future routes (git/llm) join as siblings.
    #[serde(default, rename = "routes")]
    pub routes_section: RoutesSection,
    /// Convenience accessor populated from `routes_section.cargo` after load.
    /// Direct fields here keep call sites short (`cfg.cargo.estimate.alpha`).
    #[serde(skip)]
    pub cargo: CargoRouteConfig,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct MetaConfig {
    #[serde(default)]
    pub version: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct RoutesSection {
    #[serde(default)]
    pub cargo: CargoRouteConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CargoRouteConfig {
    /// Per-bucket quota config. Bucket key (e.g. `rust_cpu`) maps onto
    /// internal canonical name `rust.cpu` — the underscore form is friendlier
    /// in toml table names.
    #[serde(default)]
    pub quotas: HashMap<String, QuotaConfig>,
    /// Legacy/explicit fallback if `quotas.rust_cpu` is absent.
    #[serde(default)]
    pub cpu_total: Option<f64>,
    #[serde(default)]
    pub cpu_reserved_for_focus: Option<f64>,

    #[serde(default)]
    pub banding: BandingConfig,

    #[serde(default)]
    pub estimate: EstimateConfig,

    /// Hard cap on concurrent cargo grants across distinct target dirs. `None`
    /// = unbounded (lane locks alone gate concurrency).
    #[serde(default)]
    pub max_concurrent: Option<u32>,
    /// `CARGO_BUILD_JOBS` floor — enforced by the route's env_patch logic so
    /// a single rustc still has parallelism.
    #[serde(default)]
    pub jobs_floor: Option<u32>,
}

impl Default for CargoRouteConfig {
    fn default() -> Self {
        Self {
            quotas: HashMap::new(),
            cpu_total: None,
            cpu_reserved_for_focus: None,
            banding: BandingConfig::default(),
            estimate: EstimateConfig::default(),
            max_concurrent: None,
            jobs_floor: Some(2),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct QuotaConfig {
    pub total: f64,
    #[serde(default)]
    pub reserved_for_focus: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BandingConfig {
    /// Process-name patterns that demote a job to bulk if any ancestor PID's
    /// `/proc/<pid>/comm` matches. Read by `cargo-shim`, not the daemon.
    #[serde(default = "default_bulk_parents")]
    pub bulk_parents: Vec<String>,
}

impl Default for BandingConfig {
    fn default() -> Self {
        Self {
            bulk_parents: default_bulk_parents(),
        }
    }
}

fn default_bulk_parents() -> Vec<String> {
    vec![
        "spaceship-upgrade".to_owned(),
        "spaceship".to_owned(),
        "babeld".to_owned(),
    ]
}

#[derive(Debug, Clone, Deserialize)]
pub struct EstimateConfig {
    #[serde(default = "default_alpha")]
    pub alpha: f64,
    #[serde(default = "default_small")]
    pub small_threshold_ms: u64,
    #[serde(default = "default_large")]
    pub large_threshold_ms: u64,
}

impl Default for EstimateConfig {
    fn default() -> Self {
        Self {
            alpha: default_alpha(),
            small_threshold_ms: default_small(),
            large_threshold_ms: default_large(),
        }
    }
}

fn default_alpha() -> f64 { 0.2 }
fn default_small() -> u64 { 5_000 }
fn default_large() -> u64 { 60_000 }

impl RouterConfig {
    pub fn load_or_default(path: Option<&Path>) -> Self {
        let p = match path {
            Some(p) => p.to_path_buf(),
            None => Self::default_path(),
        };
        let mut cfg: RouterConfig = match std::fs::read_to_string(&p) {
            Ok(text) => match toml::from_str(&text) {
                Ok(cfg) => cfg,
                Err(error) => {
                    tracing::warn!(path = %p.display(), %error, "rheo: routes.toml unreadable, using defaults");
                    Self::default()
                }
            },
            Err(_) => Self::default(),
        };
        // Hoist routes_section.cargo onto the convenience field. This is the
        // single place where the toml shape's slight indirection becomes
        // ergonomic field access — keeping route handlers free of nested
        // path traversals.
        cfg.cargo = cfg.routes_section.cargo.clone();
        cfg
    }

    pub fn default_path() -> PathBuf {
        let home = std::env::var_os("HOME").unwrap_or_else(|| ".".into());
        PathBuf::from(home)
            .join("Workspace/Config/router/routes.toml")
    }
}
