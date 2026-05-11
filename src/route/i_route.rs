//! Route trait. Holoq Python convention is `IFoo` for protocols → in Rust we
//! follow Rust idiom (`RouteImpl`, no `I` prefix). The file name keeps the
//! `i_` prefix only as a navigational hint that this is the contract module.

use std::collections::HashMap;

use rheo_protocol::{Band, Claim, JobSpec, Quota};

use crate::admission::AdmissionContext;

/// Result of `RouteImpl::classify`. `None` from the impl signals "bypass" —
/// the daemon answers Submit with an immediate Grant containing no claims and
/// no env patch (Tier 0 metadata commands like `cargo --version`).
pub struct Classification {
    pub claims: Vec<Claim>,
    pub quotas: Vec<Quota>,
    pub band: Band,
}

pub trait RouteImpl: Sync + Send {
    /// Classify a JobSpec into lane claims + quota requests. `None` =
    /// admission bypass; the daemon mints a no-op grant. Errors are reported
    /// as `Response::Error` to the client.
    fn classify(&self, spec: &JobSpec) -> anyhow::Result<Option<Classification>>;

    /// Final env patch baked into the grant. Called after admission has
    /// accepted the job, so the route can read live counters (e.g. how many
    /// cargos are currently active to derive `CARGO_BUILD_JOBS`).
    fn env_patch(&self, spec: &JobSpec, ctx: &AdmissionContext) -> HashMap<String, String>;

    /// Return the canonical EMA key for a spec (route-specific shape, e.g.
    /// cargo's `target_root|op_class|profile`). `None` = don't update EMA on
    /// finish (bypass commands and routes that don't care about size). Cut 2
    /// uses this to feed `update_ema` in the store after a successful Finish.
    fn estimate_key(&self, _spec: &JobSpec) -> Option<String> {
        None
    }
}
