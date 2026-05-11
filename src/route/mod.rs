//! Route registry. Compiled-in only — no plugin system in v1.
//!
//! When a `JobSpec` arrives, the daemon dispatches by `spec.route` to the
//! matching `RouteImpl`. The trait is intentionally tiny: classify (lane +
//! claims, or `None` for bypass), default band, and `apply_grant_env` so the
//! route can stamp its env patch in.

pub mod cargo;
pub mod i_route;

pub use i_route::{Classification, RouteImpl};

use rheo_protocol::Route;

pub fn dispatch(route: Route) -> &'static dyn RouteImpl {
    match route {
        Route::Cargo => &cargo::CargoRoute,
    }
}
