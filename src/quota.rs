//! Token-bucket quota tracker with **band-aware reserve carve-out** (Cut 2's
//! punchline). A reserve slice is held back from `Bulk` admission so a 20-min
//! bulk build cannot starve a 10-sec focus check that arrives during the build.
//!
//! The rule:
//! - `Focus` may consume up to `capacity` (full pool, including the reserve).
//! - `Bulk`  may consume up to `capacity - reserved_for_focus`.
//!
//! We track focus and bulk usage separately so reserve enforcement is a pure
//! math check at try-reserve time. Buckets are auto-created on first reference
//! with sane defaults (`rust.cpu` defaults to nproc with 25% reserve).
//!
//! Per the design vision: this is THE fix for the "20-min build blocks 10s
//! check" pain. Without it, a single bulk job that takes the full pool will
//! park every focus job behind it for the whole duration. With it, focus jobs
//! always have headroom proportional to `reserved_for_focus`.

use std::collections::HashMap;

use rheo_protocol::Band;

#[derive(Debug, Clone)]
pub struct Bucket {
    pub capacity: f64,
    /// Slice held back from `Bulk` admission. Focus jobs ignore this — they
    /// can consume up to `capacity`. Default 25% of capacity for `rust.cpu`.
    pub reserved_for_focus: f64,
    pub in_use_focus: f64,
    pub in_use_bulk: f64,
}

impl Bucket {
    pub fn total_in_use(&self) -> f64 {
        self.in_use_focus + self.in_use_bulk
    }

    pub fn available_for(&self, band: Band) -> f64 {
        match band {
            // Focus sees the full pool; only constrained by total in-use.
            Band::Focus => (self.capacity - self.total_in_use()).max(0.0),
            // Bulk is fenced under the reserve line and the physical pool.
            // Both constraints matter: focus may consume the whole pool, so a
            // bulk-only cap would over-admit once focus is already in flight.
            Band::Bulk => {
                let bulk_cap = (self.capacity - self.reserved_for_focus).max(0.0);
                let total_avail = (self.capacity - self.total_in_use()).max(0.0);
                let bulk_avail = (bulk_cap - self.in_use_bulk).max(0.0);
                total_avail.min(bulk_avail)
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct QuotaTracker {
    buckets: HashMap<String, Bucket>,
}

impl QuotaTracker {
    /// Build with the default `rust.cpu` bucket: capacity = nproc, reserve =
    /// 25% (rounded). The 25% ratio matches the design doc's "8 cores → 2
    /// reserved" example. Override via `set_reserve` from config.
    pub fn new() -> Self {
        let mut buckets = HashMap::new();
        let cpus = std::thread::available_parallelism()
            .map(|n| n.get() as f64)
            .unwrap_or(4.0);
        let reserve = (cpus * 0.25).round().max(1.0);
        buckets.insert(
            "rust.cpu".to_owned(),
            Bucket {
                capacity: cpus,
                reserved_for_focus: reserve,
                in_use_focus: 0.0,
                in_use_bulk: 0.0,
            },
        );
        Self { buckets }
    }

    /// Set bucket capacity + reserve explicitly. Idempotent; preserves
    /// in-flight counters when called on a live bucket (config reload-safe).
    pub fn configure(&mut self, name: &str, capacity: f64, reserved_for_focus: f64) {
        let entry = self.buckets.entry(name.to_owned()).or_insert(Bucket {
            capacity,
            reserved_for_focus,
            in_use_focus: 0.0,
            in_use_bulk: 0.0,
        });
        entry.capacity = capacity;
        entry.reserved_for_focus = reserved_for_focus.min(capacity).max(0.0);
    }

    pub fn ensure(&mut self, name: &str, default_cap: f64) -> &mut Bucket {
        self.buckets.entry(name.to_owned()).or_insert(Bucket {
            capacity: default_cap,
            reserved_for_focus: 0.0,
            in_use_focus: 0.0,
            in_use_bulk: 0.0,
        })
    }

    /// Try to reserve `units` from `name` for `band`. Returns the actual amount
    /// reserved (clamped to band-specific availability). Zero means no room
    /// under the band's ceiling — caller parks the job in `Waiting`.
    pub fn try_reserve(&mut self, name: &str, units: f64, band: Band) -> f64 {
        let bucket = self.ensure(name, 1.0);
        let available = bucket.available_for(band);
        let granted = units.min(available);
        if granted > 0.0 {
            match band {
                Band::Focus => bucket.in_use_focus += granted,
                Band::Bulk => bucket.in_use_bulk += granted,
            }
        }
        granted
    }

    /// Reconstruct a known-live holder after daemon restart. This bypasses
    /// admission availability because the work is already running; the goal is
    /// to restore observed pressure, not decide whether it should have started.
    pub fn reserve_exact(&mut self, name: &str, units: f64, band: Band) {
        let bucket = self.ensure(name, units.max(1.0));
        match band {
            Band::Focus => bucket.in_use_focus += units,
            Band::Bulk => bucket.in_use_bulk += units,
        }
    }

    /// Release `units` of `name` previously held under `band`. Capped at zero
    /// to avoid negative drift if a Finish double-fires.
    pub fn release(&mut self, name: &str, units: f64, band: Band) {
        if let Some(bucket) = self.buckets.get_mut(name) {
            match band {
                Band::Focus => {
                    bucket.in_use_focus = (bucket.in_use_focus - units).max(0.0);
                }
                Band::Bulk => {
                    bucket.in_use_bulk = (bucket.in_use_bulk - units).max(0.0);
                }
            }
        }
    }

    pub fn snapshot(&self) -> HashMap<String, Bucket> {
        self.buckets.clone()
    }
}
