//! `cocl-chaos-harness`: Zero-dependency deterministic chaos simulation harness
//! for evaluating crash-recovery, idempotent side effects, fenced handoff leases,
//! and host-side gateway telemetry in multi-agent Rust runtimes.

pub mod clock;
pub mod faults;
pub mod invariants;
pub mod model;
pub mod runtimes;

use crate::faults::FaultSchedule;
use crate::invariants::{AggregateReport, SeedOutcome};
use crate::runtimes::RuntimeModel;

/// Runs a single deterministic seed against `runtime`.
pub fn run_seed<R: RuntimeModel>(runtime: &R, seed: u64) -> SeedOutcome {
    let schedule = FaultSchedule::generate(seed);
    runtime.run_schedule(&schedule)
}

/// Runs consecutive seeds `start_seed..start_seed + count` against `runtime`.
pub fn run_range<R: RuntimeModel>(runtime: &R, start_seed: u64, count: u64) -> AggregateReport {
    let mut report = AggregateReport::new(runtime.name());
    for seed in start_seed..start_seed.saturating_add(count) {
        let outcome = run_seed(runtime, seed);
        report.record(&outcome);
    }
    report
}
