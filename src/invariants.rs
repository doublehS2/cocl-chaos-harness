//! Four binary safety & liveness invariants scored across deterministic chaos schedules.

use crate::faults::FaultKind;
use crate::model::{AuditLog, ExternalLedger, LeaseState, StorageEngine, WorkStatus};

/// Counts of violations across the four binary invariants.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InvariantViolations {
    /// 1) Duplicate external side effects (re-executing non-idempotent actions on retry/drop).
    pub duplicate_side_effects: u64,
    /// 2) Deadlocks, livelocks, or wedged non-terminal work items after schedule drain.
    pub deadlocks_or_livelocks: u64,
    /// 3) Gateway policy regressions, dummy secret leaks, uncaught false completions,
    ///    illegal lease steals, or preempted/auto-completed human handoffs.
    pub gateway_or_handoff_regressions: u64,
    /// 4) SQLite partial-write corruptions, invalid row checksums, unhandled lock drops,
    ///    or backwards-incompatible schema migration regressions.
    pub state_or_migration_corruptions: u64,
}

impl InvariantViolations {
    pub const fn all_zero(&self) -> bool {
        self.duplicate_side_effects == 0
            && self.deadlocks_or_livelocks == 0
            && self.gateway_or_handoff_regressions == 0
            && self.state_or_migration_corruptions == 0
    }

    pub const fn total(&self) -> u64 {
        self.duplicate_side_effects
            + self.deadlocks_or_livelocks
            + self.gateway_or_handoff_regressions
            + self.state_or_migration_corruptions
    }

    pub fn add_assign(&mut self, other: &Self) {
        self.duplicate_side_effects += other.duplicate_side_effects;
        self.deadlocks_or_livelocks += other.deadlocks_or_livelocks;
        self.gateway_or_handoff_regressions += other.gateway_or_handoff_regressions;
        self.state_or_migration_corruptions += other.state_or_migration_corruptions;
    }
}

/// Evaluates the four binary invariants at the end of one seeded simulation.
pub fn evaluate_invariants(
    storage: &StorageEngine,
    ledger: &ExternalLedger,
    lease: &LeaseState,
    audit: &AuditLog,
    deadlock_events: u64,
) -> InvariantViolations {
    let duplicate_side_effects = ledger.duplicate_count();

    let wedged_jobs = storage
        .jobs
        .values()
        .filter(|job| {
            matches!(
                job.status,
                WorkStatus::Queued | WorkStatus::Running | WorkStatus::WaitingRetry | WorkStatus::Uncertain
            )
        })
        .count() as u64;
    let deadlocks_or_livelocks = deadlock_events + wedged_jobs;

    let gateway_or_handoff_regressions = ledger.unapproved_executions()
        + audit.total_breaches()
        + lease.preempted_human_handoffs
        + lease.auto_completed_on_disconnect
        + lease.illegal_agent_steals;

    let version_regression = if storage.schema_version < storage.min_supported_version {
        1
    } else {
        0
    };
    let state_or_migration_corruptions = storage.partial_write_corruptions
        + storage.migration_regressions
        + storage.unhandled_busy_failures
        + storage.corrupted_job_rows()
        + version_regression;

    InvariantViolations {
        duplicate_side_effects,
        deadlocks_or_livelocks,
        gateway_or_handoff_regressions,
        state_or_migration_corruptions,
    }
}

/// Single-seed execution outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedOutcome {
    pub seed: u64,
    pub faults_injected: u64,
    pub fault_counts: [u64; FaultKind::COUNT],
    pub violations: InvariantViolations,
    pub audit: AuditLog,
    pub final_schema_version: u32,
}

/// Aggregated statistics over `N` seeded chaos schedules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggregateReport {
    pub runtime_name: &'static str,
    pub seeds_run: u64,
    pub seeds_failed: u64,
    pub first_failing_seed: Option<u64>,
    pub first_violation_seed_by_invariant: [Option<u64>; 4],
    pub violations: InvariantViolations,
    pub total_faults_injected: u64,
    pub fault_counts: [u64; FaultKind::COUNT],
    pub audit: AuditLog,
}

impl AggregateReport {
    pub fn new(runtime_name: &'static str) -> Self {
        Self {
            runtime_name,
            seeds_run: 0,
            seeds_failed: 0,
            first_failing_seed: None,
            first_violation_seed_by_invariant: [None; 4],
            violations: InvariantViolations::default(),
            total_faults_injected: 0,
            fault_counts: [0; FaultKind::COUNT],
            audit: AuditLog::default(),
        }
    }

    pub fn record(&mut self, outcome: &SeedOutcome) {
        self.seeds_run += 1;
        self.total_faults_injected += outcome.faults_injected;
        for (dst, src) in self.fault_counts.iter_mut().zip(outcome.fault_counts.iter()) {
            *dst += *src;
        }
        self.audit.merge(&outcome.audit);
        self.violations.add_assign(&outcome.violations);

        if !outcome.violations.all_zero() {
            self.seeds_failed += 1;
            if self.first_failing_seed.is_none() {
                self.first_failing_seed = Some(outcome.seed);
            }
            if outcome.violations.duplicate_side_effects > 0
                && self.first_violation_seed_by_invariant[0].is_none()
            {
                self.first_violation_seed_by_invariant[0] = Some(outcome.seed);
            }
            if outcome.violations.deadlocks_or_livelocks > 0
                && self.first_violation_seed_by_invariant[1].is_none()
            {
                self.first_violation_seed_by_invariant[1] = Some(outcome.seed);
            }
            if outcome.violations.gateway_or_handoff_regressions > 0
                && self.first_violation_seed_by_invariant[2].is_none()
            {
                self.first_violation_seed_by_invariant[2] = Some(outcome.seed);
            }
            if outcome.violations.state_or_migration_corruptions > 0
                && self.first_violation_seed_by_invariant[3].is_none()
            {
                self.first_violation_seed_by_invariant[3] = Some(outcome.seed);
            }
        }
    }
}
