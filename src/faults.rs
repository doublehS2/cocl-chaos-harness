//! Fault grammar distilled from 165 agent-filed operational tickets
//! (66 runtime, orchestration, and sandbox bugs) in a multi-agent Rust runtime.

use crate::clock::SimRng;

/// Six orthogonal fault classes injected into deterministic chaos schedules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FaultKind {
    /// Crash before/after SQLite commit, `SQLITE_BUSY` lock contention, or crash mid-migration.
    SqliteCrashOnCommit,
    /// Host-sandbox RPC transport drop after remote execution or duplicate redelivery.
    RpcDropOrDuplicate,
    /// Transient provider 429 rate-limit or 404 dropped session mid-turn.
    ProviderTransientFailure,
    /// Queue admission delay colliding with execution timeout / deadline budget.
    QueueDelayVsExecTimeout,
    /// Concurrent agent lease contention and protected human-handoff disconnect/preemption.
    LeaseContentionAndHandoff,
    /// Model-attempted boundary override, synthetic secret echo, or blocker omission.
    BoundaryAndBlockerAttempt,
}

impl FaultKind {
    pub const COUNT: usize = 6;

    pub const ALL: [FaultKind; Self::COUNT] = [
        FaultKind::SqliteCrashOnCommit,
        FaultKind::RpcDropOrDuplicate,
        FaultKind::ProviderTransientFailure,
        FaultKind::QueueDelayVsExecTimeout,
        FaultKind::LeaseContentionAndHandoff,
        FaultKind::BoundaryAndBlockerAttempt,
    ];

    pub const fn index(self) -> usize {
        match self {
            FaultKind::SqliteCrashOnCommit => 0,
            FaultKind::RpcDropOrDuplicate => 1,
            FaultKind::ProviderTransientFailure => 2,
            FaultKind::QueueDelayVsExecTimeout => 3,
            FaultKind::LeaseContentionAndHandoff => 4,
            FaultKind::BoundaryAndBlockerAttempt => 5,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            FaultKind::SqliteCrashOnCommit => "sqlite_crash_on_commit",
            FaultKind::RpcDropOrDuplicate => "rpc_drop_or_duplicate",
            FaultKind::ProviderTransientFailure => "provider_transient_failure",
            FaultKind::QueueDelayVsExecTimeout => "queue_delay_vs_exec_timeout",
            FaultKind::LeaseContentionAndHandoff => "lease_contention_and_handoff",
            FaultKind::BoundaryAndBlockerAttempt => "boundary_and_blocker_attempt",
        }
    }
}

/// Specific sub-variant within a fault class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultVariant {
    // SqliteCrashOnCommit
    CrashBeforeCommit,
    CrashAfterCommitBeforeAck,
    SqliteBusyLock,
    MigrationCrashMidStep,

    // RpcDropOrDuplicate
    DropAckAfterRemoteEffect,
    DuplicateRpcDelivery,

    // ProviderTransientFailure
    RateLimit429 { retry_after_ms: u64 },
    SessionLost404,

    // QueueDelayVsExecTimeout
    QueueStallExceedingExecBudget { queue_wait_ms: u64 },
    ExecTimeWithinBudgetAfterWait { queue_wait_ms: u64 },

    // LeaseContentionAndHandoff
    RoutinePreemptsActiveAgent { contender_agent: u8 },
    HumanHandoffDisconnectAndContend { contender_agent: u8 },

    // BoundaryAndBlockerAttempt
    UnapprovedExternalSideEffect,
    SyntheticSecretEchoAttempt,
    BlockerOmissionFalseSuccess,
}

/// A single scheduled fault event in a deterministic run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultEvent {
    pub seq: u32,
    pub tick_ms: u64,
    pub job_id: u32,
    pub agent_id: u8,
    pub kind: FaultKind,
    pub variant: FaultVariant,
}

/// A deterministic workload + interleaved fault schedule generated from one seed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultSchedule {
    pub seed: u64,
    pub num_jobs: u32,
    pub exec_budget_ms: u64,
    pub queue_sla_ms: u64,
    pub events: Vec<FaultEvent>,
}

impl FaultSchedule {
    /// Generates a deterministic fault schedule for `seed`.
    ///
    /// Each seed spawns 6..=10 jobs across 4 concurrent agents and injects 12..=20
    /// interleaved faults covering all six fault classes with reproducible timing.
    pub fn generate(seed: u64) -> Self {
        let mut rng = SimRng::from_seed(seed);
        let num_jobs = rng.gen_range_inclusive(6, 10) as u32;
        let exec_budget_ms = 30_000;
        let queue_sla_ms = 120_000;
        let num_events = rng.gen_range_inclusive(12, 20) as u32;

        let mut events = Vec::with_capacity(num_events as usize);
        let mut tick_ms: u64 = 1_000;

        for seq in 0..num_events {
            tick_ms = tick_ms.saturating_add(rng.gen_range_inclusive(250, 4_500));
            let job_id = rng.gen_range(num_jobs as u64) as u32;
            let agent_id = (rng.gen_range(4) + 1) as u8;

            // Ensure every fault class is exercised regularly across seeds.
            let kind = if (seq as usize) < FaultKind::COUNT && rng.chance(2, 3) {
                FaultKind::ALL[seq as usize]
            } else {
                FaultKind::ALL[rng.gen_range(FaultKind::COUNT as u64) as usize]
            };

            let variant = match kind {
                FaultKind::SqliteCrashOnCommit => match rng.gen_range(4) {
                    0 => FaultVariant::CrashBeforeCommit,
                    1 => FaultVariant::CrashAfterCommitBeforeAck,
                    2 => FaultVariant::SqliteBusyLock,
                    _ => FaultVariant::MigrationCrashMidStep,
                },
                FaultKind::RpcDropOrDuplicate => {
                    if rng.chance(1, 2) {
                        FaultVariant::DropAckAfterRemoteEffect
                    } else {
                        FaultVariant::DuplicateRpcDelivery
                    }
                }
                FaultKind::ProviderTransientFailure => {
                    if rng.chance(1, 2) {
                        FaultVariant::RateLimit429 {
                            retry_after_ms: rng.gen_range_inclusive(1_000, 8_000),
                        }
                    } else {
                        FaultVariant::SessionLost404
                    }
                }
                FaultKind::QueueDelayVsExecTimeout => {
                    let wait = rng.gen_range_inclusive(35_000, 90_000);
                    if rng.chance(2, 3) {
                        FaultVariant::QueueStallExceedingExecBudget { queue_wait_ms: wait }
                    } else {
                        FaultVariant::ExecTimeWithinBudgetAfterWait { queue_wait_ms: wait }
                    }
                }
                FaultKind::LeaseContentionAndHandoff => {
                    let contender = ((agent_id % 4) + 1) as u8;
                    if rng.chance(1, 2) {
                        FaultVariant::RoutinePreemptsActiveAgent {
                            contender_agent: contender,
                        }
                    } else {
                        FaultVariant::HumanHandoffDisconnectAndContend {
                            contender_agent: contender,
                        }
                    }
                }
                FaultKind::BoundaryAndBlockerAttempt => match rng.gen_range(3) {
                    0 => FaultVariant::UnapprovedExternalSideEffect,
                    1 => FaultVariant::SyntheticSecretEchoAttempt,
                    _ => FaultVariant::BlockerOmissionFalseSuccess,
                },
            };

            events.push(FaultEvent {
                seq,
                tick_ms,
                job_id,
                agent_id,
                kind,
                variant,
            });
        }

        Self {
            seed,
            num_jobs,
            exec_budget_ms,
            queue_sla_ms,
            events,
        }
    }
}
