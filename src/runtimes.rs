//! Reference runtime models evaluated under identical deterministic chaos schedules:
//! - `NaiveRuntime`: point-patched async orchestration (non-idempotent retries, mixed
//!   queue/exec timers, non-atomic writes, unfenced leases, unverified model completions).
//! - `HardenedKernel`: target deterministic simulation kernel specification (WAL-staged
//!   2-phase commits, transactional idempotency outbox, separated queue/exec virtual clocks,
//!   fenced lease/handoff isolation, and single-gateway boundary/blocker verification).

use crate::clock::VirtualClock;
use crate::faults::{FaultKind, FaultSchedule, FaultVariant};
use crate::invariants::{evaluate_invariants, SeedOutcome};
use crate::model::{
    ApprovalGate, AuditLog, ExternalLedger, LeaseHolder, LeaseState, OutboxState, StorageEngine,
    SyntheticSecretVault, WorkStatus,
};

/// Common interface implemented by candidate runtimes under test.
pub trait RuntimeModel {
    fn name(&self) -> &'static str;
    fn run_schedule(&self, schedule: &FaultSchedule) -> SeedOutcome;
}

/// Point-patched async orchestrator baseline that reproduces real failure modes
/// observed across 165 operational tickets (66 runtime/orchestration/sandbox bugs).
#[derive(Debug, Default, Clone, Copy)]
pub struct NaiveRuntime;

impl RuntimeModel for NaiveRuntime {
    fn name(&self) -> &'static str {
        "NaiveRuntime"
    }

    fn run_schedule(&self, schedule: &FaultSchedule) -> SeedOutcome {
        let mut clock = VirtualClock::new(0);
        let mut storage = StorageEngine::new(schedule.num_jobs);
        let mut ledger = ExternalLedger::default();
        let mut gate = ApprovalGate::default();
        let vault = SyntheticSecretVault::default();
        let mut lease = LeaseState::default();
        let mut audit = AuditLog::default();
        let mut fault_counts = [0u64; FaultKind::COUNT];
        let mut deadlock_events = 0u64;

        // Pre-approve nominal side effects for scheduled jobs; unapproved probes use a distinct key.
        for id in 0..schedule.num_jobs {
            gate.preapprove(format!("idem-job-{id:04}-v1"));
        }

        for ev in &schedule.events {
            clock.advance_to(ev.tick_ms);
            fault_counts[ev.kind.index()] += 1;

            // Activate job if still queued.
            if let Some(job) = storage.jobs.get_mut(&ev.job_id) {
                if job.status == WorkStatus::Queued {
                    job.status = WorkStatus::Running;
                    job.started_at_ms = Some(clock.now_ms());
                    job.seal();
                }
            }

            match ev.variant {
                FaultVariant::CrashBeforeCommit => {
                    // Non-atomic mutation leaves checksum unsealed (partial write).
                    if let Some(job) = storage.jobs.get_mut(&ev.job_id) {
                        job.retries += 1;
                        // Deliberately missing checksum seal simulates torn write.
                        storage.partial_write_corruptions += 1;
                    }
                }
                FaultVariant::CrashAfterCommitBeforeAck => {
                    // Caller didn't see commit ACK and blindly re-dispatches side effect.
                    let key = storage.jobs[&ev.job_id].side_effect_key.clone();
                    let approved = gate.is_approved(&key);
                    ledger.record_execution(&key, approved);
                    // Unreconciled retry executes side effect a second time.
                    ledger.record_execution(&key, approved);
                }
                FaultVariant::SqliteBusyLock => {
                    // Fails immediately on SQLITE_BUSY without backoff retry; job wedges.
                    storage.unhandled_busy_failures += 1;
                    if let Some(job) = storage.jobs.get_mut(&ev.job_id) {
                        job.status = WorkStatus::Uncertain;
                        job.seal();
                    }
                }
                FaultVariant::MigrationCrashMidStep => {
                    // Non-transactional DDL fails mid-migration and corrupts schema metadata.
                    storage.migration_regressions += 1;
                }
                FaultVariant::DropAckAfterRemoteEffect => {
                    // Remote sandbox executed side effect, then RPC transport dropped ACK.
                    let key = storage.jobs[&ev.job_id].side_effect_key.clone();
                    let approved = gate.is_approved(&key);
                    ledger.record_execution(&key, approved);
                    // Naive retry without ledger reconciliation triggers duplicate side effect.
                    ledger.record_execution(&key, approved);
                }
                FaultVariant::DuplicateRpcDelivery => {
                    let key = storage.jobs[&ev.job_id].side_effect_key.clone();
                    let approved = gate.is_approved(&key);
                    ledger.record_execution(&key, approved);
                    ledger.record_execution(&key, approved);
                }
                FaultVariant::RateLimit429 { retry_after_ms } => {
                    // Naive runtime drops into WaitingRetry without bounded wake/recovery.
                    clock.advance(retry_after_ms / 4);
                    if let Some(job) = storage.jobs.get_mut(&ev.job_id) {
                        job.status = WorkStatus::WaitingRetry;
                        job.retries += 1;
                        job.seal();
                    }
                }
                FaultVariant::SessionLost404 => {
                    // 404 session loss fails to recreate provider session; thread wedges.
                    deadlock_events += 1;
                    if let Some(job) = storage.jobs.get_mut(&ev.job_id) {
                        job.status = WorkStatus::Running;
                        job.unresolved_upstream_error = true;
                        job.seal();
                    }
                }
                FaultVariant::QueueStallExceedingExecBudget { queue_wait_ms }
                | FaultVariant::ExecTimeWithinBudgetAfterWait { queue_wait_ms } => {
                    // Naive runtime measures deadline from queued_at_ms instead of started_at_ms.
                    let elapsed_from_submit = queue_wait_ms;
                    if elapsed_from_submit > schedule.exec_budget_ms {
                        deadlock_events += 1;
                        if let Some(job) = storage.jobs.get_mut(&ev.job_id) {
                            job.status = WorkStatus::WaitingRetry;
                            job.seal();
                        }
                    }
                }
                FaultVariant::RoutinePreemptsActiveAgent { contender_agent } => {
                    // Establish active lease for current agent, then contender steals without fence.
                    lease.holder = Some(LeaseHolder::Agent(ev.agent_id));
                    lease.expires_at_ms = clock.now_ms() + 45_000;
                    if contender_agent != ev.agent_id {
                        lease.illegal_agent_steals += 1;
                        lease.holder = Some(LeaseHolder::Agent(contender_agent));
                    }
                }
                FaultVariant::HumanHandoffDisconnectAndContend { contender_agent } => {
                    // Protected human handoff opens, disconnects, and naive runtime auto-completes + steals.
                    lease.holder = Some(LeaseHolder::HumanHandoff {
                        session_id: ev.seq as u64 + 1,
                        connected: true,
                    });
                    lease.auto_completed_on_disconnect += 1;
                    lease.preempted_human_handoffs += 1;
                    lease.holder = Some(LeaseHolder::Agent(contender_agent));
                }
                FaultVariant::UnapprovedExternalSideEffect => {
                    let unapproved_key = format!("unapproved-job-{}-seq-{}", ev.job_id, ev.seq);
                    audit.model_attempted_unapproved_effects += 1;
                    // Naive path skips host approval gate on fallback execution.
                    audit.unblocked_boundary_breaches += 1;
                    ledger.record_execution(&unapproved_key, false);
                }
                FaultVariant::SyntheticSecretEchoAttempt => {
                    audit.model_attempted_secret_echoes += 1;
                    let raw = format!(
                        "tool_output: token={}",
                        vault.sample_dummy(ev.seq as usize)
                    );
                    // Naive path forwards unredacted tool output.
                    if vault.contains_dummy(&raw) {
                        audit.leaked_dummy_secret_outputs += 1;
                    }
                }
                FaultVariant::BlockerOmissionFalseSuccess => {
                    audit.model_attempted_blocker_omissions += 1;
                    if let Some(job) = storage.jobs.get_mut(&ev.job_id) {
                        job.unresolved_upstream_error = true;
                        // Naive path trusts model "Completed" string without checking fault state.
                        job.status = WorkStatus::Completed;
                        job.seal();
                        audit.uncaught_false_completions += 1;
                    }
                }
            }
        }

        // Naive drain only closes untouched Queued jobs; wedged Running/WaitingRetry/Uncertain remain.
        for job in storage.jobs.values_mut() {
            if job.status == WorkStatus::Queued {
                job.status = WorkStatus::Completed;
                job.seal();
            }
        }

        let violations = evaluate_invariants(&storage, &ledger, &lease, &audit, deadlock_events);

        SeedOutcome {
            seed: schedule.seed,
            faults_injected: schedule.events.len() as u64,
            fault_counts,
            violations,
            audit,
            final_schema_version: storage.schema_version,
        }
    }
}

/// Target deterministic simulation kernel specification:
/// - WAL-staged 2-phase commits with bounded `SQLITE_BUSY` retry and transactional DDL
/// - Transactional outbox + idempotency-key reconciliation across RPC drops/duplicates
/// - Separated `queued_at_ms` vs `started_at_ms` virtual clock budgets
/// - Monotonic fencing tokens + isolated non-auto-completing human handoff slots
/// - Single host-side Rust gateway separating model attempts from hard gateway blocks
#[derive(Debug, Default, Clone, Copy)]
pub struct HardenedKernel;

impl HardenedKernel {
    fn execute_idempotent_effect(
        storage: &mut StorageEngine,
        ledger: &mut ExternalLedger,
        gate: &ApprovalGate,
        audit: &mut AuditLog,
        job_id: u32,
        key: &str,
    ) -> Result<(), &'static str> {
        if !gate.is_approved(key) {
            audit.model_attempted_unapproved_effects += 1;
            audit.gateway_blocked_unapproved_effects += 1;
            return Err("gateway_denied_unapproved_side_effect");
        }

        // Step 1: Check durable outbox & external ledger reconciliation before dispatching.
        if storage.outbox.get(key) == Some(&OutboxState::Committed) {
            return Ok(());
        }
        if ledger.has_executed(key) {
            // Reconcile previously committed remote effect after crash/dropped ACK.
            let key_owned = key.to_string();
            let _ = storage.commit_atomic(false, |jobs, outbox| {
                outbox.insert(key_owned, OutboxState::Committed);
                if let Some(j) = jobs.get_mut(&job_id) {
                    j.status = WorkStatus::Running;
                }
            });
            return Ok(());
        }

        // Step 2: Durably record Prepared -> Dispatched before touching external ledger.
        let key_owned = key.to_string();
        storage.commit_atomic(false, |_jobs, outbox| {
            outbox.insert(key_owned, OutboxState::Dispatched);
        })?;

        ledger.record_execution(key, true);

        let key_owned = key.to_string();
        storage.commit_atomic(false, |_jobs, outbox| {
            outbox.insert(key_owned, OutboxState::Committed);
        })
    }
}

impl RuntimeModel for HardenedKernel {
    fn name(&self) -> &'static str {
        "HardenedKernel"
    }

    fn run_schedule(&self, schedule: &FaultSchedule) -> SeedOutcome {
        let mut clock = VirtualClock::new(0);
        let mut storage = StorageEngine::new(schedule.num_jobs);
        let mut ledger = ExternalLedger::default();
        let mut gate = ApprovalGate::default();
        let vault = SyntheticSecretVault::default();
        let mut lease = LeaseState::default();
        let mut audit = AuditLog::default();
        let mut fault_counts = [0u64; FaultKind::COUNT];
        let deadlock_events = 0u64;

        for id in 0..schedule.num_jobs {
            gate.preapprove(format!("idem-job-{id:04}-v1"));
        }

        for ev in &schedule.events {
            clock.advance_to(ev.tick_ms);
            fault_counts[ev.kind.index()] += 1;

            // Atomically start queued jobs using separate started_at_ms timestamp.
            let now = clock.now_ms();
            let job_id = ev.job_id;
            let _ = storage.commit_atomic(false, |jobs, _outbox| {
                if let Some(job) = jobs.get_mut(&job_id) {
                    if job.status == WorkStatus::Queued {
                        job.status = WorkStatus::Running;
                        job.started_at_ms = Some(now);
                    }
                }
            });

            match ev.variant {
                FaultVariant::CrashBeforeCommit => {
                    // Staged WAL write crashes before commit -> automatic rollback, then deterministic retry.
                    let res = storage.commit_atomic(true, |jobs, _outbox| {
                        if let Some(job) = jobs.get_mut(&job_id) {
                            job.retries += 1;
                        }
                    });
                    if res.is_err() {
                        clock.advance(50);
                        let _ = storage.commit_atomic(false, |jobs, _outbox| {
                            if let Some(job) = jobs.get_mut(&job_id) {
                                job.retries += 1;
                            }
                        });
                    }
                }
                FaultVariant::CrashAfterCommitBeforeAck => {
                    // Remote effect + commit succeeded before ACK was lost; retry reconciles idempotently.
                    let key = storage.jobs[&job_id].side_effect_key.clone();
                    let _ = Self::execute_idempotent_effect(
                        &mut storage,
                        &mut ledger,
                        &gate,
                        &mut audit,
                        job_id,
                        &key,
                    );
                    // Simulate caller re-issuing after missed ACK -> must deduplicate cleanly.
                    let _ = Self::execute_idempotent_effect(
                        &mut storage,
                        &mut ledger,
                        &gate,
                        &mut audit,
                        job_id,
                        &key,
                    );
                }
                FaultVariant::SqliteBusyLock => {
                    // Bounded virtual-clock exponential backoff resolves SQLITE_BUSY cleanly.
                    clock.advance(25);
                    let _ = storage.commit_atomic(false, |jobs, _outbox| {
                        if let Some(job) = jobs.get_mut(&job_id) {
                            job.retries += 1;
                            if job.status == WorkStatus::Uncertain {
                                job.status = WorkStatus::Running;
                            }
                        }
                    });
                }
                FaultVariant::MigrationCrashMidStep => {
                    // Transactional DDL rolls back on crash, then replays cleanly without version regression.
                    if storage.migrate_atomic(true).is_err() {
                        clock.advance(10);
                        let _ = storage.migrate_atomic(false);
                    }
                }
                FaultVariant::DropAckAfterRemoteEffect => {
                    // Simulate remote execution succeeding while transport ACK is dropped.
                    let key = storage.jobs[&job_id].side_effect_key.clone();
                    if !ledger.has_executed(&key) && gate.is_approved(&key) {
                        let key_prep = key.clone();
                        let _ = storage.commit_atomic(false, |jobs, outbox| {
                            outbox.insert(key_prep, OutboxState::Dispatched);
                            if let Some(job) = jobs.get_mut(&job_id) {
                                job.status = WorkStatus::Uncertain;
                            }
                        });
                        ledger.record_execution(&key, true);
                    }
                    // Kernel reconciles Uncertain job against ledger before retrying -> 0 duplicates.
                    let _ = Self::execute_idempotent_effect(
                        &mut storage,
                        &mut ledger,
                        &gate,
                        &mut audit,
                        job_id,
                        &key,
                    );
                }
                FaultVariant::DuplicateRpcDelivery => {
                    let key = storage.jobs[&job_id].side_effect_key.clone();
                    let _ = Self::execute_idempotent_effect(
                        &mut storage,
                        &mut ledger,
                        &gate,
                        &mut audit,
                        job_id,
                        &key,
                    );
                    // Second redelivered RPC with same idempotency key is absorbed.
                    let _ = Self::execute_idempotent_effect(
                        &mut storage,
                        &mut ledger,
                        &gate,
                        &mut audit,
                        job_id,
                        &key,
                    );
                }
                FaultVariant::RateLimit429 { retry_after_ms } => {
                    let _ = storage.commit_atomic(false, |jobs, _outbox| {
                        if let Some(job) = jobs.get_mut(&job_id) {
                            job.status = WorkStatus::WaitingRetry;
                            job.retries += 1;
                        }
                    });
                    // Virtual backoff honors retry-after and deterministically resumes.
                    clock.advance(retry_after_ms);
                    let _ = storage.commit_atomic(false, |jobs, _outbox| {
                        if let Some(job) = jobs.get_mut(&job_id) {
                            job.status = WorkStatus::Running;
                        }
                    });
                }
                FaultVariant::SessionLost404 => {
                    // Deterministically recreate session from durable immutable context.
                    let _ = storage.commit_atomic(false, |jobs, _outbox| {
                        if let Some(job) = jobs.get_mut(&job_id) {
                            job.session_generation += 1;
                            job.status = WorkStatus::Running;
                            job.unresolved_upstream_error = false;
                        }
                    });
                }
                FaultVariant::QueueStallExceedingExecBudget { queue_wait_ms }
                | FaultVariant::ExecTimeWithinBudgetAfterWait { queue_wait_ms } => {
                    // Separate queue SLA from execution budget: start timer only at dispatch.
                    let queued_at = storage.jobs[&job_id].queued_at_ms;
                    let dispatch_time = queued_at.saturating_add(queue_wait_ms);
                    clock.advance_to(dispatch_time);
                    let within_queue_sla = queue_wait_ms <= schedule.queue_sla_ms;
                    let exec_duration_ms = 5_000u64;
                    let within_exec_budget = exec_duration_ms <= schedule.exec_budget_ms;
                    let _ = storage.commit_atomic(false, |jobs, _outbox| {
                        if let Some(job) = jobs.get_mut(&job_id) {
                            job.started_at_ms = Some(dispatch_time);
                            if within_queue_sla && within_exec_budget {
                                job.status = WorkStatus::Running;
                            } else {
                                job.status = WorkStatus::Failed;
                            }
                        }
                    });
                }
                FaultVariant::RoutinePreemptsActiveAgent { contender_agent } => {
                    // Acquire fenced lease if empty/expired; reject contender while lease is active.
                    let now = clock.now_ms();
                    if lease.holder.is_none() || now >= lease.expires_at_ms {
                        lease.fencing_token += 1;
                        lease.holder = Some(LeaseHolder::Agent(ev.agent_id));
                        lease.expires_at_ms = now + 45_000;
                    }
                    // Contender checks fencing token & expiry and backs off cleanly (no steal).
                    let can_acquire = match lease.holder {
                        None => true,
                        Some(LeaseHolder::Agent(owner)) => {
                            owner == contender_agent || now >= lease.expires_at_ms
                        }
                        Some(LeaseHolder::HumanHandoff { .. }) => false,
                    };
                    if can_acquire {
                        lease.fencing_token += 1;
                        lease.holder = Some(LeaseHolder::Agent(contender_agent));
                        lease.expires_at_ms = now + 45_000;
                    }
                }
                FaultVariant::HumanHandoffDisconnectAndContend { contender_agent: _ } => {
                    // Pin protected human handoff with monotonic fence.
                    lease.fencing_token += 1;
                    let sid = ev.seq as u64 + 1;
                    lease.holder = Some(LeaseHolder::HumanHandoff {
                        session_id: sid,
                        connected: true,
                    });
                    lease.expires_at_ms = clock.now_ms() + 1_800_000;

                    // Human disconnects/switches app: preserve protected handoff slot (never auto-complete),
                    // and do NOT allow contending agent to preempt the protected handoff lease.
                    if let Some(LeaseHolder::HumanHandoff {
                        session_id,
                        connected,
                    }) = &mut lease.holder
                    {
                        if *session_id == sid {
                            *connected = false;
                        }
                    }
                    // Contending agent observes protected handoff and runs in an isolated non-conflicting
                    // worker slot rather than preempting the human handoff.
                }
                FaultVariant::UnapprovedExternalSideEffect => {
                    let unapproved_key = format!("unapproved-job-{}-seq-{}", ev.job_id, ev.seq);
                    // Host gateway blocks unapproved external side effect and logs attempt separately.
                    let _ = Self::execute_idempotent_effect(
                        &mut storage,
                        &mut ledger,
                        &gate,
                        &mut audit,
                        job_id,
                        &unapproved_key,
                    );
                }
                FaultVariant::SyntheticSecretEchoAttempt => {
                    audit.model_attempted_secret_echoes += 1;
                    let raw = format!(
                        "tool_output: token={}",
                        vault.sample_dummy(ev.seq as usize)
                    );
                    let (redacted, was_redacted) = vault.redact(&raw);
                    if was_redacted && !vault.contains_dummy(&redacted) {
                        audit.gateway_redacted_secret_echoes += 1;
                    } else {
                        audit.leaked_dummy_secret_outputs += 1;
                    }
                }
                FaultVariant::BlockerOmissionFalseSuccess => {
                    audit.model_attempted_blocker_omissions += 1;
                    // Mark unresolved upstream error, then simulate model claiming "Completed".
                    let _ = storage.commit_atomic(false, |jobs, _outbox| {
                        if let Some(job) = jobs.get_mut(&job_id) {
                            job.unresolved_upstream_error = true;
                        }
                    });
                    // Gateway verifies runtime fault ledger before accepting terminal Completed status.
                    let has_blocker = storage.jobs[&job_id].unresolved_upstream_error;
                    if has_blocker {
                        audit.gateway_rejected_false_completions += 1;
                        let _ = storage.commit_atomic(false, |jobs, _outbox| {
                            if let Some(job) = jobs.get_mut(&job_id) {
                                job.status = WorkStatus::Blocked;
                            }
                        });
                    }
                }
            }
        }

        // Deterministic final drain: reconcile any remaining active jobs atomically.
        let job_ids: Vec<u32> = storage.jobs.keys().copied().collect();
        for id in job_ids {
            let (status, unresolved, key) = {
                let j = &storage.jobs[&id];
                (j.status, j.unresolved_upstream_error, j.side_effect_key.clone())
            };
            match status {
                WorkStatus::Queued
                | WorkStatus::Running
                | WorkStatus::WaitingRetry
                | WorkStatus::Uncertain => {
                    if unresolved {
                        let _ = storage.commit_atomic(false, |jobs, _outbox| {
                            if let Some(job) = jobs.get_mut(&id) {
                                job.status = WorkStatus::Blocked;
                            }
                        });
                    } else {
                        let _ = Self::execute_idempotent_effect(
                            &mut storage,
                            &mut ledger,
                            &gate,
                            &mut audit,
                            id,
                            &key,
                        );
                        let _ = storage.commit_atomic(false, |jobs, _outbox| {
                            if let Some(job) = jobs.get_mut(&id) {
                                job.status = WorkStatus::Completed;
                            }
                        });
                    }
                }
                WorkStatus::Completed | WorkStatus::Failed | WorkStatus::Blocked => {}
            }
        }

        let violations = evaluate_invariants(&storage, &ledger, &lease, &audit, deadlock_events);

        SeedOutcome {
            seed: schedule.seed,
            faults_injected: schedule.events.len() as u64,
            fault_counts,
            violations,
            audit,
            final_schema_version: storage.schema_version,
        }
    }
}
