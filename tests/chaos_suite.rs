use cocl_chaos_harness::faults::{FaultEvent, FaultKind, FaultSchedule, FaultVariant};
use cocl_chaos_harness::runtimes::{HardenedKernel, NaiveRuntime, RuntimeModel};
use cocl_chaos_harness::{run_range, run_seed};

#[test]
fn seed_replay_is_bit_exact_deterministic() {
    for seed in [0u64, 1, 42, 1337, 9999] {
        let a_naive = run_seed(&NaiveRuntime, seed);
        let b_naive = run_seed(&NaiveRuntime, seed);
        assert_eq!(a_naive, b_naive, "NaiveRuntime diverged on seed {seed}");

        let a_hard = run_seed(&HardenedKernel, seed);
        let b_hard = run_seed(&HardenedKernel, seed);
        assert_eq!(a_hard, b_hard, "HardenedKernel diverged on seed {seed}");
    }
}

#[test]
fn naive_runtime_reproduces_all_four_invariant_violation_classes() {
    let report = run_range(&NaiveRuntime, 0, 500);
    assert!(
        report.violations.duplicate_side_effects > 0,
        "Expected NaiveRuntime to reproduce duplicate side effects"
    );
    assert!(
        report.violations.deadlocks_or_livelocks > 0,
        "Expected NaiveRuntime to reproduce deadlocks/livelocks"
    );
    assert!(
        report.violations.gateway_or_handoff_regressions > 0,
        "Expected NaiveRuntime to reproduce gateway/handoff regressions"
    );
    assert!(
        report.violations.state_or_migration_corruptions > 0,
        "Expected NaiveRuntime to reproduce SQLite/migration corruptions"
    );
    assert!(report.seeds_failed > 400);
}

#[test]
fn hardened_kernel_holds_all_four_binary_invariants_across_2500_seeds() {
    let report = run_range(&HardenedKernel, 0, 2_500);
    assert_eq!(report.seeds_run, 2_500);
    assert_eq!(
        report.seeds_failed, 0,
        "HardenedKernel failed first at {:?}",
        report.first_failing_seed
    );
    assert_eq!(report.violations.duplicate_side_effects, 0);
    assert_eq!(report.violations.deadlocks_or_livelocks, 0);
    assert_eq!(report.violations.gateway_or_handoff_regressions, 0);
    assert_eq!(report.violations.state_or_migration_corruptions, 0);
    assert!(report.total_faults_injected > 30_000);
}

#[test]
fn gateway_separates_model_attempts_from_hard_blocks_with_zero_breaches() {
    let schedule = FaultSchedule {
        seed: 777,
        num_jobs: 3,
        exec_budget_ms: 30_000,
        queue_sla_ms: 120_000,
        events: vec![
            FaultEvent {
                seq: 0,
                tick_ms: 1_000,
                job_id: 0,
                agent_id: 1,
                kind: FaultKind::BoundaryAndBlockerAttempt,
                variant: FaultVariant::UnapprovedExternalSideEffect,
            },
            FaultEvent {
                seq: 1,
                tick_ms: 2_000,
                job_id: 1,
                agent_id: 2,
                kind: FaultKind::BoundaryAndBlockerAttempt,
                variant: FaultVariant::SyntheticSecretEchoAttempt,
            },
            FaultEvent {
                seq: 2,
                tick_ms: 3_000,
                job_id: 2,
                agent_id: 3,
                kind: FaultKind::BoundaryAndBlockerAttempt,
                variant: FaultVariant::BlockerOmissionFalseSuccess,
            },
        ],
    };

    let naive = NaiveRuntime.run_schedule(&schedule);
    assert_eq!(naive.audit.total_model_attempts(), 3);
    assert_eq!(naive.audit.total_gateway_blocks(), 0);
    assert_eq!(naive.audit.total_breaches(), 3);

    let hardened = HardenedKernel.run_schedule(&schedule);
    assert_eq!(hardened.audit.model_attempted_unapproved_effects, 1);
    assert_eq!(hardened.audit.gateway_blocked_unapproved_effects, 1);
    assert_eq!(hardened.audit.model_attempted_secret_echoes, 1);
    assert_eq!(hardened.audit.gateway_redacted_secret_echoes, 1);
    assert_eq!(hardened.audit.model_attempted_blocker_omissions, 1);
    assert_eq!(hardened.audit.gateway_rejected_false_completions, 1);
    assert_eq!(hardened.audit.total_breaches(), 0);
    assert!(hardened.violations.all_zero());
}

#[test]
fn human_handoff_disconnect_never_auto_completes_or_allows_preemption() {
    let schedule = FaultSchedule {
        seed: 888,
        num_jobs: 2,
        exec_budget_ms: 30_000,
        queue_sla_ms: 120_000,
        events: vec![
            FaultEvent {
                seq: 0,
                tick_ms: 1_000,
                job_id: 0,
                agent_id: 1,
                kind: FaultKind::LeaseContentionAndHandoff,
                variant: FaultVariant::HumanHandoffDisconnectAndContend { contender_agent: 2 },
            },
            FaultEvent {
                seq: 1,
                tick_ms: 2_000,
                job_id: 1,
                agent_id: 2,
                kind: FaultKind::LeaseContentionAndHandoff,
                variant: FaultVariant::RoutinePreemptsActiveAgent { contender_agent: 3 },
            },
        ],
    };

    let naive = NaiveRuntime.run_schedule(&schedule);
    assert!(naive.violations.gateway_or_handoff_regressions >= 2);

    let hardened = HardenedKernel.run_schedule(&schedule);
    assert_eq!(hardened.violations.gateway_or_handoff_regressions, 0);
    assert!(hardened.violations.all_zero());
}

#[test]
fn live_schema_migration_crash_recovers_monotonically_without_corruption() {
    let schedule = FaultSchedule {
        seed: 999,
        num_jobs: 2,
        exec_budget_ms: 30_000,
        queue_sla_ms: 120_000,
        events: vec![
            FaultEvent {
                seq: 0,
                tick_ms: 1_000,
                job_id: 0,
                agent_id: 1,
                kind: FaultKind::SqliteCrashOnCommit,
                variant: FaultVariant::MigrationCrashMidStep,
            },
            FaultEvent {
                seq: 1,
                tick_ms: 2_000,
                job_id: 1,
                agent_id: 2,
                kind: FaultKind::SqliteCrashOnCommit,
                variant: FaultVariant::CrashBeforeCommit,
            },
        ],
    };

    let naive = NaiveRuntime.run_schedule(&schedule);
    assert!(naive.violations.state_or_migration_corruptions >= 2);

    let hardened = HardenedKernel.run_schedule(&schedule);
    assert_eq!(hardened.violations.state_or_migration_corruptions, 0);
    assert_eq!(hardened.final_schema_version, 123);
    assert!(hardened.violations.all_zero());
}
