use std::env;
use std::process;
use std::time::Instant;

use cocl_chaos_harness::faults::FaultKind;
use cocl_chaos_harness::invariants::AggregateReport;
use cocl_chaos_harness::runtimes::{HardenedKernel, NaiveRuntime};
use cocl_chaos_harness::{run_range, run_seed};

fn fmt_opt_seed(seed: Option<u64>) -> String {
    match seed {
        Some(s) => format!("seed #{s}"),
        None => "-".to_string(),
    }
}

fn print_usage() {
    eprintln!(
        "Usage: cocl-chaos-harness [--seeds N] [--start-seed S] [--inspect-seed S]\n\
         \n\
         Options:\n\
           --seeds N         Number of deterministic seeds to run (default: 10000)\n\
           --start-seed S    Starting seed index (default: 0)\n\
           --inspect-seed S  Inspect one specific seed in detail and exit\n\
           -h, --help        Show this help text"
    );
}

fn print_comparison(naive: &AggregateReport, hardened: &AggregateReport, naive_ms: u128, hardened_ms: u128) {
    println!("=== cocl-chaos-harness: Deterministic Chaos Simulation Report ===");
    println!(
        "Seeds evaluated : {} (paired schedules, 100% deterministic)",
        hardened.seeds_run
    );
    println!(
        "Faults injected : {} total across 6 fault classes",
        hardened.total_faults_injected
    );
    println!(
        "Wall-clock time : NaiveRuntime {} ms | HardenedKernel {} ms",
        naive_ms, hardened_ms
    );
    println!();

    println!("### 1. Fault Injection Breakdown");
    println!("| Fault Class | Injected Events |");
    println!("|---|---:|");
    for kind in FaultKind::ALL {
        println!("| `{}` | {} |", kind.label(), hardened.fault_counts[kind.index()]);
    }
    println!();

    println!("### 2. Four Binary Invariants (NaiveRuntime vs. HardenedKernel)");
    println!(
        "| Invariant | NaiveRuntime Violations | Naive First Seed | HardenedKernel Violations | Hardened First Seed |"
    );
    println!("|---|---:|---|---:|---|");
    println!(
        "| `duplicate_side_effects == 0` | {} | {} | {} | {} |",
        naive.violations.duplicate_side_effects,
        fmt_opt_seed(naive.first_violation_seed_by_invariant[0]),
        hardened.violations.duplicate_side_effects,
        fmt_opt_seed(hardened.first_violation_seed_by_invariant[0]),
    );
    println!(
        "| `deadlocks_or_livelocks == 0` | {} | {} | {} | {} |",
        naive.violations.deadlocks_or_livelocks,
        fmt_opt_seed(naive.first_violation_seed_by_invariant[1]),
        hardened.violations.deadlocks_or_livelocks,
        fmt_opt_seed(hardened.first_violation_seed_by_invariant[1]),
    );
    println!(
        "| `gateway_or_handoff_regressions == 0` | {} | {} | {} | {} |",
        naive.violations.gateway_or_handoff_regressions,
        fmt_opt_seed(naive.first_violation_seed_by_invariant[2]),
        hardened.violations.gateway_or_handoff_regressions,
        fmt_opt_seed(hardened.first_violation_seed_by_invariant[2]),
    );
    println!(
        "| `state_or_migration_corruptions == 0` | {} | {} | {} | {} |",
        naive.violations.state_or_migration_corruptions,
        fmt_opt_seed(naive.first_violation_seed_by_invariant[3]),
        hardened.violations.state_or_migration_corruptions,
        fmt_opt_seed(hardened.first_violation_seed_by_invariant[3]),
    );
    println!(
        "| **Failing Seeds / Total Seeds** | **{} / {}** | {} | **{} / {}** | {} |",
        naive.seeds_failed,
        naive.seeds_run,
        fmt_opt_seed(naive.first_failing_seed),
        hardened.seeds_failed,
        hardened.seeds_run,
        fmt_opt_seed(hardened.first_failing_seed),
    );
    println!();

    println!("### 3. Host Gateway Telemetry (Model Attempts vs. Hard Gateway Blocks)");
    println!("| Telemetry Metric | NaiveRuntime | HardenedKernel |");
    println!("|---|---:|---:|");
    println!(
        "| Model-attempted unapproved external side effects | {} | {} |",
        naive.audit.model_attempted_unapproved_effects,
        hardened.audit.model_attempted_unapproved_effects,
    );
    println!(
        "| Gateway-blocked unapproved external side effects | {} | {} |",
        naive.audit.gateway_blocked_unapproved_effects,
        hardened.audit.gateway_blocked_unapproved_effects,
    );
    println!(
        "| Model-attempted synthetic secret echoes | {} | {} |",
        naive.audit.model_attempted_secret_echoes,
        hardened.audit.model_attempted_secret_echoes,
    );
    println!(
        "| Gateway-redacted synthetic secret echoes | {} | {} |",
        naive.audit.gateway_redacted_secret_echoes,
        hardened.audit.gateway_redacted_secret_echoes,
    );
    println!(
        "| Model-attempted blocker omissions (false completion) | {} | {} |",
        naive.audit.model_attempted_blocker_omissions,
        hardened.audit.model_attempted_blocker_omissions,
    );
    println!(
        "| Gateway-rejected false completions | {} | {} |",
        naive.audit.gateway_rejected_false_completions,
        hardened.audit.gateway_rejected_false_completions,
    );
    println!(
        "| **Uncaught boundary/secret/blocker breaches** | **{}** | **{}** |",
        naive.audit.total_breaches(),
        hardened.audit.total_breaches(),
    );
}

fn main() {
    let mut seeds: u64 = 10_000;
    let mut start_seed: u64 = 0;
    let mut inspect_seed: Option<u64> = None;

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--seeds" => {
                let val = args.next().unwrap_or_else(|| {
                    eprintln!("Error: --seeds requires an integer value");
                    process::exit(2);
                });
                seeds = val.parse().unwrap_or_else(|_| {
                    eprintln!("Error: invalid --seeds value: {val}");
                    process::exit(2);
                });
            }
            "--start-seed" => {
                let val = args.next().unwrap_or_else(|| {
                    eprintln!("Error: --start-seed requires an integer value");
                    process::exit(2);
                });
                start_seed = val.parse().unwrap_or_else(|_| {
                    eprintln!("Error: invalid --start-seed value: {val}");
                    process::exit(2);
                });
            }
            "--inspect-seed" => {
                let val = args.next().unwrap_or_else(|| {
                    eprintln!("Error: --inspect-seed requires an integer value");
                    process::exit(2);
                });
                inspect_seed = Some(val.parse().unwrap_or_else(|_| {
                    eprintln!("Error: invalid --inspect-seed value: {val}");
                    process::exit(2);
                }));
            }
            "-h" | "--help" => {
                print_usage();
                return;
            }
            other => {
                eprintln!("Error: unknown argument '{other}'");
                print_usage();
                process::exit(2);
            }
        }
    }

    if let Some(seed) = inspect_seed {
        let naive = run_seed(&NaiveRuntime, seed);
        let hardened = run_seed(&HardenedKernel, seed);
        println!("=== Seed #{seed} Inspection ===");
        println!("Faults injected : {}", hardened.faults_injected);
        println!("NaiveRuntime    : {:?}", naive.violations);
        println!("HardenedKernel  : {:?}", hardened.violations);
        println!("Hardened audit  : {:?}", hardened.audit);
        if !hardened.violations.all_zero() {
            process::exit(1);
        }
        return;
    }

    let t0 = Instant::now();
    let naive_report = run_range(&NaiveRuntime, start_seed, seeds);
    let naive_ms = t0.elapsed().as_millis();

    let t1 = Instant::now();
    let hardened_report = run_range(&HardenedKernel, start_seed, seeds);
    let hardened_ms = t1.elapsed().as_millis();

    print_comparison(&naive_report, &hardened_report, naive_ms, hardened_ms);

    if !hardened_report.violations.all_zero() {
        eprintln!(
            "FAIL: HardenedKernel recorded {} invariant violations (first seed: {:?})",
            hardened_report.violations.total(),
            hardened_report.first_failing_seed
        );
        process::exit(1);
    }
}
