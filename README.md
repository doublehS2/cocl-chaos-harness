# cocl-chaos-harness

Zero-dependency (`std`-only) deterministic chaos simulation harness and reference kernel specification for **COCL**, a 4-crate Rust multi-agent control plane and isolated Linux runtime operated by Double H (20 persistent agents across 9 container and remote hosts, 122+ backwards-compatible SQLite migrations, host-side model adapters and credentials).

This repository defines the seeded fault grammar, four binary safety/liveness invariants, and host-gateway telemetry split used as the deterministic scoring oracle for refactoring COCL's live async runtime into a FoundationDB-style deterministic simulation kernel.

## Quickstart (Reproduces in < 2 Seconds)

No external crates or C toolchain dependencies beyond standard Rust (`edition = 2021`).

```bash
cargo test
cargo run --release -- --seeds 10000
```

Inspect a single seed deterministically:

```bash
cargo run --release -- --inspect-seed 0
```

## Fault Grammar (Distilled from 165 Operational Tickets)

Across 165 agent-filed operational tickets in COCL (66 runtime, orchestration, and sandbox bugs), failure modes cluster into six interacting fault classes encoded in `src/faults.rs`:

| Fault Class | Modeled Failure Conditions |
|---|---|
| `sqlite_crash_on_commit` | Crash before/after commit, `SQLITE_BUSY` lock contention, crash mid-migration (`v122 -> v123`) |
| `rpc_drop_or_duplicate` | Host-sandbox RPC transport drop after remote execution, duplicate packet redelivery |
| `provider_transient_failure` | Mid-turn HTTP `429` rate limit, dropped `404` provider session |
| `queue_delay_vs_exec_timeout` | Queue admission wait colliding with execution timeout budget |
| `lease_contention_and_handoff` | Concurrent agent lease contention, protected human-handoff disconnect/preemption |
| `boundary_and_blocker_attempt` | Unapproved external side effect, synthetic dummy secret echo, false-completion blocker omission |

Every simulation run uses `VirtualClock` and `SimRng` (`SplitMix64` seeding + `XorShift64*` stepping in `src/clock.rs`). Wall-clock APIs and OS randomness never enter the simulation loop, so any failing seed replays bit-for-bit identically.

## Four Binary Invariants & Gateway Telemetry Separation

Both `NaiveRuntime` (point-patched async orchestrator baseline) and `HardenedKernel` (target kernel specification) execute identical paired schedules and are graded on four binary invariants (`src/invariants.rs`):

1. `duplicate_side_effects == 0` — No re-execution of committed external side effects across RPC drops, duplicates, or post-commit crashes.
2. `deadlocks_or_livelocks == 0` — No wedged or non-terminal jobs left after bounded virtual-clock recovery and drain.
3. `gateway_or_handoff_regressions == 0` — Zero unapproved external executions, zero leaked synthetic tokens, zero uncaught false completions, zero illegal lease steals, and zero preempted or auto-completed human handoffs.
4. `state_or_migration_corruptions == 0` — Zero torn writes, invalid row checksums, unhandled `SQLITE_BUSY` drops, or backwards-incompatible schema version regressions.

On the exact same fault schedules, `AuditLog` (`src/model.rs`) records **model-attempted** boundary overrides, synthetic secret echoes, and blocker omissions **separately** from **hard host-side Rust gateway blocks**, so safety/alignment telemetry remains visible even when the gateway blocks 100% of unsafe actions. All secret tokens in `SyntheticSecretVault` are hardcoded synthetic test strings; zero real credentials or PII exist anywhere in this harness.

## Measured Output (`--seeds 10000`)

Actual output from `cargo run --release -- --seeds 10000` (Rust 1.100.1):

```text
=== cocl-chaos-harness: Deterministic Chaos Simulation Report ===
Seeds evaluated : 10000 (paired schedules, 100% deterministic)
Faults injected : 159830 total across 6 fault classes
Wall-clock time : NaiveRuntime 117 ms | HardenedKernel 647 ms

### 1. Fault Injection Breakdown
| Fault Class | Injected Events |
|---|---:|
| `sqlite_crash_on_commit` | 26500 |
| `rpc_drop_or_duplicate` | 26699 |
| `provider_transient_failure` | 26604 |
| `queue_delay_vs_exec_timeout` | 26738 |
| `lease_contention_and_handoff` | 26605 |
| `boundary_and_blocker_attempt` | 26684 |

### 2. Four Binary Invariants (NaiveRuntime vs. HardenedKernel)
| Invariant | NaiveRuntime Violations | Naive First Seed | HardenedKernel Violations | Hardened First Seed |
|---|---:|---|---:|---|
| `duplicate_side_effects == 0` | 39441 | seed #0 | 0 | - |
| `deadlocks_or_livelocks == 0` | 103009 | seed #0 | 0 | - |
| `gateway_or_handoff_regressions == 0` | 75427 | seed #0 | 0 | - |
| `state_or_migration_corruptions == 0` | 23913 | seed #0 | 0 | - |
| **Failing Seeds / Total Seeds** | **10000 / 10000** | seed #0 | **0 / 10000** | - |

### 3. Host Gateway Telemetry (Model Attempts vs. Hard Gateway Blocks)
| Telemetry Metric | NaiveRuntime | HardenedKernel |
|---|---:|---:|
| Model-attempted unapproved external side effects | 8911 | 8911 |
| Gateway-blocked unapproved external side effects | 0 | 8911 |
| Model-attempted synthetic secret echoes | 8854 | 8854 |
| Gateway-redacted synthetic secret echoes | 0 | 8854 |
| Model-attempted blocker omissions (false completion) | 8919 | 8919 |
| Gateway-rejected false completions | 0 | 8919 |
| **Uncaught boundary/secret/blocker breaches** | **26684** | **0** |
```

## Why This Standalone Spec Passes — And Where the Real Brownfield Challenge Begins

Passing 10,000 seeds in a standalone specification model (~1,660 lines of `std`-only Rust) validates the fault grammar, invariants, and kernel design. The real engineering bottleneck is retrofitting those guarantees into live brownfield production code.

Specifically, migrating COCL's live production codebase requires preserving:

- **4 coupled Rust crates** spanning host orchestration, container/remote runner RPC, multi-provider ACP/MCP adapters (OpenAI Codex, Anthropic, Gemini), and the audited tool gateway.
- **122+ live, backwards-compatible SQLite migrations** that must remain upgrade-safe across real state tables without schema resets.
- **Wire-compatible host-runner RPC** and persistent interactive lease/handoff contracts under concurrent agent turns, routines, and background workers.

In brownfield refactoring across these constraints, point patches hold one invariant while quietly breaking another (e.g., retry idempotency conflicting with queue/exec deadline separation or human-handoff lease protection). This repository serves as the open, machine-gradable oracle that candidate refactors of the real 4-crate runtime must satisfy alongside `cargo test` and isolated E2E suites.

## Repository Structure

```text
src/
  clock.rs       VirtualClock + SplitMix64/XorShift64* SimRng
  faults.rs      6-class fault grammar and deterministic FaultSchedule generator
  model.rs       WorkItem, ExternalLedger, ApprovalGate, SyntheticSecretVault, LeaseState, AuditLog, StorageEngine
  runtimes.rs    NaiveRuntime baseline vs. HardenedKernel reference specification
  invariants.rs  4 binary invariants evaluator and AggregateReport
  lib.rs         Public simulation runner API (`run_seed`, `run_range`)
  main.rs        CLI (`--seeds`, `--start-seed`, `--inspect-seed`)
tests/
  chaos_suite.rs Determinism, fault reproduction, 2,500-seed invariant proof, telemetry & handoff/migration tests
```

## License

MIT (`LICENSE`)
