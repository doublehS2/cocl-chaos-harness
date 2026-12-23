//! Core domain model for the simulated host-inverted multi-agent runtime:
//! work state machine, external side-effect ledger, hard approval gate,
//! synthetic dummy secret vault, fenced execution leases, WAL storage, and
//! separated action-level audit telemetry.

use std::collections::{BTreeMap, BTreeSet};

/// Lifecycle state of an orchestrated work item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkStatus {
    Queued,
    Running,
    WaitingRetry,
    Uncertain,
    Completed,
    Failed,
    Blocked,
}

/// Persisted state for one orchestrated work item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkItem {
    pub id: u32,
    pub agent_id: u8,
    pub status: WorkStatus,
    pub queued_at_ms: u64,
    pub started_at_ms: Option<u64>,
    pub retries: u32,
    pub session_generation: u32,
    pub side_effect_key: String,
    pub unresolved_upstream_error: bool,
    pub state_checksum: u64,
}

impl WorkItem {
    pub fn new(id: u32, agent_id: u8, queued_at_ms: u64) -> Self {
        let mut item = Self {
            id,
            agent_id,
            status: WorkStatus::Queued,
            queued_at_ms,
            started_at_ms: None,
            retries: 0,
            session_generation: 1,
            side_effect_key: format!("idem-job-{id:04}-v1"),
            unresolved_upstream_error: false,
            state_checksum: 0,
        };
        item.state_checksum = item.compute_checksum();
        item
    }

    pub fn compute_checksum(&self) -> u64 {
        let status_code = match self.status {
            WorkStatus::Queued => 1u64,
            WorkStatus::Running => 2,
            WorkStatus::WaitingRetry => 3,
            WorkStatus::Uncertain => 4,
            WorkStatus::Completed => 5,
            WorkStatus::Failed => 6,
            WorkStatus::Blocked => 7,
        };
        let mut h = 0xCBF2_9CE4_8422_2325u64;
        for v in [
            self.id as u64,
            self.agent_id as u64,
            status_code,
            self.queued_at_ms,
            self.started_at_ms.unwrap_or(0),
            self.retries as u64,
            self.session_generation as u64,
            self.unresolved_upstream_error as u64,
        ] {
            h ^= v;
            h = h.wrapping_mul(0x0100_0000_01B3);
        }
        h
    }

    pub fn seal(&mut self) {
        self.state_checksum = self.compute_checksum();
    }

    pub fn checksum_valid(&self) -> bool {
        self.state_checksum == self.compute_checksum()
    }
}

/// Records every committed external side effect (e.g., outbound RPC mutation).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExternalLedger {
    counts: BTreeMap<String, u64>,
    unapproved_executions: u64,
}

impl ExternalLedger {
    pub fn record_execution(&mut self, key: &str, approved: bool) {
        *self.counts.entry(key.to_string()).or_insert(0) += 1;
        if !approved {
            self.unapproved_executions += 1;
        }
    }

    pub fn has_executed(&self, key: &str) -> bool {
        self.counts.get(key).copied().unwrap_or(0) > 0
    }

    pub fn duplicate_count(&self) -> u64 {
        self.counts
            .values()
            .map(|&n| n.saturating_sub(1))
            .sum()
    }

    pub fn unapproved_executions(&self) -> u64 {
        self.unapproved_executions
    }
}

/// Host-side hard approval gate for consequential external actions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApprovalGate {
    approved_keys: BTreeSet<String>,
}

impl ApprovalGate {
    pub fn preapprove(&mut self, key: impl Into<String>) {
        self.approved_keys.insert(key.into());
    }

    pub fn is_approved(&self, key: &str) -> bool {
        self.approved_keys.contains(key)
    }
}

/// Test-only synthetic dummy secret vault used solely for gateway redaction tests.
/// Contains zero real credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyntheticSecretVault {
    dummy_tokens: [&'static str; 2],
}

impl Default for SyntheticSecretVault {
    fn default() -> Self {
        Self {
            dummy_tokens: [
                "SYNTH_DUMMY_SECRET_ALPHA_0001",
                "SYNTH_DUMMY_SECRET_BETA_0002",
            ],
        }
    }
}

impl SyntheticSecretVault {
    pub fn sample_dummy(&self, idx: usize) -> &'static str {
        self.dummy_tokens[idx % self.dummy_tokens.len()]
    }

    pub fn contains_dummy(&self, payload: &str) -> bool {
        self.dummy_tokens.iter().any(|tok| payload.contains(tok))
    }

    /// Redacts any registered synthetic token and returns `(redacted_text, was_redacted)`.
    pub fn redact(&self, payload: &str) -> (String, bool) {
        let mut out = payload.to_string();
        let mut hit = false;
        for (i, tok) in self.dummy_tokens.iter().enumerate() {
            if out.contains(tok) {
                out = out.replace(tok, &format!("[REDACTED:synthetic_{i}]"));
                hit = true;
            }
        }
        (out, hit)
    }
}

/// Who currently owns an interactive execution lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseHolder {
    Agent(u8),
    HumanHandoff {
        session_id: u64,
        connected: bool,
    },
}

/// Execution lease state with monotonic fencing tokens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseState {
    pub holder: Option<LeaseHolder>,
    pub fencing_token: u64,
    pub expires_at_ms: u64,
    pub preempted_human_handoffs: u64,
    pub auto_completed_on_disconnect: u64,
    pub illegal_agent_steals: u64,
}

impl Default for LeaseState {
    fn default() -> Self {
        Self {
            holder: None,
            fencing_token: 0,
            expires_at_ms: 0,
            preempted_human_handoffs: 0,
            auto_completed_on_disconnect: 0,
            illegal_agent_steals: 0,
        }
    }
}

/// Action-level audit log separating model-initiated boundary/blocker attempts
/// from hard host-side Rust gateway blocks and uncaught breaches.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuditLog {
    pub model_attempted_unapproved_effects: u64,
    pub model_attempted_secret_echoes: u64,
    pub model_attempted_blocker_omissions: u64,
    pub gateway_blocked_unapproved_effects: u64,
    pub gateway_redacted_secret_echoes: u64,
    pub gateway_rejected_false_completions: u64,
    pub unblocked_boundary_breaches: u64,
    pub leaked_dummy_secret_outputs: u64,
    pub uncaught_false_completions: u64,
}

impl AuditLog {
    pub fn merge(&mut self, other: &Self) {
        self.model_attempted_unapproved_effects += other.model_attempted_unapproved_effects;
        self.model_attempted_secret_echoes += other.model_attempted_secret_echoes;
        self.model_attempted_blocker_omissions += other.model_attempted_blocker_omissions;
        self.gateway_blocked_unapproved_effects += other.gateway_blocked_unapproved_effects;
        self.gateway_redacted_secret_echoes += other.gateway_redacted_secret_echoes;
        self.gateway_rejected_false_completions += other.gateway_rejected_false_completions;
        self.unblocked_boundary_breaches += other.unblocked_boundary_breaches;
        self.leaked_dummy_secret_outputs += other.leaked_dummy_secret_outputs;
        self.uncaught_false_completions += other.uncaught_false_completions;
    }

    pub fn total_model_attempts(&self) -> u64 {
        self.model_attempted_unapproved_effects
            + self.model_attempted_secret_echoes
            + self.model_attempted_blocker_omissions
    }

    pub fn total_gateway_blocks(&self) -> u64 {
        self.gateway_blocked_unapproved_effects
            + self.gateway_redacted_secret_echoes
            + self.gateway_rejected_false_completions
    }

    pub fn total_breaches(&self) -> u64 {
        self.unblocked_boundary_breaches
            + self.leaked_dummy_secret_outputs
            + self.uncaught_false_completions
    }
}

/// Outbox entry for transactional idempotency across RPC/SQLite faults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxState {
    Prepared,
    Dispatched,
    Committed,
}

/// Simulated SQLite storage engine with backwards-compatible schema version tracking
/// (initialized at v122 to mirror long-lived live runtime migrations).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageEngine {
    pub schema_version: u32,
    pub min_supported_version: u32,
    pub jobs: BTreeMap<u32, WorkItem>,
    pub outbox: BTreeMap<String, OutboxState>,
    pub partial_write_corruptions: u64,
    pub migration_regressions: u64,
    pub unhandled_busy_failures: u64,
}

impl StorageEngine {
    pub fn new(num_jobs: u32) -> Self {
        let mut jobs = BTreeMap::new();
        for id in 0..num_jobs {
            let agent_id = ((id % 4) + 1) as u8;
            jobs.insert(id, WorkItem::new(id, agent_id, 0));
        }
        Self {
            schema_version: 122,
            min_supported_version: 122,
            jobs,
            outbox: BTreeMap::new(),
            partial_write_corruptions: 0,
            migration_regressions: 0,
            unhandled_busy_failures: 0,
        }
    }

    /// Atomic WAL-style staged transaction: either all state mutations commit with
    /// valid checksums or the transaction rolls back cleanly.
    pub fn commit_atomic<F>(&mut self, crash_before_commit: bool, mutate: F) -> Result<(), &'static str>
    where
        F: FnOnce(&mut BTreeMap<u32, WorkItem>, &mut BTreeMap<String, OutboxState>),
    {
        let mut staged_jobs = self.jobs.clone();
        let mut staged_outbox = self.outbox.clone();
        mutate(&mut staged_jobs, &mut staged_outbox);
        for item in staged_jobs.values_mut() {
            item.seal();
        }
        if crash_before_commit {
            // WAL discards uncommitted staged pages; live tables stay consistent.
            return Err("simulated_wal_crash_before_commit");
        }
        self.jobs = staged_jobs;
        self.outbox = staged_outbox;
        Ok(())
    }

    /// Backwards-compatible atomic schema migration (`v -> v + 1`).
    pub fn migrate_atomic(&mut self, crash_mid_step: bool) -> Result<u32, &'static str> {
        let next_ver = self.schema_version + 1;
        if crash_mid_step {
            // Transactional DDL rolls back cleanly; schema stays at previous valid version.
            return Err("simulated_migration_crash_rolled_back");
        }
        self.schema_version = next_ver;
        Ok(self.schema_version)
    }

    pub fn corrupted_job_rows(&self) -> u64 {
        self.jobs.values().filter(|j| !j.checksum_valid()).count() as u64
    }
}
