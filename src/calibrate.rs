//! Codex cache-window calibrator (docs/cache-calibrator.md; owner design
//! option B, 2026-12-09).
//!
//! Codex records no prompt-cache TTL, so instead of a fixed 270 s window the
//! orchestrator's window is learned per provider and model from what the
//! Codex rollout shows after each wake: the next request's cached share of
//! the previous prompt. Hits climb the window linearly, misses cut it, two
//! misses inside an hour freeze climbing for an hour. Claude is not
//! calibrated: its transcript states the TTL (`cache.rs`).
//!
//! Mating parts: `keepalive.rs` (`plan_call` asks [`plan_codex`] for the
//! window; a full, quiet call ends with [`record_wake`]), the Codex rollout
//! writer and its readers here (`rollout_usages`) and in
//! `usage::session_burn` (`codex_transcripts`, `record_time`), the shared
//! ledger `<state root>/cache-calibration.json` (one locked read-modify-write
//! per call, `Store::update_ledger`), and `vigil calibrate` in `main.rs`.
//!
//! Safety rule (brief "most important"): a wrong classification must never
//! make the window grow. Anything vigil cannot vouch for (compaction, model
//! switch, restart, partial reuse, host suspend, a request during the wait, a
//! gap longer than the wait, an unknown model) is ignored, and a hit only
//! climbs when the wake actually blocked for the current window.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::cache::CacheNote;
use crate::clock::Timestamp;
use crate::store::Store;

/// The shared ledger, under the state root.
pub const LEDGER_FILE: &str = "cache-calibration.json";

/// One provider's calibration rule. Bounds live in [`RULES`] so another
/// provider is one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rule {
    /// A model with no state starts here.
    pub start_s: u64,
    /// Each counted hit at the current window adds this.
    pub step_s: u64,
    /// A miss multiplies the window by this percentage.
    pub shrink_percent: u64,
    pub min_s: u64,
    pub max_s: u64,
    /// Two misses this close together start an incident pause.
    pub incident_s: u64,
    /// How long an incident pause stops climbing.
    pub pause_s: u64,
}

/// CLAIM(calibrate-rule): Codex starts at 330 s, +20 s per hit, x0.6 per
/// miss, within 180..=900 s; two misses within an hour freeze climbing for an
/// hour [owner option B 2026-12-09; calibrate_tests::the_codex_rule_is_the_owner_s_option_b].
pub const RULES: &[(&str, Rule)] = &[("codex", Rule { start_s: 330, step_s: 20, shrink_percent: 60, min_s: 180, max_s: 900, incident_s: 3600, pause_s: 3600 })];

pub fn rule(provider: &str) -> Option<Rule> {
    todo!()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Hit,
    Miss,
}

/// What vigil has learned for one provider and model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelState {
    pub window_s: u64,
    pub hits: u64,
    pub misses: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_miss_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_until: Option<Timestamp>,
}

impl ModelState {
    pub fn new(rule: &Rule) -> ModelState {
        todo!()
    }

    pub fn paused(&self, at: Timestamp) -> bool {
        todo!()
    }

    /// Apply one classified wake that blocked for `probe_s`, observed at
    /// `at`. Returns whether it counted.
    pub fn apply(&mut self, rule: &Rule, outcome: Outcome, probe_s: u64, at: Timestamp) -> bool {
        todo!()
    }
}

/// One model request's usage as a Codex rollout records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Usage {
    pub at: Timestamp,
    pub input: u64,
    pub cached: u64,
    /// The newest `turn_context` model before it in what was read.
    pub model: Option<String>,
    /// `session_meta` records seen before it.
    pub restarts: u32,
    /// `compacted` records seen before it.
    pub compactions: u32,
}

/// The `token_count` usages of rollout bytes, oldest first.
pub fn rollout_usages(bytes: &[u8]) -> Vec<Usage> {
    todo!()
}

/// The model of the newest `turn_context` in rollout bytes.
pub fn rollout_model(bytes: &[u8]) -> Option<String> {
    todo!()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Hit,
    Miss,
    Ignored(&'static str),
}

/// Hit, miss or ignored, for the request `next` that followed `prev`.
pub fn classify(prev: &Usage, next: &Usage) -> Verdict {
    todo!()
}

/// A full, quiet keepalive wait, kept until the next request shows whether
/// the cache survived it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wake {
    pub rollout: PathBuf,
    pub started_at: Timestamp,
    pub ended_at: Timestamp,
    /// The window the call blocked for.
    pub interval_s: u64,
    /// Wall time and monotonic time agreed: the host did not sleep.
    pub awake: bool,
}

/// Whether a wait of `monotonic` from `started_at` to `ended_at` (wall) ran
/// with the host awake.
pub fn awake(started_at: Timestamp, ended_at: Timestamp, monotonic: Duration) -> bool {
    todo!()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    Counted { model: String, outcome: Outcome, probe_s: u64, at: Timestamp },
    Ignored(&'static str),
    NotYet,
}

/// Judge `wake` against the rollout `usages` read at `now`.
pub fn resolve(wake: &Wake, usages: &[Usage], now: Timestamp) -> Resolution {
    todo!()
}

/// The ledger file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ledger {
    /// `<provider>/<model>` -> state.
    #[serde(default)]
    pub models: BTreeMap<String, ModelState>,
    /// Codex thread id -> its last model and pending wake.
    #[serde(default)]
    pub threads: BTreeMap<String, ThreadState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadState {
    pub seen_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<Wake>,
}

/// The envelope's `cache.calibration`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CalibrationNote {
    Learned { model: String, window_s: u64, hits: u64, misses: u64, paused: bool, ceiling_s: u64 },
    Fallback { fallback: String },
}

/// The window ceiling Codex's own tool timeout allows, from the text of its
/// `config.toml`.
pub fn codex_tool_ceiling(config_text: Option<&str>) -> u64 {
    todo!()
}

/// What a call needs to record its wake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probe {
    pub thread: String,
    pub rollout: PathBuf,
}

/// The window of a Codex orchestrator call, and the probe that records its
/// wake (`None` on a fallback).
pub fn plan_codex(store: &Store, thread: Option<&str>, sessions_dir: Option<&Path>, now: Timestamp) -> (CacheNote, Option<Probe>) {
    todo!()
}

/// Remember a full, quiet wait of the probe's session (best effort).
pub fn record_wake(store: &Store, probe: &Probe, wake: Wake, now: Timestamp) {
    todo!()
}

/// The ledger as it is now (bounded, unlocked read; empty when missing or foreign).
pub fn read_ledger(store: &Store) -> Ledger {
    todo!()
}

/// Forget the learned state of `model` (`<provider>/<model>` or a bare model
/// name), or of every model. Returns how many were removed.
pub fn reset(store: &Store, model: Option<&str>) -> std::io::Result<usize> {
    todo!()
}

/// What a backfill did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Backfill {
    pub rollouts: usize,
    pub hits: u64,
    pub misses: u64,
    /// Models seeded.
    pub seeded: Vec<String>,
    /// Models that already had state and were left alone.
    pub kept: Vec<String>,
}

/// Seed models that have no state from every Codex rollout under
/// `sessions_dir`, with the same classification.
pub fn backfill(store: &Store, sessions_dir: &Path, now: Timestamp) -> std::io::Result<Backfill> {
    todo!()
}
