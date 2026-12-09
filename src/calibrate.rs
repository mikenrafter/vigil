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

use crate::cache::{read_tail, CacheNote, Ttl, TtlSource, CODEX_MAX_WINDOW_S, DEFAULT_WINDOW_S, MAX_TRANSCRIPT_LINE_BYTES, MIN_WINDOW_S};
use crate::clock::Timestamp;
use crate::store::Store;
use crate::usage::session_burn::{codex_transcripts, record_time};

/// The shared ledger, under the state root.
pub const LEDGER_FILE: &str = "cache-calibration.json";
const MAX_LEDGER_BYTES: u64 = 256 * 1024;
const LEDGER_WAIT: Duration = Duration::from_secs(1);
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
/// How much of a rollout's end is read: enough to hold the `turn_context`
/// of a long autonomous turn and the requests around the last wait.
pub const ROLLOUT_TAIL_BYTES: u64 = 4 * 1024 * 1024;
/// Below the provider's prompt-cache minimum nothing is cached.
const MIN_PROMPT_TOKENS: u64 = 1024;
/// A miss counts against the window only after a wait this close to it.
const MISS_SLACK_S: u64 = 60;
/// The request that issued the call may finish this long after it started.
const BUSY_SLACK_S: i64 = 60;
/// Time outside vigil's wait (the two requests) a gap may include.
const OUTSIDE_WAIT_S: i64 = 120;
/// Wall and monotonic time may differ this much without a suspend.
const AWAKE_TOLERANCE_S: i64 = 10;
/// A wake whose next request never comes is dropped after this.
const PENDING_EXPIRY_S: i64 = 7200;
/// A thread not seen for this long is forgotten.
const THREAD_EXPIRY_S: i64 = 86_400;
/// vigil's call can run this long past its window (advice tail and file work);
/// 330 s - 270 s in the README's original Codex config.
const CODEX_TIMEOUT_MARGIN_S: u64 = 60;
/// Backfill: how long the next request is assumed to have run.
const BACKFILL_REQUEST_S: u64 = 60;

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
    /// Two evictions this close together (measured from the earlier group's
    /// first miss) start an incident pause.
    pub incident_s: u64,
    /// How long an incident pause stops climbing.
    pub pause_s: u64,
}

/// CLAIM(calibrate-rule): Codex starts at 330 s, +20 s per hit, x0.6 per
/// miss, within 180..=900 s; two misses within an hour freeze climbing for an
/// hour [owner option B 2026-12-09; calibrate_tests::the_codex_rule_is_the_owner_s_option_b].
pub const RULES: &[(&str, Rule)] = &[("codex", Rule { start_s: 330, step_s: 20, shrink_percent: 60, min_s: 180, max_s: 900, incident_s: 3600, pause_s: 3600 })];

/// Misses within this many seconds of a group's earliest event time,
/// across sessions, are one eviction and count once toward the incident
/// pause. The owner's choice (Q-23, 2026-12-09: "B: one eviction = one
/// miss"): several sessions that all probe the same cache see one provider
/// eviction, not several. Event time, not resolution order, decides.
pub const SAME_EVICTION_S: u64 = 60;

pub fn rule(provider: &str) -> Option<Rule> {
    RULES.iter().find(|(name, _)| *name == provider).map(|(_, rule)| *rule)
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
    pub eviction_started_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_until: Option<Timestamp>,
}

impl ModelState {
    pub fn new(rule: &Rule) -> ModelState {
        ModelState { window_s: rule.start_s, hits: 0, misses: 0, last_miss_at: None, eviction_started_at: None, paused_until: None }
    }

    pub fn paused(&self, at: Timestamp) -> bool {
        self.paused_until.is_some_and(|until| at < until)
    }

    /// Apply one classified wake that blocked for `probe_s`, observed at
    /// `at`. Every outcome is counted in `hits`/`misses`; the return says
    /// whether it was evidence about the current window (and so could move it).
    pub fn apply(&mut self, rule: &Rule, outcome: Outcome, probe_s: u64, at: Timestamp) -> bool {
        // ↳ CLAIM(calibrate-rule)
        match outcome {
            Outcome::Hit => {
                self.hits += 1;
                // CLAIM(calibrate-hit-probe): a hit only climbs when the wake blocked for at least the current window; a shorter wait is no evidence for it [brief "never grow on a wrong classification"; calibrate_tests::a_hit_at_a_shorter_wait_than_the_window_is_no_evidence_and_does_not_climb]
                if probe_s < self.window_s {
                    return false;
                }
                if !self.paused(at) {
                    self.window_s = (self.window_s + rule.step_s).min(rule.max_s);
                }
                true
            }
            Outcome::Miss => {
                self.misses += 1;
                // Every classified miss is evidence of an eviction, whatever wait it followed.
                self.note_eviction(rule, at);
                // A miss after a much longer wait says nothing about this window.
                if probe_s > self.window_s + MISS_SLACK_S {
                    return false;
                }
                self.window_s = (self.window_s * rule.shrink_percent / 100).clamp(rule.min_s, rule.max_s);
                true
            }
        }
    }

    /// Account a classified miss against the group's earliest event time.
    /// Same-group pairs retain the earlier anchor; distinct pairs retain the
    /// later group, and pause from the later event when they are at most
    /// `incident_s` apart. `last_miss_at` separately retains the latest
    /// observation; an existing pause is never shortened. Event times are cut
    /// to whole seconds first, the precision the ledger stores, so a stored
    /// miss compares the same as a fresh one. See the chain, reversed-pair and
    /// sub-second regressions in `calibrate_tests`.
    fn note_eviction(&mut self, rule: &Rule, at: Timestamp) {
        let at = at.whole_secs();
        self.last_miss_at = Some(self.last_miss_at.map_or(at, |last| last.max(at)));
        let Some(first) = self.eviction_started_at else {
            self.eviction_started_at = Some(at);
            return;
        };
        let apart = at.secs_since(first).abs();
        if apart <= SAME_EVICTION_S as i64 {
            self.eviction_started_at = Some(first.min(at));
            return;
        }
        let later = first.max(at);
        if apart <= rule.incident_s as i64 {
            let until = later.plus_secs(rule.pause_s);
            self.paused_until = Some(self.paused_until.map_or(until, |current| current.max(until)));
        }
        self.eviction_started_at = Some(later);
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
    /// `session_meta` records and cumulative-total resets seen before it.
    pub restarts: u32,
    /// `compacted` records seen before it.
    pub compactions: u32,
}

/// The `token_count` usages of rollout bytes, oldest first. A notification
/// that repeats the previous cumulative total, or has no valid total, is not
/// a new request and is left out (see [`scan`]).
pub fn rollout_usages(bytes: &[u8]) -> Vec<Usage> {
    scan(bytes).0
}

/// The model of the newest `turn_context` in rollout bytes.
pub fn rollout_model(bytes: &[u8]) -> Option<String> {
    scan(bytes).1
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Hit,
    Miss,
    Ignored(&'static str),
}

/// Hit, miss or ignored, for the request `next` that followed `prev`.
pub fn classify(prev: &Usage, next: &Usage) -> Verdict {
    if prev.input < MIN_PROMPT_TOKENS {
        return Verdict::Ignored("prompt too small");
    }
    if next.restarts != prev.restarts {
        return Verdict::Ignored("session restarted");
    }
    // Compaction rewrites the prompt: its reuse says nothing about the cache.
    if next.compactions != prev.compactions || u128::from(next.input) * 10 < u128::from(prev.input) * 9 {
        return Verdict::Ignored("prompt shrank");
    }
    match (&prev.model, &next.model) {
        (Some(before), Some(after)) if before != after => return Verdict::Ignored("model changed"),
        (Some(_), Some(_)) => {}
        _ => return Verdict::Ignored("model unknown"),
    }
    // ↳ CLAIM(calibrate-classify): reuse = cached(next) / input(prev); >= 0.8 hit, < 0.2 miss, else ignored
    let (cached, previous) = (u128::from(next.cached) * 10, u128::from(prev.input));
    if cached >= previous * 8 {
        Verdict::Hit
    } else if cached < previous * 2 {
        Verdict::Miss
    } else {
        Verdict::Ignored("partial reuse")
    }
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
    let wall = ended_at.secs_since(started_at);
    let monotonic = i64::try_from(monotonic.as_secs()).unwrap_or(i64::MAX);
    (wall - monotonic).abs() <= AWAKE_TOLERANCE_S
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    Counted { model: String, outcome: Outcome, probe_s: u64, at: Timestamp },
    Ignored(&'static str),
    NotYet,
}

/// Judge `wake` against the rollout `usages` read at `now`.
pub fn resolve(wake: &Wake, usages: &[Usage], now: Timestamp) -> Resolution {
    if !wake.awake {
        return Resolution::Ignored("host suspended");
    }
    let Some(next) = usages.iter().find(|usage| usage.at > wake.ended_at) else {
        return if now.secs_since(wake.ended_at) > PENDING_EXPIRY_S { Resolution::Ignored("no request after the wait") } else { Resolution::NotYet };
    };
    let Some(prev) = usages.iter().rev().find(|usage| usage.at <= wake.ended_at) else {
        return Resolution::Ignored("no request before the wait");
    };
    // The request that issued the call may finish just after the call starts.
    if prev.at.secs_since(wake.started_at) > BUSY_SLACK_S {
        return Resolution::Ignored("session was busy during the wait");
    }
    if next.at.secs_since(prev.at) > wake.ended_at.secs_since(wake.started_at) + OUTSIDE_WAIT_S {
        return Resolution::Ignored("gap longer than the wait");
    }
    let outcome = match classify(prev, next) {
        Verdict::Hit => Outcome::Hit,
        Verdict::Miss => Outcome::Miss,
        Verdict::Ignored(reason) => return Resolution::Ignored(reason),
    };
    let model = next.model.clone().expect("classify needs a model");
    Resolution::Counted { model, outcome, probe_s: wake.interval_s, at: next.at }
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
    let timeout = config_text.and_then(|text| text.parse::<toml_edit::DocumentMut>().ok()).and_then(|document| {
        let servers = document.get("mcp_servers")?.as_table_like()?;
        servers
            .iter()
            .filter_map(|(name, server)| {
                let server = server.as_table_like()?;
                let command = server.get("command").and_then(|item| item.as_str()).unwrap_or_default();
                let is_vigil = name == "vigil" || Path::new(command).file_name().is_some_and(|file| file == "vigil");
                let timeout = server.get("tool_timeout_sec")?;
                let secs = timeout.as_integer().and_then(|secs| u64::try_from(secs).ok()).or_else(|| timeout.as_float().filter(|secs| *secs >= 0.0).map(|secs| secs as u64))?;
                is_vigil.then_some(secs)
            })
            .min()
    });
    // ↳ CLAIM(calibrate-ceiling): the window plus vigil's 60 s tail stays inside Codex's tool timeout; unknown keeps 270 s
    timeout.map_or(CODEX_MAX_WINDOW_S, |secs| secs.saturating_sub(CODEX_TIMEOUT_MARGIN_S))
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
    let rule = rule("codex").expect("codex has a rule");
    let fallback = |reason: &str| {
        let note = CacheNote {
            ttl: Ttl::FiveMinutes,
            source: TtlSource::CodexDefault,
            interval_s: DEFAULT_WINDOW_S,
            credit_check: None,
            calibration: Some(CalibrationNote::Fallback { fallback: reason.to_owned() }),
        };
        (note, None)
    };
    let Some(thread) = thread else { return fallback("no CODEX_THREAD_ID") };
    let Some(sessions_dir) = sessions_dir else { return fallback("no Codex sessions directory") };
    let Some(rollout) = find_rollout(sessions_dir, thread) else { return fallback("no Codex rollout for this session") };
    let Ok(tail) = read_tail(&rollout, ROLLOUT_TAIL_BYTES) else { return fallback("the Codex rollout is unreadable") };
    let (usages, tail_model) = scan(&tail);
    let learn = |ledger: &mut Ledger| {
        ledger.threads.retain(|_, entry| now.secs_since(entry.seen_at) <= THREAD_EXPIRY_S);
        let entry = ledger.threads.entry(thread.to_owned()).or_insert(ThreadState { seen_at: now, model: None, pending: None });
        entry.seen_at = now;
        if tail_model.is_some() {
            entry.model.clone_from(&tail_model);
        }
        let pending = entry.pending.take();
        let model = entry.model.clone();
        if let Some(wake) = pending {
            // A rollout other than the one the wait was recorded against is a restarted session.
            let resolution = if wake.rollout == rollout { resolve(&wake, &usages, now) } else { Resolution::Ignored("session restarted") };
            match resolution {
                Resolution::NotYet => ledger.threads.get_mut(thread).expect("entry inserted above").pending = Some(wake),
                Resolution::Ignored(_) => {}
                Resolution::Counted { model, outcome, probe_s, at } => {
                    ledger.models.entry(model_key("codex", &model)).or_insert_with(|| ModelState::new(&rule)).apply(&rule, outcome, probe_s, at);
                }
            }
        }
        model.map(|model| {
            let state = ledger.models.get(&model_key("codex", &model)).cloned().unwrap_or_else(|| ModelState::new(&rule));
            (model, state)
        })
    };
    let learned = match store.update_ledger(LEDGER_FILE, MAX_LEDGER_BYTES, LEDGER_WAIT, learn) {
        Ok(Some(learned)) => learned,
        // Busy or unwritable: use what is there without learning this time.
        _ => {
            let ledger = read_ledger(store);
            tail_model.or_else(|| ledger.threads.get(thread).and_then(|entry| entry.model.clone())).map(|model| {
                let state = ledger.models.get(&model_key("codex", &model)).cloned().unwrap_or_else(|| ModelState::new(&rule));
                (model, state)
            })
        }
    };
    let Some((model, state)) = learned else { return fallback("no model in the Codex rollout") };
    let config = sessions_dir.parent().map(|home| home.join("config.toml"));
    let config_text = config.and_then(|path| read_bounded(&path, MAX_CONFIG_BYTES)).and_then(|bytes| String::from_utf8(bytes).ok());
    let ceiling_s = codex_tool_ceiling(config_text.as_deref()).min(rule.max_s);
    // CLAIM(calibrate-never-longer): the call never blocks longer than the calibrated window, nor past Codex's tool timeout [brief "Fallbacks"; calibrate_tests::a_model_with_no_state_starts_at_330_s_within_codex_s_tool_timeout]
    let interval_s = state.window_s.clamp(rule.min_s, rule.max_s).min(ceiling_s).max(MIN_WINDOW_S);
    let calibration = CalibrationNote::Learned { model, window_s: state.window_s, hits: state.hits, misses: state.misses, paused: state.paused(now), ceiling_s };
    let note = CacheNote { ttl: Ttl::Unknown, source: TtlSource::Calibrated, interval_s, credit_check: None, calibration: Some(calibration) };
    (note, Some(Probe { thread: thread.to_owned(), rollout }))
}

/// Remember a full, quiet wait of the probe's session (best effort).
pub fn record_wake(store: &Store, probe: &Probe, wake: Wake, now: Timestamp) {
    let _ = store.update_ledger(LEDGER_FILE, MAX_LEDGER_BYTES, LEDGER_WAIT, |ledger: &mut Ledger| {
        let entry = ledger.threads.entry(probe.thread.clone()).or_insert(ThreadState { seen_at: now, model: None, pending: None });
        entry.seen_at = now;
        entry.pending = Some(wake);
    });
}

/// The ledger as it is now (bounded, unlocked read; empty when missing or foreign).
pub fn read_ledger(store: &Store) -> Ledger {
    read_bounded(&store.root().join(LEDGER_FILE), MAX_LEDGER_BYTES).and_then(|bytes| serde_json::from_slice(&bytes).ok()).unwrap_or_default()
}

/// Forget the learned state of `model` (`<provider>/<model>` or a bare model
/// name), or of every model. Returns how many were removed.
pub fn reset(store: &Store, model: Option<&str>) -> std::io::Result<usize> {
    let removed = store.update_ledger(LEDGER_FILE, MAX_LEDGER_BYTES, LEDGER_WAIT, |ledger: &mut Ledger| {
        let before = ledger.models.len();
        ledger.models.retain(|key, _| model.is_some_and(|model| key != model && key.split_once('/').is_none_or(|(_, name)| name != model)));
        before - ledger.models.len()
    })?;
    removed.ok_or_else(|| std::io::Error::other("the calibration ledger is busy"))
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
pub fn backfill(store: &Store, sessions_dir: &Path) -> std::io::Result<Backfill> {
    let rule = rule("codex").expect("codex has a rule");
    let mut report = Backfill::default();
    let mut observed: Vec<(Timestamp, String, Outcome, u64)> = Vec::new();
    for (_, _, path) in codex_transcripts(sessions_dir) {
        let Ok(bytes) = std::fs::read(&path) else { continue };
        report.rollouts += 1;
        let usages = rollout_usages(&bytes);
        for pair in usages.windows(2) {
            let gap_s = u64::try_from(pair[1].at.secs_since(pair[0].at)).unwrap_or(0);
            // Shorter gaps say nothing about any window within the bounds.
            if gap_s < rule.min_s {
                continue;
            }
            let (outcome, probe_s) = match classify(&pair[0], &pair[1]) {
                // The gap ends when the next request finished; assume it ran up to a minute.
                Verdict::Hit => (Outcome::Hit, gap_s.saturating_sub(BACKFILL_REQUEST_S)),
                Verdict::Miss => (Outcome::Miss, gap_s),
                Verdict::Ignored(_) => continue,
            };
            let model = pair[1].model.clone().expect("classify needs a model");
            observed.push((pair[1].at, model_key("codex", &model), outcome, probe_s));
        }
    }
    observed.sort_by(|left, right| (left.0, &left.1).cmp(&(right.0, &right.1)));
    let mut seeded: BTreeMap<String, ModelState> = BTreeMap::new();
    for (at, key, outcome, probe_s) in observed {
        match outcome {
            Outcome::Hit => report.hits += 1,
            Outcome::Miss => report.misses += 1,
        }
        seeded.entry(key).or_insert_with(|| ModelState::new(&rule)).apply(&rule, outcome, probe_s, at);
    }
    let written = store.update_ledger(LEDGER_FILE, MAX_LEDGER_BYTES, LEDGER_WAIT, |ledger: &mut Ledger| {
        let (mut fresh, mut kept) = (Vec::new(), Vec::new());
        for (key, state) in seeded {
            if ledger.models.contains_key(&key) {
                kept.push(key);
            } else {
                ledger.models.insert(key.clone(), state);
                fresh.push(key);
            }
        }
        (fresh, kept)
    })?;
    let (fresh, kept) = written.ok_or_else(|| std::io::Error::other("the calibration ledger is busy"))?;
    report.seeded = fresh;
    report.kept = kept;
    Ok(report)
}

fn model_key(provider: &str, model: &str) -> String {
    format!("{provider}/{model}")
}

/// The newest rollout of `thread` under `sessions_dir`.
fn find_rollout(sessions_dir: &Path, thread: &str) -> Option<PathBuf> {
    codex_transcripts(sessions_dir).into_iter().filter(|(_, session, _)| session == thread).max().map(|(_, _, path)| path)
}

fn read_bounded(path: &Path, max_bytes: u64) -> Option<Vec<u8>> {
    use std::io::Read as _;
    let file = crate::meter::MeteredFile::open(path).ok()?;
    let mut bytes = Vec::new();
    file.take(max_bytes + 1).read_to_end(&mut bytes).ok()?;
    (bytes.len() as u64 <= max_bytes).then_some(bytes)
}

/// A record too long to parse is still recognised by its start: Codex writes
/// `timestamp`, `ordinal` and `type` before the payload.
static RECORD_START: std::sync::LazyLock<regex::bytes::Regex> =
    std::sync::LazyLock::new(|| regex::bytes::Regex::new(r#"^\{"timestamp":"[^"]*",(?:"ordinal":\d+,)?"type":"([a-z_]+)""#).expect("valid regex"));

/// Usages, oldest first, and the newest `turn_context` model.
///
/// Codex repeats `token_count` notifications (rate-limit and usage updates,
/// compaction summaries) with the previous request's cumulative
/// `total_token_usage`; a repeat is not a model request, and judging it as
/// the next one made a cold request after a wake look like a hit. Only a
/// notification whose `total_tokens` differs from the last accepted one is a
/// request: the first accepted notification of a request keeps its
/// timestamp, a missing or invalid total is ambiguous and skipped, and a
/// smaller total (a reset) counts as a restart so nothing is judged across
/// it. Boundary records are read whether or not a notification is skipped.
fn scan(bytes: &[u8]) -> (Vec<Usage>, Option<String>) {
    let (mut usages, mut model, mut restarts, mut compactions) = (Vec::new(), None, 0, 0);
    let mut total: Option<u64> = None;
    for line in bytes.split(|&byte| byte == b'\n').filter(|line| !line.is_empty()) {
        let record: Option<serde_json::Value> = (line.len() <= MAX_TRANSCRIPT_LINE_BYTES).then(|| serde_json::from_slice(line).ok()).flatten();
        let kind = match &record {
            Some(record) => record.get("type").and_then(serde_json::Value::as_str).map(str::to_owned),
            None => RECORD_START.captures(&line[..line.len().min(256)]).map(|found| String::from_utf8_lossy(&found[1]).into_owned()),
        };
        match kind.as_deref() {
            Some("session_meta") => restarts += 1,
            Some("compacted") => compactions += 1,
            Some("turn_context") => {
                if let Some(found) = record.as_ref().and_then(|record| record.pointer("/payload/model")).and_then(serde_json::Value::as_str) {
                    model = Some(found.to_owned());
                }
            }
            Some("event_msg") => {
                let Some(record) = record else { continue };
                if record.pointer("/payload/type").and_then(serde_json::Value::as_str) != Some("token_count") {
                    continue;
                }
                let Some(last) = record.pointer("/payload/info/last_token_usage") else { continue };
                let (Some(at), Some(input)) = (record_time(&record), last.get("input_tokens").and_then(serde_json::Value::as_u64)) else { continue };
                let cached = last.get("cached_input_tokens").and_then(serde_json::Value::as_u64).unwrap_or(0);
                // CLAIM(calibrate-request-identity): a token_count is a new request only when its cumulative total_tokens changed [S1 review r1; calibrate_tests::an_unchanged_warm_notification_before_a_cold_request_is_not_a_hit]
                let Some(snapshot) = record.pointer("/payload/info/total_token_usage/total_tokens").and_then(serde_json::Value::as_u64) else { continue };
                match total {
                    Some(previous) if snapshot == previous => continue,
                    Some(previous) if snapshot < previous => restarts += 1,
                    _ => {}
                }
                total = Some(snapshot);
                usages.push(Usage { at, input, cached, model: model.clone(), restarts, compactions });
            }
            _ => {}
        }
    }
    (usages, model)
}

/// `vigil calibrate`.
impl crate::engine::Vigil {
    /// The ledger's learned models with the rule they follow, as JSON.
    pub fn calibration_report(&self) -> serde_json::Value {
        let now = self.clock.now();
        let models: serde_json::Map<String, serde_json::Value> = read_ledger(&self.store)
            .models
            .into_iter()
            .map(|(key, state)| {
                let paused = state.paused(now);
                let mut value = serde_json::to_value(&state).unwrap_or_default();
                value["paused"] = paused.into();
                (key, value)
            })
            .collect();
        let rules: serde_json::Map<String, serde_json::Value> = RULES
            .iter()
            .map(|(provider, rule)| {
                let value = serde_json::json!({"start_s": rule.start_s, "step_s": rule.step_s, "shrink_percent": rule.shrink_percent,
                    "min_s": rule.min_s, "max_s": rule.max_s, "incident_s": rule.incident_s, "pause_s": rule.pause_s});
                ((*provider).to_owned(), value)
            })
            .collect();
        serde_json::json!({"models": models, "rules": rules})
    }

    /// One line per learned model; a note when there are none.
    pub fn calibration_lines(&self) -> Vec<String> {
        let now = self.clock.now();
        let ledger = read_ledger(&self.store);
        if ledger.models.is_empty() {
            return vec!["no calibrated models yet (Codex starts at 330 s)".to_owned()];
        }
        ledger
            .models
            .iter()
            .map(|(key, state)| {
                let paused = match state.paused_until.filter(|_| state.paused(now)) {
                    Some(until) => format!(", climbing paused until {}", serde_json::to_value(until).ok().and_then(|value| value.as_str().map(str::to_owned)).unwrap_or_default()),
                    None => String::new(),
                };
                format!("{key}: window {} s, {} hits, {} misses{paused}", state.window_s, state.hits, state.misses)
            })
            .collect()
    }

    pub fn calibration_reset(&self, model: Option<&str>) -> std::io::Result<usize> {
        reset(&self.store, model)
    }

    pub fn calibration_backfill(&self) -> std::io::Result<Backfill> {
        let dir = self.config.context.codex_sessions_dir.as_deref().ok_or_else(|| std::io::Error::other("no Codex sessions directory (set CODEX_HOME or HOME)"))?;
        backfill(&self.store, dir)
    }
}
