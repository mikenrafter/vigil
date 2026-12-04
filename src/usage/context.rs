//! Agent-visible context advisories (usage slice 7): how large each live
//! session's context is, when its prompt cache goes cold, and what the agent
//! should do about it. Delivered as `advice` on keepalive returns (each
//! threshold crossing once, across processes) and as a snapshot in
//! `vigil usage --json`, and only while a hold is live.
//!
//! Which sessions: the caller's own (`CLAUDE_CODE_SESSION_ID`,
//! `CODEX_THREAD_ID`, `ANTIGRAVITY_CONVERSATION_ID`) and every open item of a
//! live hold that names a run (`--meta run=`): a Claude subagent of the
//! caller's session, a Codex session, an Antigravity conversation, or a T3
//! run or child thread resolved through the T3 database (read-only) to its
//! provider transcript. Subagents of a delegated run are out of scope.
//!
//! Mating parts: `cache::claude_context` (Claude transcript decoding, shared
//! with the call window), `session_burn::codex_transcripts` and
//! `record_time` (Codex rollouts, shared with the session burn), the advice
//! objects of `advisory_eval`, `keepalive.rs` (calls
//! [`Vigil::context_transitions`]) and `report.rs` (calls
//! [`Vigil::context_snapshot`]).
//!
//! Threat model as `cache.rs`: the sources belong to the same user as vigil;
//! symlinks and FIFOs are never opened as transcripts, ids are matched
//! against directory listings and never spliced into a path unchecked, and
//! both SQLite databases are opened read-only.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};

use super::session_burn::{codex_transcripts, record_time};
use crate::{
    advisory_eval::{Advice, AdviceKind},
    cache::{MAX_TRANSCRIPT_LINE_BYTES, TRANSCRIPT_TAIL_BYTES, Ttl, claude_context, claude_context_size, find_session_transcript, read_tail},
    clock::{Clock, Timestamp},
    config::ContextSources,
    engine::Vigil,
    store::Store,
    watch::{FireRule, WatchStatus},
};

/// Which tiers of which session were at or above their threshold at the last
/// keepalive, and which cache write was last warned about.
const CROSSINGS_FILE: &str = "context-crossings.json";
const MAX_CROSSINGS_BYTES: u64 = 1024 * 1024;
const CROSSINGS_WAIT: Duration = Duration::from_secs(1);
const MAX_CONFIG_BYTES: u64 = 64 * 1024;
/// At most this many `gen_metadata` rows are decoded, newest first.
const MAX_GEN_METADATA_ROWS: usize = 256;
/// Claude (1M-context models): notice, then advise.
const CLAUDE_NOTICE_TOKENS: u64 = 400_000;
const CLAUDE_ADVISE_TOKENS: u64 = 500_000;
/// Codex: advise at this share of the recorded model window.
const CODEX_ADVISE_PERCENT: u64 = 80;
/// Antigravity (any model, ruling 1): advise a fresh agent.
// ↳ CLAIM(context-antigravity-harness)
// tq-mutant M-223 wrong-constant assumes=A-123 killed-by=neon_uses_latest_db_context_and_names_the_fresh_agent_rule
// | const ANTIGRAVITY_ADVISE_TOKENS: u64 = CLAUDE_ADVISE_TOKENS;
const ANTIGRAVITY_ADVISE_TOKENS: u64 = 100_000;
const CODEX_CACHE_TTL_S: u64 = 300;
/// The conservative edge of the measured 4–5 min Antigravity cache.
const ANTIGRAVITY_CACHE_TTL_S: u64 = 240;
const NOTICE: &str = "notice";
const ADVISE: &str = "advise";
const UNRECOGNISED: &str = "context unknown (unrecognised transcript format)";

/// The provider harness a session runs in. Thresholds and the cache clock key
/// on the harness, not on the model name (ruling 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Harness {
    Claude,
    Codex,
    Antigravity,
}

impl Harness {
    const fn key(self) -> &'static str {
        match self {
            Harness::Claude => "claude",
            Harness::Codex => "codex",
            Harness::Antigravity => "antigravity",
        }
    }
}

/// A hook keeps its own high-water mark without consuming keepalive's claims.
#[derive(Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct HookBands {
    notice: Option<u64>,
    advice: Option<(u64, u64)>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    duplicate_sightings: BTreeMap<String, u64>,
}

impl Vigil {
    pub(crate) fn hook_thresholds(
        &self, provider: crate::hooks::Provider, session: &str, path: &Path, bands: &mut HookBands,
    ) -> Vec<Advice> {
        use crate::hooks::Provider;
        let source = match provider {
            Provider::ClaudeCode => Source::Claude { path: path.into(), sidechain: false },
            Provider::Codex => Source::Codex(path.into()),
            Provider::Cursor => return Vec::new(),
        };
        let Ok(measured) = measure_hook(&source) else { return Vec::new() };
        let Ok(overrides) = self.context_reader().context_overrides() else { return Vec::new() };
        let tiers = tiers_of(&measured, &overrides);
        let reading = Reading {
            session_id: session.into(), label: session.into(), own: true,
            run_refs: BTreeSet::new(), result: Ok(measured.clone()),
        };
        let now = self.clock.now();
        let active = active_tiers(tiers, measured.tokens);
        let mut output = Vec::new();
        if let Some((_, tier)) = active.iter().find(|(key, _)| *key == ADVISE) {
            // tq-mutant M-1908 wrong-constant assumes=A-1908 killed-by=prompt_and_tool_claim_each_band_and_skill_revision_once_then_rearm
            // | let tier = CLAUDE_ADVISE_TOKENS;
            let tier = *tier;
            let band = if provider == Provider::ClaudeCode { measured.tokens.saturating_sub(tier) / 100_000 } else { 0 };
            // tq-mutant M-1909 condition assumes=A-1909 killed-by=prompt_and_tool_claim_each_band_and_skill_revision_once_then_rearm
            // | if true {
            if bands.advice.is_none_or(|(last_tier, high)| last_tier != tier || band > high) {
                bands.advice = Some((tier, band));
                output.push(threshold_advice(&reading, &measured, ADVISE, tier, &overrides, now));
            }
        } else {
            // tq-mutant M-1921 condition assumes=A-1921 killed-by=unknown_codex_window_preserves_advice_claim
            // | if true {
            if tiers.advise.is_some() {
                // tq-mutant M-1910 drop-effect assumes=A-1910 killed-by=prompt_and_tool_claim_each_band_and_skill_revision_once_then_rearm
                // | let _ = &bands.advice;
                bands.advice = None;
            }
            if let Some((_, tier)) = active.iter().find(|(key, _)| *key == NOTICE)
                && bands.notice != Some(*tier)
            {
                output.push(threshold_advice(&reading, &measured, NOTICE, *tier, &overrides, now));
            }
        }
        bands.notice = active.iter().find(|(key, _)| *key == NOTICE).map(|(_, tier)| *tier);
        if !output.is_empty() {
            self.count_hook_duplicates(session, bands, &output);
        }
        output
    }
    /// Count hooks that encounter an already-claimed keepalive crossing.
    /// Atomic ledger replacement makes this a bounded observer of the
    /// keepalive ledger. Neither delivery path consumes the other's claims.
    fn count_hook_duplicates(&self, session: &str, bands: &mut HookBands, advice: &[Advice]) {
        let mut bytes = Vec::new();
        let Ok(file) = std::fs::File::open(self.store.root().join(CROSSINGS_FILE)) else { return };
        if file.take(MAX_CROSSINGS_BYTES + 1).read_to_end(&mut bytes).is_err()
            || bytes.len() as u64 > MAX_CROSSINGS_BYTES
        {
            return;
        }
        let Ok(keepalive) = serde_json::from_slice::<BTreeMap<String, SessionState>>(&bytes) else { return };
        let Some(previous) = keepalive.get(session) else { return };
        for entry in advice {
            if let Some((_, tier)) = entry.id.rsplit_once(':') && previous.above.contains(tier) {
                let count = bands.duplicate_sightings.entry(tier.to_owned()).or_default();
                *count = count.saturating_add(1);
            }
        }
    }

}

/// Where a session's context is read from.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Source {
    /// `sidechain`: a subagent's own transcript.
    Claude { path: PathBuf, sidechain: bool },
    Codex(PathBuf),
    Antigravity(PathBuf),
}

struct LiveHolds {
    owners: BTreeSet<String>,
    runs: Vec<(String, String)>,
}

/// One session to measure, or why it cannot be.
struct Target {
    session_id: String,
    label: String,
    own: bool,
    run_refs: BTreeSet<String>,
    /// `Err((event, message))`: `unknown` for an own session without a
    /// readable source, `unresolved` for a run reference.
    source: Result<Source, (&'static str, String)>,
}

/// What one source said.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Measured {
    harness: Harness,
    tokens: u64,
    model: Option<String>,
    /// Codex: the recorded model window.
    window: Option<u64>,
    cache_ttl_s: Option<u64>,
    /// When the cache was last written (Claude: the write's turn; Codex: the
    /// last turn; Antigravity: the conversation database's last write).
    written_at: Option<Timestamp>,
}

impl Measured {
    /// Seconds of cache life left at `now`, clamped to zero; `None` when the
    /// TTL or the write time is unknown.
    fn expires_in_s(&self, now: Timestamp) -> Option<u64> {
        let ttl = self.cache_ttl_s?;
        let age = now.secs_since(self.written_at?).max(0);
        // CLAIM(context-cache-expiry): remaining cache life counts from the last write, never from the read [slice 7 contract "Cache line"; usage_context_e2e codex_uses_last_token_count_and_each_recorded_context_window, neon_uses_latest_db_context_and_names_the_fresh_agent_rule]
        // ↳ CLAIM(context-cache-expiry)
        // tq-mutant M-232 wrong-argument assumes=A-132 killed-by=codex_uses_last_token_count_and_each_recorded_context_window,neon_uses_latest_db_context_and_names_the_fresh_agent_rule
        // | Some(ttl.saturating_sub(0 * age as u64))
        Some(ttl.saturating_sub(age as u64))
    }
}

/// One measured (or failed) session.
struct Reading {
    session_id: String,
    label: String,
    own: bool,
    run_refs: BTreeSet<String>,
    result: Result<Measured, (&'static str, String)>,
}

/// A session's two tiers: the token counts at which each starts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Tiers {
    notice: Option<u64>,
    advise: Option<u64>,
}

/// A run reference's native session id and source, or why not.
type Resolved = Result<(String, Source), String>;
#[derive(PartialEq, Eq)]
struct NativeRef {
    provider: String,
    id: String,
    instance: Option<String>,
}

/// `[<harness>."<model>"]` overrides from `context.toml`.
type Overrides = BTreeMap<(String, String), Tiers>;

/// What the last keepalive saw of one session.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct SessionState {
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    above: BTreeSet<String>,
    /// The cache write (RFC 3339) whose expiry was last announced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache_warned: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    caller: bool,
    /// Legacy caller attribution, migrated to `caller` on the next ledger update.
    #[serde(default, skip_serializing)]
    own_holds: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    run_refs: BTreeSet<String>,
}

/// The files and caller identity needed to read context and claim crossings.
struct ContextReader {
    store: Store,
    clock: std::sync::Arc<dyn Clock>,
    sources: ContextSources,
    claude_projects_dir: Option<PathBuf>,
    claude_session_id: Option<String>,
}

impl Vigil {
    fn context_reader(&self) -> ContextReader {
        ContextReader {
            store: self.store.clone(),
            clock: self.clock.clone(),
            sources: self.config.context.clone(),
            claude_projects_dir: self.config.claude_projects_dir.clone(),
            claude_session_id: self.agent.claude_session_id.clone(),
        }
    }

    pub(crate) async fn context_transitions(&self, interval_s: u64) -> Vec<Advice> {
        let reader = self.context_reader();
        if reader.live_runs(self.clock.now()).is_none() {
            return Vec::new();
        }
        // tq-mutant M-282 wrong-fallback assumes=A-182 replaces=6 killed-by=a_context_ledger_wait_releases_the_async_worker
        // | reader.context_transitions(interval_s)
        match tokio::task::spawn_blocking(move || reader.context_transitions(interval_s)).await {
            Ok(advice) => advice,
            Err(error) => vec![failure_advice(
                "ledger", "unavailable", &format!("context crossing worker failed ({error})"), self.clock.now(),
            )],
        }
    }

    pub(crate) fn context_snapshot(&self) -> Option<(Vec<Value>, Vec<Advice>)> {
        self.context_reader().context_snapshot()
    }
}

impl ContextReader {
    /// Live holds and the `(label, run)` pairs of their open items.
    /// `None` when no hold is live. Reads only vigil's own watch files.
    fn live_runs(&self, now: Timestamp) -> Option<LiveHolds> {
        let watches = self.store.list().ok()?;
        let live: Vec<_> = watches
            .iter()
            .filter(|watch| matches!(watch.spec.fire, FireRule::Hold) && watch.status == WatchStatus::Pending && watch.deadline_at > now)
            .collect();
        // CLAIM(context-live-hold-gate): context is measured only while a hold is live, and only for its open items; a fresh transcript or an ended item is not liveness [slice 7 contract "Which sessions"; usage_context_e2e an_unheld_session_stays_quiet_and_a_finished_child_is_no_longer_measured]
        // ↳ CLAIM(context-live-hold-gate)
        // tq-mutant M-229 skip-branch assumes=A-129 killed-by=an_unheld_session_stays_quiet_and_a_finished_child_is_no_longer_measured
        // | if false {
        if live.is_empty() {
            // CLAIM(context-hold-gates-transcript-io): the hold check precedes
            // transcript I/O on both surfaces [slice 7 contract "no polling
            // without a hold"; usage_context_e2e idle_cli_and_keepalive_do_not_open_the_context_transcript].
            // tq-mutant M-231 wrong-fallback assumes=A-131 killed-by=idle_cli_and_keepalive_do_not_open_the_context_transcript
            // | let _ = self.context_readings(&[]); return None;
            return None;
        }
        Some(LiveHolds {
            owners: live.iter().filter_map(|watch| watch.owner_session.clone()).collect(),
            runs: live.iter()
                .flat_map(|watch| watch.items.iter().flatten())
                // ↳ CLAIM(context-live-hold-gate)
                .filter(|item| item.ended_at.is_none())
                .filter_map(|item| Some((item.label.clone(), item.meta.get("run")?.trim().to_owned())))
                .filter(|(_, run)| !run.is_empty())
                .collect(),
        })
    }

    /// The caller's own sessions, from the identity environment.
    fn own_targets(&self) -> Vec<Target> {
        let sources = &self.sources;
        let mut targets = Vec::new();
        if let Some(id) = self.claude_session_id.as_deref() {
            let path = self.claude_projects_dir.as_deref().and_then(|dir| find_session_transcript(dir, id));
            let source = path
                .map(|path| Source::Claude { path, sidechain: false })
                .ok_or(("unknown", "context unknown (no Claude transcript for this session)".to_owned()));
            targets.push(Target { session_id: id.to_owned(), label: "this session".into(), own: true, run_refs: BTreeSet::new(), source });
        }
        if let Some(id) = sources.codex_thread_id.as_deref() {
            let path = sources.codex_sessions_dir.as_deref().and_then(|dir| {
                codex_transcripts(dir).into_iter().filter(|(_, session, _)| session == id).max().map(|(_, _, path)| path)
            });
            let source = path.map(Source::Codex).ok_or(("unknown", "context unknown (no Codex rollout for this session)".to_owned()));
            targets.push(Target { session_id: id.to_owned(), label: "this session".into(), own: true, run_refs: BTreeSet::new(), source });
        }
        if let Some(id) = sources.antigravity_conversation_id.as_deref() {
            let path = sources
                .antigravity_conversations_dir
                .as_deref()
                .and_then(|dir| listed(dir, ".db").into_iter().find(|(name, _)| name == id).map(|(_, path)| path));
            let source = path
                .map(Source::Antigravity)
                .ok_or(("unknown", "context unknown (no Antigravity conversation database for this session)".to_owned()));
            targets.push(Target { session_id: id.to_owned(), label: "this session".into(), own: true, run_refs: BTreeSet::new(), source });
        }
        targets
    }

    /// CLAIM(context-t3-provider-resolution): a `run=` reference resolves to exactly
    /// one native session: an exact Claude agent id under the caller's
    /// session, Codex session id, Antigravity conversation id, or T3 run or
    /// child thread id (through the T3 database, read-only, to its provider
    /// thread's native id); else a unique prefix of one. Several matches are
    /// `ambiguous`, none `unresolved`; nothing is guessed [spec ruling 2;
    /// usage_context_e2e delegated_t3_run_and_child_thread_resolve_to_one_native_transcript,
    /// unrecognised_context_and_an_unresolved_run_have_distinct_diagnostics].
    fn resolve_run(&self, run: &str, own_claude: Option<&Path>) -> Result<(String, Source), String> {
        let sources = &self.sources;
        // (matched id is exact, native session id, source)
        let mut candidates: Vec<(bool, Resolved)> = Vec::new();
        let matches = |name: &str| (name == run || name.starts_with(run)).then_some(name == run);
        if let Some(parent) = own_claude {
            let subagents = parent.with_extension("").join("subagents");
            // CLAIM(context-held-subagent): a held Claude agent id is read from its own `subagents/agent-<id>.jsonl` under the caller's session, sidechain turns included; the parent and unheld siblings are not it [slice 7 contract "Which sessions"; usage_context_e2e held_claude_subagent_crosses_independently_of_its_small_parent]
            for (name, path) in listed(&subagents, ".jsonl") {
                let Some(agent) = name.strip_prefix("agent-") else { continue };
                // ↳ CLAIM(context-held-subagent)
                // tq-mutant M-224 condition assumes=A-124 killed-by=held_claude_subagent_crosses_independently_of_its_small_parent
                // | if let Some(exact) = matches(agent).filter(|_| false) {
                if let Some(exact) = matches(agent) {
                    candidates.push((exact, Ok((agent.to_owned(), Source::Claude { path, sidechain: true }))));
                }
            }
        }
        if let Some(dir) = sources.codex_sessions_dir.as_deref() {
            let mut newest: BTreeMap<String, (i64, PathBuf)> = BTreeMap::new();
            for (modified, session, path) in codex_transcripts(dir) {
                if matches(session.as_str()).is_some() && newest.get(&session).is_none_or(|(best, _)| modified > *best) {
                    newest.insert(session, (modified, path));
                }
            }
            for (session, (_, path)) in newest {
                candidates.push((session == run, Ok((session, Source::Codex(path)))));
            }
        }
        if let Some(dir) = sources.antigravity_conversations_dir.as_deref() {
            for (name, path) in listed(dir, ".db") {
                if let Some(exact) = matches(&name) {
                    candidates.push((exact, Ok((name, Source::Antigravity(path)))));
                }
            }
        }
        let mut t3_error = None;
        if let Some(db) = sources.t3_db.as_deref().filter(|db| db.is_file()) {
            let allow_prefix = !candidates.iter().any(|(exact, _)| *exact);
            match t3_references(db, run, allow_prefix) {
                Ok((exact, bindings)) => {
                    for native in bindings {
                        let resolved = native.and_then(|native| self.native_source(db, &native).map(|source| (native.id, source)));
                        candidates.push((exact, resolved));
                    }
                }
                Err(error) => t3_error = Some(error),
            }
        }
        let exact: Vec<_> = candidates.iter().filter(|(exact, _)| *exact).cloned().collect();
        let chosen = if exact.is_empty() { candidates } else { exact };
        // Aliases of one native session (a T3 run and its child thread) are one match.
        let mut distinct: Vec<Resolved> = Vec::new();
        for (_, candidate) in chosen {
            let duplicate = distinct.iter().any(|seen| match (seen, &candidate) {
                (Ok(left), Ok(right)) => left == right,
                _ => false,
            });
            if !duplicate {
                distinct.push(candidate);
            }
        }
        match distinct.len() {
            0 => Err(match t3_error {
                Some(error) => format!("unresolved run ({run}): {error}"),
                None => format!("unresolved run ({run})"),
            }),
            1 => distinct.pop().expect("one candidate").map_err(|reason| format!("unresolved run ({run}): {reason}")),
            _ => Err(format!("unresolved run ({run}): ambiguous")),
        }
    }

    /// The transcript of a provider-native session id.
    fn native_source(&self, db: &Path, binding: &NativeRef) -> Result<Source, String> {
        let sources = &self.sources;
        let provider = binding.provider.to_ascii_lowercase();
        let native = binding.id.as_str();
        if provider.contains("codex") {
            let dir = sources.codex_sessions_dir.as_deref().ok_or("no Codex sessions directory")?;
            codex_transcripts(dir)
                .into_iter()
                .filter(|(_, session, _)| session == native)
                .max()
                .map(|(_, _, path)| Source::Codex(path))
                .ok_or_else(|| format!("no Codex rollout for {native}"))
        } else if provider.contains("claude") {
            let dir = self.claude_projects_dir.as_deref().ok_or("no Claude projects directory")?;
            find_session_transcript(dir, native)
                .map(|path| Source::Claude { path, sidechain: false })
                .ok_or_else(|| format!("no Claude transcript for {native}"))
        } else if provider.contains("antigravity") || provider.contains("gemini") || provider.contains("agy") {
            let profile = binding.instance.as_deref().and_then(|instance| {
                Some(db.parent()?.join("providers/antigravity").join(crate::inputs::hash_hex(instance)).join("antigravity-acp/conversations"))
            });
            // tq-mutant M-264 wrong-fallback assumes=A-164 killed-by=delegated_antigravity_uses_its_bound_profile
            // | let dir = sources.antigravity_conversations_dir.as_deref().or(profile.as_deref()).ok_or("no Antigravity conversations directory")?;
            let dir = profile.as_deref().or(sources.antigravity_conversations_dir.as_deref()).ok_or("no Antigravity conversations directory")?;
            listed(dir, ".db")
                .into_iter()
                .find(|(name, _)| name == native)
                .map(|(_, path)| Source::Antigravity(path))
                .ok_or_else(|| format!("no Antigravity conversation for {native}"))
        } else {
            Err(format!("provider {provider} has no context reader"))
        }
    }

    /// Every session to measure: own first, then each held run once.
    fn context_targets(&self, runs: &[(String, String)]) -> Vec<Target> {
        let mut targets = self.own_targets();
        let own_claude = targets.iter().find_map(|target| match &target.source {
            Ok(Source::Claude { path, sidechain: false }) if target.own => Some(path.clone()),
            _ => None,
        });
        for (label, run) in runs {
            let (session_id, source) = match self.resolve_run(run, own_claude.as_deref()) {
                Ok((session_id, source)) => (session_id, Ok(source)),
                Err(message) => (run.clone(), Err(("unresolved", message))),
            };
            // ↳ CLAIM(context-t3-provider-resolution)
            // tq-mutant M-225 skip-branch assumes=A-125 killed-by=delegated_t3_run_and_child_thread_resolve_to_one_native_transcript
            // | if let Some(seen) = targets.iter_mut().find(|_| false) {
            if let Some(seen) = targets.iter_mut().find(|seen| seen.session_id == session_id) {
                if seen.run_refs.is_empty() || seen.source.is_err() {
                    seen.label.clone_from(label);
                    if source.is_ok() {
                        seen.source = source;
                    }
                }
                seen.run_refs.insert(run.clone());
                continue;
            }
            targets.push(Target { session_id, label: label.clone(), own: false, run_refs: BTreeSet::from([run.clone()]), source });
        }
        targets
    }

    fn context_readings(&self, runs: &[(String, String)]) -> Vec<Reading> {
        self.context_targets(runs)
            .into_iter()
            .map(|target| Reading {
                session_id: target.session_id,
                label: target.label,
                own: target.own,
                run_refs: target.run_refs,
                result: target.source.and_then(|source| measure(&source).map_err(|message| ("unknown", message))),
            })
            .collect()
    }

    /// The threshold overrides, or why `context.toml` could not be used.
    fn context_overrides(&self) -> Result<Overrides, String> {
        let Some(path) = self.sources.thresholds_file.as_deref() else { return Ok(Overrides::new()) };
        let mut text = String::new();
        match std::fs::File::open(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Overrides::new()),
            Err(error) => return Err(format!("{}: {error}", path.display())),
            Ok(file) => {
                file.take(MAX_CONFIG_BYTES).read_to_string(&mut text).map_err(|error| format!("{}: {error}", path.display()))?;
            }
        }
        parse_overrides(&text).map_err(|error| format!("{}: {error}", path.display()))
    }

    /// CLAIM(context-agent-delivery): each keepalive return carries a
    /// session's notice or advise tier once per crossing, across processes,
    /// re-armed only for a tier the session has since dropped below; failures
    /// carry their diagnostic every time; the cache line warns when the cache
    /// expires before the planned next return `interval_s`, once per cache
    /// write [slice 7 contract "Who it reaches", "Cache line"; usage_context_e2e
    /// claude_latest_input_crosses_notice_and_advice_on_both_agent_surfaces,
    /// threshold_rearms_after_a_drop_and_keeps_notice_and_advice_separate,
    /// cache_expiry_follows_the_last_write_and_the_keepalive_window].
    fn context_transitions(&self, interval_s: u64) -> Vec<Advice> {
        let collect = |mut states: Option<&mut BTreeMap<String, SessionState>>| {
            let now = self.clock.now();
            let Some(live) = self.live_runs(now) else { return Vec::new() };
            let readings = self.context_readings(&live.runs);
            let mut advice = Vec::new();
            let overrides = self.context_overrides().unwrap_or_else(|error| {
                advice.push(config_advice(&error, now));
                Overrides::new()
            });
            if let Some(states) = states.as_deref_mut() {
                let active_runs: BTreeSet<_> = live.runs.iter().map(|(_, run)| run.as_str()).collect();
                let active_sessions: BTreeMap<_, _> = readings.iter().map(|reading| (reading.session_id.as_str(), reading.own)).collect();
                states.retain(|id, state| {
                    let active = active_sessions.get(id.as_str());
                    state.caller |= active == Some(&true) || !state.own_holds.is_empty();
                    state.run_refs.retain(|run| active_runs.contains(run.as_str()));
                    // CLAIM(context-caller-retention): any live hold keeps caller claims eligible
                    // [slice 7 round 2 S7; caller_crossing_survives_a_hold_handoff_between_keepalive_processes].
                    // ↳ CLAIM(context-caller-retention)
                    // tq-mutant M-273 condition assumes=A-173 killed-by=caller_crossing_survives_a_hold_handoff_between_keepalive_processes
                    // | let caller_eligible = state.caller && live.owners.contains(id);
                    let caller_eligible = state.caller;
                    // tq-mutant M-266 condition assumes=A-166 killed-by=a_nearly_full_crossing_ledger_retires_old_claims_and_keeps_live_claims
                    // | caller_eligible || !state.run_refs.is_empty() || live.owners.contains(id) || active.is_some() || !id.is_empty()
                    caller_eligible || !state.run_refs.is_empty() || live.owners.contains(id) || active.is_some()
                });
            }
            for reading in &readings {
                let measured = match &reading.result {
                    Ok(measured) => measured,
                    Err((event, message)) => {
                        advice.push(failure_advice(&reading.session_id, event, message, now));
                        continue;
                    }
                };
                let Some(states) = states.as_deref_mut() else { continue };
                let state = states.entry(reading.session_id.clone()).or_default();
                state.caller |= reading.own;
                let tiers = tiers_of(measured, &overrides);
                for (tier, threshold) in [(NOTICE, tiers.notice), (ADVISE, tiers.advise)] {
                    // tq-mutant M-265 wrong-fallback assumes=A-165 killed-by=codex_missing_window_reuses_same_model_window_without_rearming
                    // | let threshold = threshold.unwrap_or(u64::MAX);
                    let Some(threshold) = threshold else { continue };
                    // CLAIM(context-crossing-rearm): a tier re-arms only on an observed drop below its threshold
                    // [slice 7 spec questions, crossing events; usage_context_e2e threshold_rearms_after_a_drop_and_keeps_notice_and_advice_separate].
                    // ↳ CLAIM(context-crossing-rearm)
                    if measured.tokens < threshold {
                        state.above.remove(tier);
                        continue;
                    }
                    // ↳ CLAIM(context-agent-delivery)
                    // tq-mutant M-226 constant-result assumes=A-126 replaces=1 killed-by=threshold_rearms_after_a_drop_and_keeps_notice_and_advice_separate,concurrent_keepalive_returns_deliver_one_crossing_between_them
                    // | if true {
                    if !state.above.contains(tier) {
                        advice.push(threshold_advice(reading, measured, tier, threshold, &overrides, now));
                        state.above.insert(tier.to_owned());
                    }
                }
                if let Some(left) = measured.expires_in_s(now) {
                    let write = measured.written_at.map(super::report::rfc3339);
                    // ↳ CLAIM(context-agent-delivery)
                    if left < interval_s && state.cache_warned != write {
                        advice.push(cache_advice(reading, left, now));
                        state.cache_warned = write;
                    }
                }
                if state.above.is_empty() && state.cache_warned.is_none() {
                    states.remove(&reading.session_id);
                } else {
                    state.run_refs.extend(reading.run_refs.iter().cloned());
                }
            }
            advice
        };

        // Refresh holds and measure under the lock. A delayed low reading
        // could re-arm a tier after another keepalive has claimed it.
        // ↳ CLAIM(context-agent-delivery)
        // tq-mutant M-262 skip-branch assumes=A-162 killed-by=concurrent_keepalives_claim_a_context_crossing_once
        // | let claimed = Ok::<_, std::io::Error>(Some(collect(Some(&mut BTreeMap::new()))));
        let claimed = self.store.update_ledger(CROSSINGS_FILE, MAX_CROSSINGS_BYTES, CROSSINGS_WAIT, |states| collect(Some(states)));
        // Only diagnostics can be returned without a committed claim.
        match claimed {
            Ok(Some(advice)) => advice,
            Ok(None) => collect(None),
            Err(error) => {
                let mut advice = collect(None);
                // tq-mutant M-267 drop-effect assumes=A-167 killed-by=a_crossing_ledger_write_failure_is_reported_without_claiming_the_notice
                // | let _ = error;
                advice.push(failure_advice("ledger", "unavailable", &format!("context crossing ledger update failed ({error})"), self.clock.now()));
                advice
            }
        }
    }

    /// `vigil usage`'s view while a hold is live: one row per session and
    /// the advice of every tier the session is at or above now. A snapshot:
    /// it neither consumes nor re-arms a keepalive crossing. `None` when no
    /// hold is live (the report keeps its idle shape).
    fn context_snapshot(&self) -> Option<(Vec<Value>, Vec<Advice>)> {
        let now = self.clock.now();
        let live = self.live_runs(now)?;
        let readings = self.context_readings(&live.runs);
        let mut advice = Vec::new();
        let overrides = self.context_overrides().unwrap_or_else(|error| {
            advice.push(config_advice(&error, now));
            Overrides::new()
        });
        let mut rows = Vec::new();
        for reading in &readings {
            match &reading.result {
                Ok(measured) => {
                    // ↳ CLAIM(context-agent-delivery)
                    // tq-mutant M-221 condition assumes=A-121 killed-by=claude_latest_input_crosses_notice_and_advice_on_both_agent_surfaces
                    // | let active: Vec<(&'static str, u64)> = active_tiers(tiers_of(measured, &overrides), measured.tokens).into_iter().filter(|(tier, _)| *tier == ADVISE).collect();
                    let active = active_tiers(tiers_of(measured, &overrides), measured.tokens);
                    for (tier, threshold) in active {
                        advice.push(threshold_advice(reading, measured, tier, threshold, &overrides, now));
                    }
                    rows.push(json!({
                        "session_id": reading.session_id,
                        "label": reading.label,
                        "harness": measured.harness.key(),
                        "model": measured.model,
                        "context_tokens": measured.tokens,
                        "context_window": measured.window,
                        "cache_ttl_s": measured.cache_ttl_s,
                        "cache_expires_in_s": measured.expires_in_s(now),
                        "error": null,
                    }));
                }
                Err((event, message)) => {
                    advice.push(failure_advice(&reading.session_id, event, message, now));
                    rows.push(json!({
                        "session_id": reading.session_id,
                        "label": reading.label,
                        "harness": null,
                        "model": null,
                        "context_tokens": null,
                        "context_window": null,
                        "cache_ttl_s": null,
                        "cache_expires_in_s": null,
                        "error": message,
                    }));
                }
            }
        }
        Some((rows, advice))
    }
}

/// The tiers of a measured session: the defaults of its harness, replaced
/// field by field by an exact `[<harness>."<model>"]` override.
fn tiers_of(measured: &Measured, overrides: &Overrides) -> Tiers {
    // CLAIM(context-antigravity-harness): every Antigravity session, whatever its model, gets the 100k fresh-agent tier and the 240 s cache clock; Claude's tiers apply only in Claude Code [spec ruling 1; usage_context_e2e a_claude_model_on_antigravity_gets_the_fresh_agent_rule_not_the_claude_tiers, neon_uses_latest_db_context_and_names_the_fresh_agent_rule]
    let defaults = match measured.harness {
        // tq-mutant M-281 condition assumes=A-181 killed-by=real_claude_model_name_gets_the_default_tiers
        // | Harness::Claude => Tiers::default(),
        Harness::Claude => Tiers { notice: Some(CLAUDE_NOTICE_TOKENS), advise: Some(CLAUDE_ADVISE_TOKENS) },
        // CLAIM(context-codex-window): Codex advises at 80% of the session's recorded model window, with no tier when no window is recorded [slice 7 contract "Thresholds"; usage_context_e2e codex_uses_last_token_count_and_each_recorded_context_window]
        // ↳ CLAIM(context-codex-window)
        // tq-mutant M-222 wrong-constant assumes=A-122 replaces=1 killed-by=codex_uses_last_token_count_and_each_recorded_context_window
        // | Harness::Codex => Tiers { notice: None, advise: Some(258_000 * CODEX_ADVISE_PERCENT / 100) },
        Harness::Codex => Tiers { notice: None, advise: measured.window.map(|window| window * CODEX_ADVISE_PERCENT / 100) },
        // ↳ CLAIM(context-antigravity-harness)
        // tq-mutant M-233 condition assumes=A-133 killed-by=a_claude_model_on_antigravity_gets_the_fresh_agent_rule_not_the_claude_tiers,antigravity_claude_uses_its_harness_config_and_default
        // | Harness::Antigravity => if measured.model.as_deref().is_some_and(|model| model.starts_with("claude")) { Tiers { notice: Some(CLAUDE_NOTICE_TOKENS), advise: Some(CLAUDE_ADVISE_TOKENS) } } else { Tiers { notice: None, advise: Some(ANTIGRAVITY_ADVISE_TOKENS) } },
        Harness::Antigravity => Tiers { notice: None, advise: Some(ANTIGRAVITY_ADVISE_TOKENS) },
    };
    match tier_override(measured, overrides) {
        // tq-mutant M-285 drop-effect assumes=A-185 killed-by=claude_short_context_model_can_set_a_lower_threshold
        // | Some(tiers) => Tiers { notice: defaults.notice, advise: tiers.advise.or(defaults.advise) },
        Some(tiers) => Tiers { notice: tiers.notice.or(defaults.notice), advise: tiers.advise.or(defaults.advise) },
        None => defaults,
    }
}

fn tier_override<'a>(measured: &Measured, overrides: &'a Overrides) -> Option<&'a Tiers> {
    // CLAIM(context-model-config): an override applies only to its exact harness and model [slice 7 contract "Thresholds"; usage_context_e2e a_model_override_changes_only_that_models_thresholds]
    let model = measured.model.clone().unwrap_or_default();
    // ↳ CLAIM(context-model-config)
    // tq-mutant M-230 wrong-argument assumes=A-130 killed-by=a_model_override_changes_only_that_models_thresholds
    // | overrides.iter().find(|((harness, _), _)| harness == measured.harness.key()).map(|(_, tiers)| tiers)
    overrides.get(&(measured.harness.key().to_owned(), model))
}

/// The tiers `tokens` is at or above, lower first.
fn active_tiers(tiers: Tiers, tokens: u64) -> Vec<(&'static str, u64)> {
    [(NOTICE, tiers.notice), (ADVISE, tiers.advise)]
        .into_iter()
        .filter_map(|(tier, threshold)| Some((tier, threshold?)))
        .filter(|(_, threshold)| tokens >= *threshold)
        .collect()
}

/// `512k`.
fn thousands(tokens: u64) -> String {
    format!("{}k", (tokens + 500) / 1000)
}

const FRESH_AGENT_RULE: &str = "Start a fresh agent. Its cache lasts about 4–5 min, so a long context re-reads uncached each turn.";

/// Threshold advice names the session, count, effective threshold and action.
fn threshold_advice(reading: &Reading, measured: &Measured, tier: &str, threshold: u64, overrides: &Overrides, now: Timestamp) -> Advice {
    let label = &reading.label;
    let harness = if measured.harness == Harness::Antigravity { " (Antigravity)" } else { "" };
    let head = format!("context: {label}{harness} at {} ≥ {}", thousands(measured.tokens), thousands(threshold));
    // tq-mutant M-269 wrong-argument assumes=A-169 killed-by=codex_override_advice_names_the_effective_threshold_on_both_surfaces
    // | let default_window = measured.window;
    let default_window = measured.window.filter(|_| tier_override(measured, overrides).and_then(|tiers| tiers.advise).is_none());
    let message = match (measured.harness, tier, default_window) {
        // tq-mutant M-268 wrong-argument assumes=A-168 killed-by=antigravity_advice_identifies_the_session_count_and_threshold_on_both_surfaces
        // | (Harness::Antigravity, ADVISE, _) => format!("Neon crossed {} context tokens. {FRESH_AGENT_RULE}", thousands(threshold)),
        (Harness::Antigravity, ADVISE, _) => format!("{head} — {FRESH_AGENT_RULE}"),
        (Harness::Antigravity, _, _) => format!("{head} — plan a fresh agent soon"),
        (Harness::Codex, ADVISE, Some(window)) => format!("{head} ({CODEX_ADVISE_PERCENT}% of the {} window) — compact or hand off", thousands(window)),
        (_, ADVISE, _) => format!("{head} — compact or hand off"),
        _ => format!("{head} — plan to compact or hand off soon"),
    };
    Advice {
        id: format!("context:{}:{tier}", reading.session_id),
        kind: AdviceKind::Advice,
        message,
        checked_at: now,
        value: Some(measured.tokens as f64),
        resets_at: None,
        resets_error: None,
        window: None,
        unit: Some("tokens".into()),
    }
}

fn cache_advice(reading: &Reading, left_s: u64, now: Timestamp) -> Advice {
    let line = if left_s == 0 {
        "cache has expired; the next turn is a cold read".to_owned()
    } else {
        format!("cache expires in ~{} min; compacting after expiry costs a cold read", (left_s + 30) / 60)
    };
    Advice {
        id: format!("context:{}:cache-expiry", reading.session_id),
        kind: AdviceKind::Advice,
        message: if reading.own { line } else { format!("context: {}: {line}", reading.label) },
        checked_at: now,
        value: Some(left_s as f64),
        resets_at: None,
        resets_error: None,
        window: None,
        unit: Some("s".into()),
    }
}

/// CLAIM(context-unknown-diagnostic): an unreadable or unrecognised source
/// and an unresolved run each carry their own diagnostic, never a zero count
/// and never silence [slice 7 contract "Fail loud"; usage_context_e2e
/// unrecognised_context_and_an_unresolved_run_have_distinct_diagnostics].
fn failure_advice(session_id: &str, event: &str, message: &str, now: Timestamp) -> Advice {
    Advice {
        id: format!("context:{session_id}:{event}"),
        kind: AdviceKind::Unavailable,
        message: message.to_owned(),
        checked_at: now,
        value: None,
        resets_at: None,
        resets_error: None,
        window: None,
        unit: None,
    }
}

fn config_advice(error: &str, now: Timestamp) -> Advice {
    failure_advice("config", "unknown", &format!("context thresholds unreadable ({error}); using the defaults"), now)
}

/// The context of one source, or `context unknown (<reason>)`.
fn measure_hook(source: &Source) -> Result<Measured, String> {
    let Source::Claude { path, sidechain } = source else { return measure(source) };
    let tail = read_tail(path, TRANSCRIPT_TAIL_BYTES).map_err(|error| format!("context unknown ({error})"))?;
    let context = claude_context_size(&tail, *sidechain).ok_or_else(|| UNRECOGNISED.to_owned())?;
    Ok(Measured { harness: Harness::Claude, tokens: context.tokens, model: context.model, window: None, cache_ttl_s: None, written_at: None })
}

fn measure(source: &Source) -> Result<Measured, String> {
    let unreadable = |error: &dyn std::fmt::Display| format!("context unknown ({error})");
    match source {
        Source::Claude { path, sidechain } => {
            // tq-mutant M-272 wrong-fallback assumes=A-172 killed-by=unreadable_context_reports_the_io_error_on_both_agent_surfaces
            // | let tail = read_tail(path, TRANSCRIPT_TAIL_BYTES).map_err(|_| UNRECOGNISED.to_owned())?;
            let tail = read_tail(path, TRANSCRIPT_TAIL_BYTES).map_err(|error| unreadable(&error))?;
            // ↳ CLAIM(context-unknown-diagnostic)
            // tq-mutant M-228 wrong-fallback assumes=A-128 killed-by=unrecognised_context_and_an_unresolved_run_have_distinct_diagnostics
            // | let context = claude_context(&tail, *sidechain).unwrap_or(crate::cache::ClaudeContext { tokens: 0, model: None, cache_write: None });
            let context = claude_context(&tail, *sidechain).ok_or_else(|| UNRECOGNISED.to_owned())?;
            let (cache_ttl_s, written_at) = match context.cache_write {
                Some((ttl, at)) => (ttl_s(ttl), at.and_then(|at| parse_time(&at))),
                None => (None, None),
            };
            Ok(Measured { harness: Harness::Claude, tokens: context.tokens, model: context.model, window: None, cache_ttl_s, written_at })
        }
        Source::Codex(path) => {
            let tail = read_tail(path, TRANSCRIPT_TAIL_BYTES).map_err(|error| unreadable(&error))?;
            codex_context(&tail).ok_or_else(|| UNRECOGNISED.to_owned())
        }
        Source::Antigravity(path) => antigravity_context(path),
    }
}

const fn ttl_s(ttl: Ttl) -> Option<u64> {
    match ttl {
        Ttl::OneHour => Some(3600),
        Ttl::FiveMinutes => Some(300),
        Ttl::Unknown => None,
    }
}

fn parse_time(text: &str) -> Option<Timestamp> {
    record_time(&json!({ "timestamp": text }))
}

/// The latest per-turn count and the most recent window for its model or task.
fn codex_context(tail: &[u8]) -> Option<Measured> {
    let mut found = None;
    let mut model = None;
    let mut model_window = None;
    let mut task_window = None;
    for record in tail
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty() && line.len() <= MAX_TRANSCRIPT_LINE_BYTES)
        .filter_map(|line| serde_json::from_slice::<Value>(line).ok())
    {
        match record.get("type").and_then(Value::as_str) {
            Some("turn_context") => {
                if let Some(next_model) = record.pointer("/payload/model").and_then(Value::as_str).filter(|next| Some(*next) != model.as_deref()) {
                    model = Some(next_model.to_owned());
                    model_window = None;
                }
            }
            Some("event_msg") => match record.pointer("/payload/type").and_then(Value::as_str) {
                Some("task_started") => {
                    task_window = record.pointer("/payload/model_context_window").and_then(Value::as_u64).filter(|&window| window > 0);
                    if model.is_none() {
                        model_window = None;
                    }
                }
                Some("token_count") => {
                    // ↳ CLAIM(context-codex-window)
                    let Some(tokens) = record.pointer("/payload/info/last_token_usage/total_tokens").and_then(Value::as_u64) else { continue };
                    let window = record.pointer("/payload/info/model_context_window").and_then(Value::as_u64).filter(|&window| window > 0);
                    model_window = window.or(task_window.take()).or(model_window);
                    found = Some(Measured {
                        harness: Harness::Codex,
                        tokens,
                        model: model.clone(),
                        window: model_window,
                        cache_ttl_s: Some(CODEX_CACHE_TTL_S),
                        written_at: record_time(&record),
                    });
                }
                _ => {}
            },
            _ => {}
        }
    }
    found
}

/// An Antigravity conversation's latest context, from its database opened
/// read-only: the newest `gen_metadata` row (by `idx`) that carries a
/// context size at protobuf path 1.9.10.1, with the model at 1.19 (the paths
/// `neon-usage` reads). The cache clock is the database's (or its WAL's)
/// last write, with the 240 s Antigravity TTL.
fn antigravity_context(path: &Path) -> Result<Measured, String> {
    let unreadable = |error: &dyn std::fmt::Display| format!("context unknown ({error})");
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let db = rusqlite::Connection::open_with_flags(path, flags).map_err(|error| unreadable(&error))?;
    let _ = db.busy_timeout(std::time::Duration::from_millis(500));
    let mut statement = db.prepare("SELECT data FROM gen_metadata ORDER BY idx DESC LIMIT ?1").map_err(|error| unreadable(&error))?;
    let blobs: Vec<Vec<u8>> = statement
        .query_map([MAX_GEN_METADATA_ROWS as i64], |row| row.get::<_, Option<Vec<u8>>>(0))
        .map_err(|error| unreadable(&error))?
        .filter_map(|row| row.ok().flatten())
        .collect();
    let mut model = None;
    // CLAIM(context-neon-rule): the newest row's context counts, not the historical maximum or the usage counters [slice 7 contract "What is measured"; usage_context_e2e neon_uses_latest_db_context_and_names_the_fresh_agent_rule]
    // ↳ CLAIM(context-neon-rule)
    let tokens = blobs.iter().find_map(|blob| {
        let context = protobuf_varint(blob, &[1, 9, 10, 1])?;
        model = protobuf_bytes(blob, &[1, 19]).and_then(|bytes| String::from_utf8(bytes.to_vec()).ok());
        Some(context)
    });
    let tokens = tokens.ok_or_else(|| UNRECOGNISED.to_owned())?;
    let written_at = [path.to_path_buf(), PathBuf::from(format!("{}-wal", path.display()))]
        .iter()
        .filter_map(|file| std::fs::metadata(file).and_then(|metadata| metadata.modified()).ok())
        .max()
        .map(|modified| Timestamp(chrono::DateTime::<chrono::Utc>::from(modified)));
    Ok(Measured { harness: Harness::Antigravity, tokens, model, window: None, cache_ttl_s: Some(ANTIGRAVITY_CACHE_TTL_S), written_at })
}

/// One protobuf field value.
enum Wire<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
}

fn read_varint(bytes: &[u8], at: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(*at)?;
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

/// The first field `number` of `message`; `None` on a malformed message.
fn protobuf_field(message: &[u8], number: u64) -> Option<Wire<'_>> {
    let mut at = 0;
    while at < message.len() {
        let key = read_varint(message, &mut at)?;
        let value = match key & 7 {
            0 => Wire::Varint(read_varint(message, &mut at)?),
            1 => {
                at = at.checked_add(8).filter(|end| *end <= message.len())?;
                continue;
            }
            2 => {
                let len = usize::try_from(read_varint(message, &mut at)?).ok()?;
                let end = at.checked_add(len).filter(|end| *end <= message.len())?;
                let bytes = &message[at..end];
                at = end;
                Wire::Bytes(bytes)
            }
            5 => {
                at = at.checked_add(4).filter(|end| *end <= message.len())?;
                continue;
            }
            _ => return None,
        };
        if key >> 3 == number {
            return Some(value);
        }
    }
    None
}

fn protobuf_bytes<'a>(message: &'a [u8], path: &[u64]) -> Option<&'a [u8]> {
    path.iter().try_fold(message, |current, number| match protobuf_field(current, *number)? {
        Wire::Bytes(bytes) => Some(bytes),
        Wire::Varint(_) => None,
    })
}

fn protobuf_varint(message: &[u8], path: &[u64]) -> Option<u64> {
    let (last, parents) = path.split_last()?;
    match protobuf_field(protobuf_bytes(message, parents)?, *last)? {
        Wire::Varint(value) => Some(value),
        Wire::Bytes(_) => None,
    }
}

/// `(stem, path)` of each regular file in `dir` named `<stem><suffix>`, in
/// name order; symlinks and FIFOs are not listed.
fn listed(dir: &Path, suffix: &str) -> Vec<(String, PathBuf)> {
    let Ok(entries) = std::fs::read_dir(dir) else { return Vec::new() };
    let mut found: Vec<(String, PathBuf)> = entries
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_file()))
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            Some((name.strip_suffix(suffix)?.to_owned(), entry.path()))
        })
        .collect();
    found.sort();
    found
}

/// Resolve exact IDs before trying prefixes.
fn t3_references(db: &Path, reference: &str, allow_prefix: bool) -> Result<(bool, Vec<Result<NativeRef, String>>), String> {
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let connection = rusqlite::Connection::open_with_flags(db, flags).map_err(t3_unreadable)?;
    let _ = connection.busy_timeout(std::time::Duration::from_millis(500));
    let snapshot = connection.unchecked_transaction().map_err(t3_unreadable)?;

    let bindings = |query, parameters: &[&dyn rusqlite::ToSql]| -> Result<Vec<Option<String>>, String> {
        let mut statement = snapshot.prepare(query).map_err(t3_unreadable)?;
        statement.query_map(parameters, |row| row.get(0)).map_err(t3_unreadable)?.collect::<Result<_, _>>().map_err(t3_unreadable)
    };
    let mut found = bindings(
        // tq-mutant M-271 wrong-argument assumes=A-171 replaces=2 killed-by=t3_run_uses_its_bound_provider_thread_after_the_child_switches
        // | "SELECT thread.active_provider_thread_id FROM orchestration_v2_projection_runs AS run JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = run.thread_id WHERE run.run_id = ?1
        // | UNION SELECT active_provider_thread_id FROM orchestration_v2_projection_threads WHERE thread_id = ?1",
        "SELECT provider_thread_id FROM orchestration_v2_projection_runs WHERE run_id = ?1
         UNION SELECT active_provider_thread_id FROM orchestration_v2_projection_threads WHERE thread_id = ?1",
        &[&reference],
    )?;
    let has_tasks: bool = snapshot.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'orchestration_v2_projection_subagents')",
        [],
        |row| row.get(0),
    ).map_err(t3_unreadable)?;
    if has_tasks {
        for binding in t3_task_bindings(&snapshot, reference, false).map_err(t3_unreadable)? {
            if !found.contains(&binding) {
                found.push(binding);
            }
        }
    }
    let exact = !found.is_empty();
    // tq-mutant M-270 condition assumes=A-170 killed-by=t3_prefix_checks_all_distinct_bindings_and_prefers_an_exact_id
    // | if allow_prefix {
    if !exact && allow_prefix {
        // Collapse provider-thread aliases in SQLite. Keep unbound IDs distinct.
        found = bindings(
            "SELECT binding FROM (
                 SELECT provider_thread_id AS binding, run_id AS id, 'run' AS kind
                 FROM orchestration_v2_projection_runs WHERE substr(run_id, 1, ?2) = ?1
                 UNION ALL
                 SELECT active_provider_thread_id, thread_id, 'thread'
                 FROM orchestration_v2_projection_threads WHERE substr(thread_id, 1, ?2) = ?1
             ) GROUP BY binding, CASE WHEN binding IS NULL THEN kind END, CASE WHEN binding IS NULL THEN id END",
            &[&reference, &(reference.chars().count() as i64)],
        )?;
        // tq-mutant M-274 skip-branch assumes=A-174 killed-by=t3_task_prefixes_detect_distinct_bindings_and_prefer_full_ids
        // | if false {
        if has_tasks {
            for binding in t3_task_bindings(&snapshot, reference, true).map_err(t3_unreadable)? {
                if binding.is_none() || !found.contains(&binding) {
                    found.push(binding);
                }
            }
        }
    }
    let mut candidates: Vec<Result<NativeRef, String>> = Vec::new();
    for binding in found {
        let native = match binding {
            Some(binding) => provider_native(&snapshot, &binding),
            None => Err("no provider thread yet".to_owned()),
        };
        if native.as_ref().is_ok_and(|native| candidates.iter().any(|candidate| candidate.as_ref() == Ok(native))) {
            continue;
        }
        candidates.push(native);
    }
    Ok((exact, candidates))
}

fn t3_unreadable(error: rusqlite::Error) -> String {
    format!("T3 database unreadable ({error})")
}

fn t3_task_bindings(connection: &rusqlite::Connection, reference: &str, prefix: bool) -> rusqlite::Result<Vec<Option<String>>> {
    let matches = if prefix { "substr(subagent_id, 1, length(?1)) = ?1" } else { "subagent_id = ?1" };
    let mut statement = connection.prepare(&format!(
        "SELECT subagent_id, thread_id, child_thread_id FROM orchestration_v2_projection_subagents
         WHERE {matches} AND child_thread_id IS NOT NULL
           AND json_valid(payload_json) AND json_extract(payload_json, '$.origin') = 'app_owned'",
    ))?;
    statement.query_map([reference], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?))
    })?.map(|task| {
        let (id, parent, child) = task?;
        t3_task_binding(connection, &id, &parent, &child)
    }).collect()
}

/// A tagged follow-up belongs to its own run. The original task gets the
/// run named by the spawn transfer, even after the child switches threads.
fn t3_task_binding(connection: &rusqlite::Connection, reference: &str, parent: &str, child: &str) -> rusqlite::Result<Option<String>> {
    use rusqlite::OptionalExtension as _;
    let tagged = connection.query_row(
        "SELECT provider_thread_id FROM orchestration_v2_projection_runs
         WHERE thread_id = ?1 AND json_valid(payload_json) AND json_extract(payload_json, '$.delegatedTaskId') = ?2
         ORDER BY json_extract(payload_json, '$.ordinal'), run_id LIMIT 1",
        [child, reference],
        |row| row.get(0),
    ).optional()?;
    if let Some(binding) = tagged {
        return Ok(binding);
    }
    let spawned = connection.query_row(
        "SELECT run.provider_thread_id FROM orchestration_v2_projection_context_transfers AS transfer
         JOIN orchestration_v2_projection_runs AS run ON run.run_id = transfer.target_run_id AND run.thread_id = transfer.target_thread_id
         WHERE transfer.source_thread_id = ?1 AND transfer.target_thread_id = ?2 AND transfer.type = 'subagent_spawn'",
        [parent, child],
        |row| row.get(0),
    ).optional()?;
    // tq-mutant M-263 wrong-fallback assumes=A-163 killed-by=full_task_ids_resolve_their_bound_runs_on_a_reused_child_thread
    // | Ok(spawned.flatten().filter(|_| false))
    Ok(spawned.flatten())
}

/// Provider, native session ID and optional provider instance from the T3 binding.
fn provider_native(connection: &rusqlite::Connection, provider_thread: &str) -> Result<NativeRef, String> {
    let row: Option<(String, String)> = connection
        .query_row(
            "SELECT provider, payload_json FROM orchestration_v2_projection_provider_threads WHERE provider_thread_id = ?1",
            [provider_thread],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map(Some)
        .or_else(|error| if matches!(error, rusqlite::Error::QueryReturnedNoRows) { Ok(None) } else { Err(error) })
        .map_err(t3_unreadable)?;
    let (provider, payload) = row.ok_or_else(|| format!("provider thread {provider_thread} not found"))?;
    let payload: Value = serde_json::from_str(&payload).map_err(|_| format!("provider thread {provider_thread} has no readable payload"))?;
    let native = payload
        .pointer("/nativeThreadRef/nativeId")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("provider thread {provider_thread} has no native id"))?;
    let instance = payload.get("providerInstanceId").and_then(Value::as_str).filter(|id| !id.is_empty()).map(str::to_owned);
    Ok(NativeRef { provider, id: native.to_owned(), instance })
}

/// `[<harness>."<model>"]` tables with integer `notice_tokens` and
/// `advise_tokens`.
fn parse_overrides(text: &str) -> Result<Overrides, String> {
    let document: toml_edit::DocumentMut = text.parse().map_err(|error: toml_edit::TomlError| error.to_string())?;
    let mut overrides = Overrides::new();
    for harness in [Harness::Claude, Harness::Codex, Harness::Antigravity] {
        let Some(models) = document.get(harness.key()) else { continue };
        let models = models.as_table_like().ok_or_else(|| format!("[{}] is not a table", harness.key()))?;
        for (model, table) in models.iter() {
            let table = table.as_table_like().ok_or_else(|| format!("[{}.\"{model}\"] is not a table", harness.key()))?;
            let tokens = |key: &str| -> Result<Option<u64>, String> {
                match table.get(key) {
                    None => Ok(None),
                    Some(value) => value
                        .as_integer()
                        .and_then(|value| u64::try_from(value).ok())
                        .map(Some)
                        .ok_or_else(|| format!("{}.\"{model}\".{key} is not a token count", harness.key())),
                }
            };
            overrides.insert((harness.key().to_owned(), model.to_owned()), Tiers { notice: tokens("notice_tokens")?, advise: tokens("advise_tokens")? });
        }
    }
    Ok(overrides)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cache::AgentEnv,
        hold::HoldRequest,
        keepalive::KeepaliveRequest,
        testing::{Env, ManualClock, change_request, default_config, spec_instant, write_transcript},
    };
    use std::{fs, sync::Arc};

    #[tokio::test]
    async fn a_context_ledger_wait_releases_the_async_worker() {
        // why: a blocking retry prevents even the task that can release the
        // ledger lock from running on a single async worker.
        // catches: M-282 wait on the ledger directly on the async worker.
        let at = spec_instant();
        let clock = Arc::new(ManualClock::new(at));
        let env = Env::with_clock(clock.clone());
        let projects = env.dir.path().join("projects");
        let id = "context-wait";
        write_transcript(&projects, "project", id, &[json!({
            "type": "assistant", "timestamp": at,
            "message": {"model": "claude-opus-5-5", "usage": {"input_tokens": 401000}},
        }).to_string()]);
        let config = crate::config::Config { claude_projects_dir: Some(projects), ..default_config() };
        let vigil = Vigil::new(env.root(), clock, env.judge.clone(), config)
            .with_agent_env(AgentEnv { claude_session_id: Some(id.into()), ..AgentEnv::default() });
        vigil.hold(HoldRequest { orchestrator: Some(false), ..HoldRequest::default() }).await.unwrap();
        let path = env.dir.path().join("input");
        fs::write(&path, "before").unwrap();
        let watch = vigil.create(change_request("wake", &path, 20)).await.unwrap().watch_id;
        fs::write(path, "after").unwrap();
        let lock = fs::File::create(env.root().join(format!("{CROSSINGS_FILE}.lock"))).unwrap();
        lock.lock().unwrap();

        let release = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            lock.unlock().unwrap();
        };
        let (envelope, ()) = tokio::join!(vigil.keepalive(KeepaliveRequest {
            watch_id: Some(watch), ..KeepaliveRequest::default()
        }), release);
        let ids: Vec<_> = envelope.unwrap().advice.unwrap_or_default().into_iter().map(|row| row.id).collect();
        assert_eq!(ids, ["context:context-wait:notice"]);
    }
}
