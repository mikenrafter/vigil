//! Per-session burn (spec §5, R3, R9): which live sessions spent a provider
//! window in the last 15 minutes, read from bounded tails of recently written
//! Claude and Codex transcripts. Whatever observed burn the live sessions do
//! not explain is background. Mating parts: the transcript folds port
//! uw-adapters' `claude_code.rs` and `codex.rs` at 4d46bb27; the tail reader is
//! `cache::read_tail`, shared with the credit fallback.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::cache::{MAX_TRANSCRIPT_LINE_BYTES, TRANSCRIPT_TAIL_BYTES, read_tail, regular_subdirectories};
use crate::clock::Timestamp;
use crate::usage::polling::Provider;

/// Records older than this do not count toward a session's rate.
const LOOKBACK_S: i64 = 15 * 60;
/// A transcript written this recently keeps a session with an open hold live
/// past its P80 (R9).
const ACTIVE_WRITE_S: i64 = 5 * 60;
/// At most this many transcripts are opened per call, newest write first.
const MAX_SESSION_TRANSCRIPTS: usize = 20;
/// Hourly rate from a lookback count.
const LOOKBACKS_PER_HOUR: u64 = 3600 / LOOKBACK_S as u64;

/// A provider window's observed burn and fixed conversion for this lookback.
pub(crate) struct BurnWindow {
    pub(crate) provider: Provider,
    /// Tokens that spend one percentage point of this window. Zero means no
    /// conversion is known: every session then contributes 0 points and all
    /// observed burn is background.
    pub(crate) tokens_per_percent: u64,
    pub(crate) observed_pct_per_hour: f64,
}

/// Hold evidence joined to a transcript by its provider session ID.
pub(crate) struct SessionHold<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) added_at: Timestamp,
    pub(crate) p80_s: Option<u64>,
    pub(crate) ended_at: Option<Timestamp>,
}

#[derive(Debug, PartialEq, serde::Serialize)]
pub(crate) struct SessionBurn {
    pub(crate) session_id: String,
    pub(crate) tokens_per_hour: u64,
    pub(crate) window_pct_per_hour: f64,
    /// This session's points per hour over the observed window rate; 0 when
    /// no burn was observed.
    pub(crate) share_of_burn: f64,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct BurnAttribution {
    /// Live sessions with burn in the lookback, largest share first (ties by
    /// session ID).
    pub(crate) sessions: Vec<SessionBurn>,
    /// Observed burn the sessions do not explain, never negative.
    pub(crate) background_pct_per_hour: f64,
    /// `"config"`: the conversion is the fixed one the caller supplied.
    pub(crate) rate_source: &'static str,
}

/// Attribute a 15-minute lookback for one window. The caller supplies the
/// corresponding account's transcript root and the observed window rate.
/// Never fails: an unreadable root, file or line contributes nothing, and its
/// burn stays in the background.
pub(crate) fn attribute_sessions(
    transcripts: &Path,
    window: BurnWindow,
    holds: &[SessionHold<'_>],
    now: Timestamp,
) -> BurnAttribution {
    let mut lookback_tokens: BTreeMap<String, u64> = BTreeMap::new();
    for (session_id, path) in live_transcripts(transcripts, window.provider, holds, now) {
        // CLAIM(bounded-session-transcript-read): each opened transcript is read through its last 512 KiB plus one byte, and only live, recently modified files are opened [spec §5; session_burn::tests::attribution_skips_stale_files_and_reads_only_the_tail]
        // ↳ CLAIM(bounded-session-transcript-read)
        // tq-mutant M-133 wrong-constant assumes=A-33 killed-by=attribution_skips_stale_files_and_reads_only_the_tail
        // | let Ok(tail) = read_tail(&path, u64::MAX) else { continue };
        let Ok(tail) = read_tail(&path, TRANSCRIPT_TAIL_BYTES) else { continue };
        let tokens = tokens_in_lookback(window.provider, &tail, now);
        *lookback_tokens.entry(session_id).or_default() += tokens;
    }

    let mut sessions: Vec<SessionBurn> = lookback_tokens
        .into_iter()
        .filter(|(_, tokens)| *tokens > 0)
        .map(|(session_id, tokens)| {
            let tokens_per_hour = tokens.saturating_mul(LOOKBACKS_PER_HOUR);
            let window_pct_per_hour = match window.tokens_per_percent {
                0 => 0.0,
                per_percent => tokens_per_hour as f64 / per_percent as f64,
            };
            SessionBurn { session_id, tokens_per_hour, window_pct_per_hour, share_of_burn: 0.0 }
        })
        .collect();
    let observed = window.observed_pct_per_hour;
    let attributed: f64 = sessions.iter().map(|session| session.window_pct_per_hour).sum();
    // CLAIM(session-burn-share): a share is the session's points per hour over the observed window rate, not over the attributed total; the remainder is background [spec §5, R3; session_burn::tests::claude_cache_tokens_rank_sessions_and_leave_background]
    for session in &mut sessions {
        // ↳ CLAIM(session-burn-share)
        // tq-mutant M-135 wrong-fallback assumes=A-35 killed-by=claude_cache_tokens_rank_sessions_and_leave_background
        // | session.share_of_burn = share_of(session.window_pct_per_hour, attributed);
        session.share_of_burn = share_of(session.window_pct_per_hour, observed);
    }
    // ↳ CLAIM(session-burn-share)
    // tq-mutant M-134 order assumes=A-34 killed-by=claude_cache_tokens_rank_sessions_and_leave_background
    // | sessions.sort_by(|a, b| a.session_id.cmp(&b.session_id));
    sessions.sort_by(|a, b| b.share_of_burn.total_cmp(&a.share_of_burn).then_with(|| a.session_id.cmp(&b.session_id)));
    BurnAttribution {
        sessions,
        background_pct_per_hour: (observed - attributed).max(0.0),
        // CLAIM(config-rate-source): until a per-plan rate is learned (R6), the conversion is the caller's fixed one [spec R6; session_burn::tests::claude_cache_tokens_rank_sessions_and_leave_background]
        // ↳ CLAIM(config-rate-source)
        // tq-mutant M-136 wrong-constant assumes=A-36 killed-by=claude_cache_tokens_rank_sessions_and_leave_background
        // | rate_source: "learned",
        rate_source: "config",
    }
}

/// `part` over `whole`; 0 when nothing was observed.
fn share_of(part: f64, whole: f64) -> f64 {
    if whole > 0.0 { part / whole } else { 0.0 }
}

/// The live sessions' transcripts under `root`, newest write first, at most
/// `MAX_SESSION_TRANSCRIPTS`. Decided from directory metadata alone: nothing
/// is opened here.
fn live_transcripts(root: &Path, provider: Provider, holds: &[SessionHold<'_>], now: Timestamp) -> Vec<(String, PathBuf)> {
    let candidates = match provider {
        // Claude: `<root>/<project>/<session>.jsonl`, one level deep, so never `subagents/`.
        Provider::Claude => transcript_files(&regular_subdirectories(root), claude_session_id),
        // Codex: `<root>/YYYY/MM/DD/rollout-<time>-<session>.jsonl`.
        Provider::Codex => codex_transcripts(root),
        Provider::Gemini => Vec::new(),
    };
    let now_s = now.0.timestamp();
    let mut live: Vec<(i64, String, PathBuf)> = candidates
        .into_iter()
        .filter(|(modified_s, session_id, _)| {
            let written_s_ago = now_s - modified_s;
            // CLAIM(session-lookback): a file last written before the lookback holds no record inside it, so it is never opened [spec §5; session_burn::tests::attribution_skips_stale_files_and_reads_only_the_tail]
            // ↳ CLAIM(session-lookback)
            // tq-mutant M-138 constant-result assumes=A-38 killed-by=attribution_skips_stale_files_and_reads_only_the_tail
            // | true
            written_s_ago <= LOOKBACK_S && is_live(written_s_ago, session_id, holds, now)
        })
        .collect();
    live.sort_by(|a, b| b.cmp(a));
    live.truncate(MAX_SESSION_TRANSCRIPTS);
    live.into_iter().map(|(_, session_id, path)| (session_id, path)).collect()
}

/// R9 liveness, holds only (UWT-10). A session is live only through an open
/// hold item: while its transcript is recent or the hold is younger than its
/// P80. An open hold past its P80 (or with no P80) on a quiet transcript is
/// a crashed or forgotten agent and does not count. A session with no open
/// item is background however recently it wrote.
fn is_live(written_s_ago: i64, session_id: &str, holds: &[SessionHold<'_>], now: Timestamp) -> bool {
    // CLAIM(transcript-activity): a transcript written in the last five minutes keeps a session with an open hold live past its P80 [spec R9; session_burn::tests::lookback_and_recent_activity_use_separate_clocks]
    // ↳ CLAIM(transcript-activity)
    // tq-mutant M-137 constant-result assumes=A-37 killed-by=lookback_and_recent_activity_use_separate_clocks
    // | let recently_written = true;
    let recently_written = written_s_ago <= ACTIVE_WRITE_S;
    // tq-mutant M-142 skip-branch assumes=A-42 killed-by=ended_hold_cannot_extend_quiet_session_liveness,a_closed_hold_ends_liveness_despite_a_recent_transcript
    // | let open: Vec<&SessionHold<'_>> = holds.iter().filter(|hold| hold.session_id == session_id).collect();
    let open: Vec<&SessionHold<'_>> = holds.iter().filter(|hold| hold.session_id == session_id && hold.ended_at.is_none()).collect();
    // CLAIM(holds-only-live-burn): only an open hold item makes a session live; a session without one, or whose items are all closed, stays in the background however recent its transcript, so an ended agent leaves the forecast within one poll [spec UWT-10, R3 floor; session_burn::tests::a_recent_transcript_without_an_open_item_does_not_add_live_burn, session_burn::tests::a_closed_hold_ends_liveness_despite_a_recent_transcript]
    // ↳ CLAIM(holds-only-live-burn)
    // tq-mutant M-209 wrong-fallback assumes=A-109 replaces=5 killed-by=a_recent_transcript_without_an_open_item_does_not_add_live_burn
    // | if open.is_empty() { return recently_written && !holds.iter().any(|hold| hold.session_id == session_id); }
    if open.is_empty() {
        // tq-mutant M-159 wrong-fallback assumes=A-59 killed-by=a_closed_hold_ends_liveness_despite_a_recent_transcript
        // | return recently_written;
        return false;
    }
    // CLAIM(quiet-open-session): a quiet session counts only while an open hold on it is younger than its P80 [spec R9; session_burn::tests::lookback_and_recent_activity_use_separate_clocks, session_burn::tests::an_open_hold_past_its_p80_does_not_keep_a_quiet_session_live]
    let held_within_p80 = open.iter().any(|hold| {
        let p80_s = hold.p80_s.map_or(0, |p80_s| i64::try_from(p80_s).unwrap_or(i64::MAX));
        // ↳ CLAIM(quiet-open-session)
        // tq-mutant M-140 wrong-constant assumes=A-40 killed-by=an_open_hold_past_its_p80_does_not_keep_a_quiet_session_live
        // | now.secs_since(hold.added_at) < i64::MAX
        now.secs_since(hold.added_at) < p80_s
    });
    // ↳ CLAIM(quiet-open-session)
    // tq-mutant M-139 skip-branch assumes=A-39 killed-by=lookback_and_recent_activity_use_separate_clocks
    // | recently_written
    recently_written || held_within_p80
}

/// Codex rollouts under `root` (`YYYY/MM/DD/rollout-<time>-<session>.jsonl`)
/// as `(mtime in whole seconds, session ID, path)`, from directory metadata
/// alone. Shared with the context reading (slice 7).
pub(crate) fn codex_transcripts(root: &Path) -> Vec<(i64, String, PathBuf)> {
    let days: Vec<PathBuf> = regular_subdirectories(root)
        .iter()
        .flat_map(|year| regular_subdirectories(year))
        .flat_map(|month| regular_subdirectories(&month))
        .collect();
    transcript_files(&days, codex_session_id)
}

/// `(mtime in whole seconds, session ID, path)` for each regular `*.jsonl`
/// file directly in `dirs` whose name yields a session ID.
fn transcript_files(dirs: &[PathBuf], session_id_of: fn(&str) -> Option<&str>) -> Vec<(i64, String, PathBuf)> {
    let mut found = Vec::new();
    for dir in dirs {
        let Ok(entries) = std::fs::read_dir(dir) else { continue };
        for entry in entries.filter_map(Result::ok) {
            let path = entry.path();
            // Regular files only: a symlink or FIFO is never opened (S8).
            if path.extension().is_none_or(|extension| extension != "jsonl") || !entry.file_type().is_ok_and(|kind| kind.is_file()) {
                continue;
            }
            let Some(session_id) = path.file_stem().and_then(|stem| stem.to_str()).and_then(session_id_of) else { continue };
            let Ok(modified) = entry.metadata().and_then(|metadata| metadata.modified()) else { continue };
            let modified_s = modified.duration_since(std::time::UNIX_EPOCH).map_or(0, |elapsed| elapsed.as_secs() as i64);
            found.push((modified_s, session_id.to_string(), path));
        }
    }
    found
}

fn claude_session_id(stem: &str) -> Option<&str> {
    Some(stem).filter(|stem| is_uuid(stem))
}

/// `rollout-<time>-<uuid>`: the session ID is the trailing UUID.
fn codex_session_id(stem: &str) -> Option<&str> {
    let named = stem.strip_prefix("rollout-")?;
    Some(named.get(named.len().checked_sub(36)?..)?).filter(|id| is_uuid(id))
}

fn is_uuid(text: &str) -> bool {
    text.len() == 36
        && text.char_indices().all(|(index, character)| match index {
            8 | 13 | 18 | 23 => character == '-',
            _ => character.is_ascii_hexdigit(),
        })
}

/// Tokens in the records of `tail` timestamped within the lookback ending at
/// `now`, both ends inclusive. Lines that are too long, partial or not usage
/// records count nothing.
fn tokens_in_lookback(provider: Provider, tail: &[u8], now: Timestamp) -> u64 {
    tail.split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty() && line.len() <= MAX_TRANSCRIPT_LINE_BYTES)
        // CLAIM(transcript-append-boundary): a torn JSONL append leaves earlier complete records usable
        // [appended_codex_record_counts_once_after_completion].
        // tq-mutant M-141 wrong-fallback assumes=A-41 replaces=1 killed-by=appended_codex_record_counts_once_after_completion
        // | .map(serde_json::from_slice::<Value>)
        // | .collect::<Result<Vec<_>, _>>()
        // | .unwrap_or_default()
        // | .into_iter()
        .filter_map(|line| serde_json::from_slice::<Value>(line).ok())
        .filter_map(|record| {
            let at = record_time(&record)?;
            let age_s = now.secs_since(at);
            // ↳ CLAIM(session-lookback)
            // tq-mutant M-132 boundary assumes=A-32 killed-by=lookback_and_recent_activity_use_separate_clocks
            // | if !(0..=LOOKBACK_S + 1).contains(&age_s) {
            if !(0..=LOOKBACK_S).contains(&age_s) {
                return None;
            }
            match provider {
                Provider::Claude => claude_tokens(&record),
                Provider::Codex => codex_tokens(&record),
                Provider::Gemini => None,
            }
        })
        .fold(0, u64::saturating_add)
}

pub(crate) fn record_time(record: &Value) -> Option<Timestamp> {
    let text = record.get("timestamp")?.as_str()?;
    let parsed = chrono::DateTime::parse_from_rfc3339(text).ok()?;
    Some(Timestamp(parsed.with_timezone(&chrono::Utc)))
}

/// CLAIM(claude-token-accounting): a Claude usage record spends input, cache-read, cache-creation and output tokens; one without `input_tokens` is not a usage record [uw-adapters claude_code.rs:1098 at 4d46bb27; session_burn::tests::claude_cache_tokens_rank_sessions_and_leave_background]
fn claude_tokens(record: &Value) -> Option<u64> {
    let usage = record.pointer("/message/usage")?;
    let count = |field: &str| usage.get(field).and_then(Value::as_u64).unwrap_or_default();
    let input = usage.get("input_tokens")?.as_u64()?;
    // ↳ CLAIM(claude-token-accounting)
    // tq-mutant M-130 wrong-constant assumes=A-30 killed-by=claude_cache_tokens_rank_sessions_and_leave_background
    // | let cache = count("cache_read_input_tokens");
    let cache = count("cache_read_input_tokens").saturating_add(count("cache_creation_input_tokens"));
    Some(input.saturating_add(cache).saturating_add(count("output_tokens")))
}

/// CLAIM(codex-turn-accounting): a Codex `token_usage_record` spends its per-response `payload.usage.total_tokens`, never the thread's lifetime total [uw-adapters codex.rs:820 at 4d46bb27; session_burn::tests::codex_counts_turn_usage_in_nested_rollouts]
fn codex_tokens(record: &Value) -> Option<u64> {
    if record.get("type")?.as_str()? != "token_usage_record" {
        return None;
    }
    // ↳ CLAIM(codex-turn-accounting)
    // tq-mutant M-131 wrong-constant assumes=A-31 killed-by=codex_counts_turn_usage_in_nested_rollouts
    // | record.pointer("/payload/thread_token_usage/total_tokens")?.as_u64()
    record.pointer("/payload/usage/total_tokens")?.as_u64()
}

#[cfg(test)]
mod tests;
