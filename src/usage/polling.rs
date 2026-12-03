//! Provider usage probes, the bounded usage history, and the polling gate.
//!
//! Three parts, each with one entry point:
//!
//! * [`decode`] turns one provider response into window samples. A port of
//!   usagewindow's uw-adapters decoders at pin 4d46bb27 (`claude_code.rs`
//!   `UsageResponse`, `codex.rs` `fetch_usage`, `antigravity.rs`
//!   `parse_usage_tsv`), except that an invalid percentage fails the probe
//!   instead of being clamped or skipped.
//! * [`probe_command`] runs a probe process bounded in time and output, and
//!   kills its whole process group (S7, as `credit.rs` does for `uw`).
//! * [`UsageStore`] keeps `<root>/usage-state.json`: per (provider, account)
//!   the last poll time and any running outage, and per window the samples
//!   of its two latest reset instances. [`UsageStore::refresh`] polls only
//!   while a hold is live, at most once per [`POLL_INTERVAL_S`] per account
//!   across processes, under `credit.lock`. Readers see a sample for at most
//!   [`CACHE_LIFETIME_S`], and an account whose latest poll failed reads as
//!   unknown with that poll's error.
//!
//! Mating parts: the estimator in `usage.rs` consumes [`UsageStore::history`];
//! `Store::save_usage_state` publishes poll outcomes, and
//! `Store::save_usage_failure` publishes a masked generation through a
//! second staging path. `live.rs` supplies the probes. Usage, advice and
//! credit all read through [`UsageStore::snapshot`].

use super::{WindowSample, same_instance};
use crate::{
    clock::Timestamp,
    meter::MeteredFile,
    process::{GroupGuard, lead_own_group},
    store::Store,
    watch::{FireRule, WatchStatus},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{future::Future, io, io::Read as _, process::Stdio, sync::{Arc, Mutex}, time::Duration};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Provider {
    Claude,
    Codex,
    Gemini,
}

impl Provider {
    /// The windows every account of this provider has, before any poll
    /// says so: Claude's 5-hour and weekly windows, the two `decode_claude`
    /// maps [CLAIM(claude-window-mapping)]. Empty for a provider whose
    /// windows only its replies tell (Codex, Gemini).
    pub(crate) fn known_windows(self) -> Vec<Window> {
        match self {
            Provider::Claude => vec![Window::Rolling(300), Window::Rolling(10_080)],
            Provider::Codex | Provider::Gemini => Vec::new(),
        }
    }
}

/// A provider window: rolling windows by length in minutes, anything the
/// decoder cannot place by length under the provider's own label.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Window {
    Rolling(u32),
    Named(String),
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Account<'a> {
    pub(crate) provider: Provider,
    pub(crate) id: &'a str,
}

/// One poll's samples, or the reason it produced none.
pub(crate) type ProbeResult = Result<Vec<(Window, WindowSample)>, String>;

/// How long the latest poll of an account blocks the next one.
pub(crate) const POLL_INTERVAL_S: i64 = 240;

/// How long a sample is served as current: two poll intervals [spec R2].
pub(crate) const CACHE_LIFETIME_S: i64 = 2 * POLL_INTERVAL_S;

/// Consecutive failed polls after which the outage is announced once.
pub(crate) const BROKEN_AFTER: u32 = 3;

/// The largest usage state a reader consumes. The retention below keeps a
/// state of a few accounts far under this; a larger file is not usage state.
pub(crate) const MAX_STATE_BYTES: u64 = 256 * 1024;

/// The largest probe output read; one byte more proves it too long.
pub(crate) const MAX_PROBE_OUTPUT_BYTES: usize = 64 * 1024;

/// Reset instances kept per (provider, account, window) [spec UWT-5].
const INSTANCES_KEPT: usize = 2;

/// Samples kept per reset instance: its first and its newest. The first keeps
/// the whole-instance rate's anchor; the newest cover the short lookback.
const SAMPLES_PER_INSTANCE: usize = 12;

/// The legacy marker file, read only for pre-migration state.
const UNPUBLISHED_FILE: &str = "usage-unpublished.json";

/// The largest unpublished-refresh file read.
const MAX_UNPUBLISHED_BYTES: u64 = 16 * 1024;

/// The longest probe error kept in the state file.
const MAX_ERROR_BYTES: usize = 300;

/// Why a window that the latest successful poll left out has no reading.
const UNREPORTED: &str = "the latest poll did not report this window";

/// Decode one provider response, observed at `now`.
///
/// Errors: a body that is not the provider's shape, a provider error, no
/// windows, an unparseable reset, or any used percentage outside 0..=100
/// (CLAIM(valid-used-percent)). One bad window fails the whole probe, so a
/// format change is reported instead of leaving that window's old sample in
/// place.
pub(crate) fn decode(provider: Provider, body: &str, now: Timestamp) -> ProbeResult {
    let rows = match provider {
        Provider::Claude => decode_claude(body, now)?,
        Provider::Codex => decode_codex(body, now)?,
        Provider::Gemini => decode_gemini(body, now)?,
    };
    if rows.is_empty() {
        return Err(format!("no usage windows in the {provider:?} response"));
    }
    Ok(rows)
}

fn decode_claude(body: &str, now: Timestamp) -> ProbeResult {
    let response = json_response(body, "Claude")?;
    let mut rows = Vec::new();
    // CLAIM(claude-window-mapping): `five_hour` is the 300-minute window and
    // `seven_day` the 10,080-minute window [uw-adapters claude_code.rs
    // `UsageResponse` at 4d46bb27; claude_maps_five_hour_and_weekly_utilization].
    // ↳ CLAIM(claude-window-mapping)
    // tq-mutant M-110 swapped-operands assumes=A-10 killed-by=claude_maps_five_hour_and_weekly_utilization
    // | for (field, minutes) in [("seven_day", 300), ("five_hour", 10_080)] {
    for (field, minutes) in [("five_hour", 300), ("seven_day", 10_080)] {
        let Some(window) = response.get(field).filter(|window| !window.is_null()) else {
            continue;
        };
        let used = window
            .get("utilization")
            .and_then(Value::as_f64)
            .ok_or_else(|| format!("Claude {field} has no numeric utilization"))?;
        let resets_at = match window.get("resets_at") {
            None | Some(Value::Null) => None,
            Some(Value::String(text)) => Some(parse_rfc3339(text)?),
            Some(other) => return Err(format!("Claude {field} reset is not a time: {other}")),
        };
        rows.push((Window::Rolling(minutes), observation(now, used, resets_at)?));
    }
    Ok(rows)
}

fn decode_codex(body: &str, now: Timestamp) -> ProbeResult {
    let response = json_response(body, "Codex")?;
    let result = response
        .get("result")
        .ok_or("Codex rate-limit response has no result")?;
    let limits = result
        .pointer("/rateLimitsByLimitId/codex")
        .or_else(|| result.get("rateLimits"))
        .ok_or("Codex rate-limit response has no rateLimits")?;
    let mut rows = Vec::new();
    for slot in ["primary", "secondary"] {
        // An explicit null is a plan without that window.
        let Some(limit) = limits.get(slot).filter(|limit| !limit.is_null()) else {
            continue;
        };
        // CLAIM(codex-window-duration): the window is named by its reported
        // duration, not by its RPC slot; a weekly-only plan reports the weekly
        // window as primary [uw-adapters codex.rs `fetch_usage` at 4d46bb27;
        // codex_window_duration_wins_over_rpc_slot].
        // ↳ CLAIM(codex-window-duration)
        // tq-mutant M-111 wrong-fallback assumes=A-11 replaces=5 killed-by=codex_window_duration_wins_over_rpc_slot
        // | let window = Window::Rolling(if slot == "primary" { 300 } else { 10_080 });
        let window = match limit.get("windowDurationMins").and_then(Value::as_u64) {
            Some(minutes) => Window::Rolling(u32::try_from(minutes).unwrap_or(u32::MAX)),
            // Unknown duration: keep the window apart rather than fail the probe.
            None => Window::Named(format!("codex-{slot}")),
        };
        let used = limit
            .get("usedPercent")
            .and_then(Value::as_f64)
            .ok_or_else(|| format!("Codex {slot} has no numeric usedPercent"))?;
        let resets_at = match limit.get("resetsAt") {
            None | Some(Value::Null) => None,
            Some(seconds) => Some(
                seconds
                    .as_i64()
                    .and_then(|seconds| chrono::DateTime::from_timestamp(seconds, 0))
                    .map(Timestamp)
                    .ok_or_else(|| format!("Codex {slot} reset is not a Unix time: {seconds}"))?,
            ),
        };
        rows.push((window, observation(now, used, resets_at)?));
    }
    Ok(rows)
}

pub(super) const GEMINI_POOL: &str = "Gemini Models";
pub(super) const THIRD_PARTY_POOL: &str = "Claude and GPT models";

/// `agy --print /usage` output: tab-separated pool, label, percent remaining,
/// reset (RFC 3339, or `N/A`, `-` or empty for none). Other lines are skipped.
fn decode_gemini(body: &str, now: Timestamp) -> ProbeResult {
    let lower = body.to_ascii_lowercase();
    if lower.contains("authentication required") || lower.contains("authentication failed") {
        return Err("Antigravity authentication required".into());
    }
    let mut rows = Vec::new();
    for line in body.lines() {
        let columns: Vec<&str> = line.trim().split('\t').map(str::trim).collect();
        let &[pool, label, percent, reset] = columns.as_slice() else {
            continue;
        };
        if pool.is_empty() || label.is_empty() {
            continue;
        }
        let remaining: f64 = percent
            .strip_suffix('%')
            .unwrap_or(percent)
            .trim()
            .parse()
            .map_err(|_| format!("Antigravity {pool} {label}: {percent} is not a percentage"))?;
        // CLAIM(gemini-used-percent): Antigravity reports quota remaining; the
        // estimator takes quota used [uw-adapters antigravity.rs
        // `parse_usage_tsv` at 4d46bb27; gemini_remaining_percent_becomes_used_percent].
        // ↳ CLAIM(gemini-used-percent)
        // tq-mutant M-112 wrong-constant assumes=A-12 killed-by=gemini_remaining_percent_becomes_used_percent
        // | let used = remaining;
        let used = 100.0 - remaining;
        let resets_at = match reset {
            "" | "-" | "N/A" => None,
            text => Some(parse_rfc3339(text)?),
        };
        let window = match (pool, label) {
            (GEMINI_POOL, "Five Hour Limit Remaining") => Window::Rolling(300),
            (GEMINI_POOL, "Weekly Limit Remaining") => Window::Rolling(10_080),
            (pool, label) => Window::Named(format!("{pool}: {label}")),
        };
        rows.push((window, observation(now, used, resets_at)?));
    }
    Ok(rows)
}

/// A JSON body, or its provider error as the probe error.
fn json_response(body: &str, provider: &str) -> Result<Value, String> {
    let response: Value = serde_json::from_str(body)
        .map_err(|error| format!("{provider} usage response is not JSON: {error}"))?;
    match response.get("error") {
        Some(error) if !error.is_null() => Err(format!("{provider} usage read failed: {error}")),
        _ => Ok(response),
    }
}

fn parse_rfc3339(text: &str) -> Result<Timestamp, String> {
    chrono::DateTime::parse_from_rfc3339(text)
        .map(|at| Timestamp(at.with_timezone(&chrono::Utc)))
        .map_err(|_| format!("reset {text} is not an RFC 3339 time"))
}

/// CLAIM(valid-used-percent): a sample's used percentage is finite and within
/// 0..=100. Outside it the probe fails: a clamp would show an invalid reading
/// as an empty or a full window, and NaN would poison the estimator's rates
/// [slice 1 green report, NaN row; invalid_percentages_do_not_become_samples].
fn observation(at: Timestamp, used: f64, resets_at: Option<Timestamp>) -> Result<WindowSample, String> {
    // ↳ CLAIM(valid-used-percent)
    // tq-mutant M-113 condition assumes=A-13 killed-by=invalid_percentages_do_not_become_samples
    // | if used.is_finite() {
    if (0.0..=100.0).contains(&used) {
        // tq-mutant M-276 wrong-fallback assumes=A-176 replaces=2 killed-by=claude_reset_equal_to_observation_is_unset,codex_past_reset_is_unset,antigravity_untouched_pool_has_no_reset
        // | return Ok(WindowSample { at, used_pct: used as f32, resets_at });
        let resets_at = resets_at.filter(|reset| *reset > at);
        Ok(WindowSample { at, used_pct: used as f32, resets_at })
    } else {
        Err(format!("used percentage {used} is outside 0..=100"))
    }
}

/// Run `command` as a probe: no stdin, stdout read through
/// [`MAX_PROBE_OUTPUT_BYTES`], stderr discarded, all within `timeout`.
///
/// Errors (as text for the outage record): the command cannot start, the
/// output is too long or not UTF-8, the exit status is not success, or the
/// timeout passed first.
///
/// CLAIM(usage-probe-process-group): the probe leads its own process group,
/// and the whole group is killed when the probe ends, times out, or this
/// future is dropped, so a descendant holding stdout open cannot outlive it
/// [S7, `process.rs`; timed_out_probe_kills_a_child_that_outlived_its_parent].
pub(crate) async fn probe_command(
    command: &mut tokio::process::Command,
    timeout: Duration,
) -> Result<String, String> {
    probe_command_fed(command, None, timeout).await
}

/// [`probe_command`] with `input` written to the probe's stdin and then
/// closed, so a secret reaches the probe without its command line or
/// environment. `None` gives no stdin, as [`probe_command`].
pub(crate) async fn probe_command_fed(
    command: &mut tokio::process::Command,
    input: Option<&[u8]>,
    timeout: Duration,
) -> Result<String, String> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let program = command.as_std().get_program().to_string_lossy().into_owned();
    command
        .stdin(if input.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    lead_own_group(command);
    let mut child = command
        .spawn()
        .map_err(|error| format!("cannot start {program}: {error}"))?;
    let mut guard = GroupGuard::of(&child);
    let mut stdout = child.stdout.take().ok_or("probe stdout is not piped")?;
    let stdin = child.stdin.take();
    let run = async {
        if let (Some(mut stdin), Some(input)) = (stdin, input) {
            stdin
                .write_all(input)
                .await
                .map_err(|error| format!("writing to {program}: {error}"))?;
        }
        let mut output = Vec::new();
        (&mut stdout)
            .take(MAX_PROBE_OUTPUT_BYTES as u64 + 1)
            .read_to_end(&mut output)
            .await
            .map_err(|error| format!("reading {program}: {error}"))?;
        if output.len() > MAX_PROBE_OUTPUT_BYTES {
            return Err(format!("{program} wrote more than {MAX_PROBE_OUTPUT_BYTES} bytes"));
        }
        let status = child
            .wait()
            .await
            .map_err(|error| format!("waiting for {program}: {error}"))?;
        if !status.success() {
            return Err(format!("{program} exited with {status}"));
        }
        String::from_utf8(output).map_err(|_| format!("{program} wrote non-UTF-8 output"))
    };
    let outcome = tokio::time::timeout(timeout, run)
        .await
        .unwrap_or_else(|_| Err(format!("{program} timed out after {} ms", timeout.as_millis())));
    // ↳ CLAIM(usage-probe-process-group)
    // tq-mutant M-120 wrong-fallback assumes=A-20 replaces=1 killed-by=timed_out_probe_kills_a_child_that_outlived_its_parent
    // | guard.disarm();
    // | let _ = child.start_kill();
    guard.kill_now();
    outcome
}

#[derive(Debug)]
pub(crate) enum Reading {
    Known(WindowSample),
    Unknown(String),
}

/// One row of [`UsageStore::rows`]. `provider` and `account` are `None` only
/// for an unreadable state file, `window` for an account with no window yet.
#[derive(Debug)]
pub(crate) struct UsageRow {
    pub(crate) provider: Option<Provider>,
    pub(crate) account: Option<String>,
    pub(crate) window: Option<Window>,
    pub(crate) reading: Reading,
}

/// `<root>/usage-state.json`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct UsageState {
    /// Ledgers written before generation tracking decode as generation zero.
    #[serde(default)]
    generation: u64,
    #[serde(default)]
    accounts: Vec<AccountState>,
    /// Absent in the legacy format. An empty list is a committed generation
    /// with no publication failures, even if the old marker file remains.
    #[serde(default)]
    unpublished: Option<Vec<UnpublishedRefresh>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct AccountState {
    provider: Provider,
    id: String,
    /// The latest poll, successful or not.
    polled_at: Timestamp,
    /// Set while the latest polls failed; cleared by a success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    outage: Option<Outage>,
    #[serde(default)]
    windows: Vec<WindowHistory>,
}

/// A refresh whose outcome could not be written to the state file. Its windows read as unknown with `error` until a poll is published
/// (CLAIM(unpublished-refresh-unknown)).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct UnpublishedRefresh {
    provider: Provider,
    id: String,
    at: Timestamp,
    error: String,
}

impl UnpublishedRefresh {
    fn account(&self) -> Account<'_> {
        Account { provider: self.provider, id: &self.id }
    }

    fn is(&self, account: Account<'_>) -> bool {
        self.provider == account.provider && self.id == account.id
    }
}

#[derive(Debug, Default)]
struct PublicationState {
    highest_generation: Option<u64>,
    failures: Vec<UnpublishedRefresh>,
}

impl PublicationState {
    fn observe(&mut self, state: &UsageState) {
        // With no prior observation, the first readable generation establishes
        // the baseline [S22; r5_missing_path_recovery_does_not_supersede_failed_publication].
        // tq-mutant M-261 condition assumes=A-161 killed-by=r4_read_recovery_alone_does_not_supersede_failed_publication,r5_missing_path_recovery_does_not_supersede_failed_publication,r5_clock_rollback_recovery_does_not_supersede_failed_publication
        // | if self.highest_generation.is_none_or(|seen| state.generation > seen) {
        if self.highest_generation.is_some_and(|seen| state.generation > seen) {
            self.failures.clear();
        } else {
            self.failures.retain(|failure| state.unpublished(failure.account()) != Some(failure));
        }
        self.highest_generation = self.highest_generation.max(Some(state.generation));
    }

    fn published(&mut self, generation: u64) {
        self.highest_generation = Some(generation);
        self.failures.clear();
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct PublicationFailures(Arc<Mutex<PublicationState>>);

impl PublicationFailures {
    fn lock(&self) -> std::sync::MutexGuard<'_, PublicationState> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Outage {
    /// The first failed poll of the run.
    since: Timestamp,
    failures: u32,
    /// The latest poll's error.
    error: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct WindowHistory {
    window: Window,
    /// Oldest first; at most [`INSTANCES_KEPT`] reset instances.
    samples: Vec<WindowSample>,
    /// Set when the account's latest successful poll did not report this
    /// window; cleared when a poll reports it again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    unreported: bool,
}

impl AccountState {
    fn is(&self, account: Account<'_>) -> bool {
        self.provider == account.provider && self.id == account.id
    }


    /// The window's latest sample, or why there is none to show (see
    /// [`UsageStore::read`]).
    fn reading(&self, window: &Window, now: Timestamp) -> Reading {
        // CLAIM(failure-is-unknown): after a failed poll every window of the
        // account reads as unknown with that poll's error, even while its
        // last sample is within the cache lifetime [spec §1, R1;
        // failed_refresh_replaces_a_fresh_reading_with_its_error].
        // ↳ CLAIM(failure-is-unknown)
        // tq-mutant M-114 wrong-fallback assumes=A-14 killed-by=failed_refresh_replaces_a_fresh_reading_with_its_error,rows_list_every_window_and_a_failed_poll_hides_its_numbers
        // | if let Some(outage) = self.outage.as_ref().filter(|_| self.samples(window).is_empty()) {
        if let Some(outage) = &self.outage {
            return Reading::Unknown(outage.error.clone());
        }
        if self.windows.iter().any(|history| &history.window == window && history.unreported) {
            return Reading::Unknown(UNREPORTED.into());
        }
        let Some(latest) = self.samples(window).last() else {
            return Reading::Unknown("no sample".into());
        };
        // CLAIM(reset-ends-reading): a sample describes its window instance
        // only until that instance's reset; at or after the recorded reset the
        // window reads as unknown until a new sample arrives, however fresh
        // the sample [module review S2;
        // a_sample_read_after_its_own_reset_is_unknown].
        // ↳ CLAIM(reset-ends-reading)
        // tq-mutant M-241 skip-branch assumes=A-141 killed-by=a_sample_read_after_its_own_reset_is_unknown
        // | if let Some(reset) = None::<Timestamp> {
        if let Some(reset) = latest.resets_at.filter(|reset| now >= *reset) {
            return Reading::Unknown(format!("window reset at {}; no sample since", rfc3339(reset)));
        }
        // CLAIM(cache-freshness): a sample is current for CACHE_LIFETIME_S
        // inclusive, then unknown [spec R2 ceiling;
        // a_cache_read_expires_only_after_two_poll_intervals].
        // ↳ CLAIM(cache-freshness)
        // tq-mutant M-117 wrong-constant assumes=A-17 killed-by=a_cache_read_expires_only_after_two_poll_intervals,r3_unwritable_state_warns_the_writer_and_bounds_other_readers
        // | if now <= latest.at.plus_secs(u64::MAX) {
        if now <= latest.at.plus_secs(CACHE_LIFETIME_S.unsigned_abs()) {
            Reading::Known(*latest)
        } else {
            Reading::Unknown(format!(
                "sample from {} is past the {CACHE_LIFETIME_S} s cache lifetime",
                rfc3339(latest.at),
            ))
        }
    }

    fn samples(&self, window: &Window) -> &[WindowSample] {
        self.windows
            .iter()
            .find(|history| &history.window == window)
            .map_or(&[], |history| &history.samples)
    }
}

impl UsageState {
    fn encode_next(&mut self) -> io::Result<Vec<u8>> {
        self.generation = self.generation.checked_add(1)
            .ok_or_else(|| io::Error::other("usage state generation exhausted"))?;
        let bytes = serde_json::to_vec(self)?;
        if bytes.len() as u64 > MAX_STATE_BYTES {
            return Err(io::Error::other(format!("usage state of {} bytes exceeds the {MAX_STATE_BYTES}-byte read limit", bytes.len())));
        }
        Ok(bytes)
    }

    fn account(&self, account: Account<'_>) -> Option<&AccountState> {
        self.accounts.iter().find(|state| state.is(account))
    }

    fn unpublished(&self, account: Account<'_>) -> Option<&UnpublishedRefresh> {
        self.unpublished.iter().flatten().find(|mark| mark.is(account))
    }

    fn last_attempt(&self, account: Account<'_>) -> Option<Timestamp> {
        // ↳ CLAIM(account-poll-cadence)
        // tq-mutant M-123 skip-branch assumes=A-23 killed-by=a_failed_attempt_uses_the_same_shared_poll_interval
        // | let polled_at = self.account(account).filter(|state| state.outage.is_none()).map(|state| state.polled_at);
        let polled_at = self.account(account).map(|state| state.polled_at);
        // tq-mutant M-255 wrong-argument assumes=A-155 killed-by=r2_failed_publication_still_counts_as_an_attempt
        // | polled_at
        self.unpublished(account).map(|mark| mark.at).or(polled_at)
    }

    fn mark_unpublished(&mut self, mark: UnpublishedRefresh) {
        let marks = self.unpublished.get_or_insert_default();
        marks.retain(|older| !older.is(mark.account()));
        marks.push(mark);
    }

    /// Record one poll's outcome. Returns the outage line on the poll that
    /// makes the run of failures reach [`BROKEN_AFTER`], and only that one.
    fn record(&mut self, account: Account<'_>, now: Timestamp, outcome: ProbeResult) -> Option<String> {
        let index = match self.accounts.iter().position(|state| state.is(account)) {
            Some(index) => index,
            None => {
                self.accounts.push(AccountState {
                    provider: account.provider,
                    id: account.id.to_owned(),
                    polled_at: now,
                    outage: None,
                    windows: Vec::new(),
                });
                self.accounts.len() - 1
            }
        };
        let state = &mut self.accounts[index];
        state.polled_at = now;
        match outcome {
            Ok(rows) => {
                // ↳ CLAIM(probe-outage-announcement)
                // tq-mutant M-124 drop-effect assumes=A-24 killed-by=recovery_rearms_the_outage_announcement
                // | // Keep the previous outage after recovery.
                state.outage = None;
                // CLAIM(unreported-is-unknown): a window that a successful
                // poll leaves out reads as unknown at once, not as its cached
                // sample until that expires [spec R1, holdout guidance G2;
                // a_window_the_latest_poll_left_out_is_unknown_at_once].
                // ↳ CLAIM(unreported-is-unknown)
                // tq-mutant M-184 drop-effect assumes=A-84 killed-by=a_window_the_latest_poll_left_out_is_unknown_at_once,a_successful_refresh_marks_a_dropped_window_unknown_before_cache_expiry
                // | let _ = &state.windows;
                state.windows.iter_mut().for_each(|history| history.unreported = true);
                for (window, sample) in rows {
                    let history = match state.windows.iter().position(|history| history.window == window) {
                        Some(index) => &mut state.windows[index],
                        None => {
                            state.windows.push(WindowHistory { window, samples: Vec::new(), unreported: false });
                            state.windows.last_mut().expect("just pushed")
                        }
                    };
                    history.unreported = false;
                    history.samples.push(sample);
                    retain_recent_instances(&mut history.samples);
                }
                None
            }
            Err(error) => {
                let outage = state.outage.get_or_insert(Outage {
                    since: now,
                    failures: 0,
                    error: String::new(),
                });
                // ↳ CLAIM(probe-outage-announcement)
                // tq-mutant M-208 wrong-constant assumes=A-108 killed-by=keepalive_announces_the_third_failed_poll_once_across_processes
                // | outage.failures = outage.failures.saturating_add(1).min(BROKEN_AFTER);
                outage.failures = outage.failures.saturating_add(1);
                outage.error = truncated(error, MAX_ERROR_BYTES);
                // CLAIM(probe-outage-announcement): a run of failed polls is
                // announced once, by the poll that brings it to BROKEN_AFTER,
                // naming the run's first failure [spec R1 ceiling;
                // a_consecutive_outage_announces_once_at_the_threshold].
                // ↳ CLAIM(probe-outage-announcement)
                // tq-mutant M-121 boundary assumes=A-21 killed-by=a_consecutive_outage_announces_once_at_the_threshold
                // | (outage.failures >= BROKEN_AFTER).then(|| {
                (outage.failures == BROKEN_AFTER).then(|| {
                    // ↳ CLAIM(probe-outage-announcement)
                    // tq-mutant M-215 wrong-argument assumes=A-115 killed-by=keepalive_announces_the_third_failed_poll_once_across_processes
                    // | let since = now.0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                    let since = outage.since.0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                    format!("probe broken since {since}")
                })
            }
        }
    }
}

/// CLAIM(two-window-history): a (provider, account, window) keeps the samples
/// of its [`INSTANCES_KEPT`] latest reset instances, at most
/// [`SAMPLES_PER_INSTANCE`] each (the first and the newest); instances are
/// split as the estimator splits them (`same_instance` against the instance's
/// first reset) [spec UWT-5 "current and previous window";
/// history_keeps_two_instances_per_provider_account_and_window].
fn retain_recent_instances(samples: &mut Vec<WindowSample>) {
    samples.sort_by_key(|sample| sample.at);
    let mut instances: Vec<Vec<WindowSample>> = Vec::new();
    for sample in samples.drain(..) {
        match instances.last_mut() {
            Some(instance) if same_instance(instance[0].resets_at, sample.resets_at) => instance.push(sample),
            _ => instances.push(vec![sample]),
        }
    }
    // ↳ CLAIM(two-window-history)
    // tq-mutant M-115 wrong-constant assumes=A-15 killed-by=history_keeps_two_instances_per_provider_account_and_window
    // | let dropped = 0;
    let dropped = instances.len().saturating_sub(INSTANCES_KEPT);
    for mut instance in instances.into_iter().skip(dropped) {
        if instance.len() > SAMPLES_PER_INSTANCE {
            instance.drain(1..instance.len() - (SAMPLES_PER_INSTANCE - 1));
        }
        samples.extend(instance);
    }
}

/// At most `limit` bytes of `text`, cut at a character boundary.
fn truncated(mut text: String, limit: usize) -> String {
    if text.len() > limit {
        let mut end = limit;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text
}

/// The usage history in one state root.
///
/// Invariants: the state file is written only under `credit.lock`, by a
/// refresh that found its account due and a hold live; no read consumes more
/// than [`MAX_STATE_BYTES`] + 1 bytes of it.
pub(crate) struct UsageStore {
    store: Store,
    failures: PublicationFailures,
}

impl UsageStore {
    #[cfg(test)]
    pub(crate) fn new(store: Store) -> Self {
        Self::with_failures(store, PublicationFailures::default())
    }

    pub(crate) fn with_failures(store: Store, failures: PublicationFailures) -> Self {
        Self { store, failures }
    }

    /// Makes a due poll while a hold is live. Returns a one-time outage line
    /// when this refresh crosses the consecutive-failure threshold.
    ///
    /// Does nothing (`Ok(None)`, `probe` not called) when no hold is live,
    /// when the account attempted a poll less than [`POLL_INTERVAL_S`] ago,
    /// or when another process holds `credit.lock`.
    ///
    /// Errors: `credit.lock` cannot be opened, or the poll cannot be
    /// published. A failed publication masks the previous sample.
    pub(crate) async fn refresh<F: Future<Output = ProbeResult>>(
        &self,
        account: Account<'_>,
        now: Timestamp,
        probe: impl FnOnce() -> F,
    ) -> io::Result<Option<String>> {
        // CLAIM(live-hold-polling): providers are polled only while a hold is
        // pending in this state root [spec §2; refresh_requires_a_live_hold].
        // ↳ CLAIM(live-hold-polling)
        // tq-mutant M-118 constant-result assumes=A-18 killed-by=refresh_requires_a_live_hold
        // | let live = true;
        let live = self.has_live_hold(now);
        if !live || self.snapshot().next_due(account, now).is_some() {
            return Ok(None);
        }
        // CLAIM(shared-usage-lock): the due check, the probe and the commit run
        // under the existing credit.lock, so one poll per account and interval
        // reaches the provider however many processes refresh at once
        // [spec R2; contending_processes_share_the_credit_lock_and_persist_one_sample].
        // ↳ CLAIM(shared-usage-lock)
        // tq-mutant M-119 order assumes=A-19 replaces=7 killed-by=contending_processes_share_the_credit_lock_and_persist_one_sample
        // | let outcome = probe().await;
        // | let Some(lock) = self.store.try_lock_credit()? else { return Ok(None) };
        // | let snapshot = self.snapshot();
        // | if snapshot.next_due(account, now).is_some() { return Ok(None) }
        // | let state = snapshot.state;
        let Some(lock) = self.store.try_lock_credit()? else { return Ok(None) };
        let snapshot = self.snapshot();
        if snapshot.next_due(account, now).is_some() {
            return Ok(None);
        }
        let state = snapshot.state;
        let outcome = probe().await;
        let mut local = self.failures.lock();
        let mut base = state.unwrap_or_else(|_| UsageState {
            unpublished: Some(local.failures.clone()),
            ..UsageState::default()
        });
        base.generation = local.highest_generation.unwrap_or_default();
        let mut next = base.clone();
        next.unpublished.get_or_insert_default().retain(|mark| !mark.is(account));
        let notice = next.record(account, now, outcome);
        let saved = next.encode_next().and_then(|bytes| {
            self.store.save_usage_state(&lock, &bytes).map_err(io::Error::other)
        });
        match saved {
            Ok(()) => {
                local.published(next.generation);
                Ok(notice)
            }
            Err(error) => {
                // CLAIM(unpublished-refresh-unknown): a failed publication
                // masks the older sample in the same atomic file; if that
                // write also fails, this process still masks it [S6, S15–17;
                // a_refresh_that_cannot_publish_masks_the_provider].
                let error = format!("usage refresh at {} was not saved: {error}", rfc3339(now));
                let mark = UnpublishedRefresh {
                    provider: account.provider,
                    id: account.id.to_owned(),
                    at: now,
                    error: truncated(error.clone(), MAX_ERROR_BYTES),
                };
                base.mark_unpublished(mark.clone());
                if base.encode_next().and_then(|bytes| {
                    self.store.save_usage_failure(&lock, &bytes).map_err(io::Error::other)
                }).is_ok() {
                    local.published(base.generation);
                } else {
                    local.failures.retain(|failure| !failure.is(account));
                    local.failures.push(mark);
                }
                Err(io::Error::other(error))
            }
        }
    }

    /// Earliest account eligible to poll, if any configured account can poll
    /// while this root has a live hold. One snapshot covers all due times.
    pub(crate) fn next_due<'a>(&self, accounts: impl Iterator<Item = Account<'a>>, now: Timestamp) -> Option<Timestamp> {
        let mut accounts = accounts.peekable();
        accounts.peek()?;
        if !self.has_live_hold(now) {
            return None;
        }
        let usage = self.snapshot();
        accounts.map(|account| usage.next_due(account, now).unwrap_or(now)).min()
    }

    /// The recorded unpublished refreshes; none when the file is missing,
    /// oversized or not a list.
    fn load_legacy_unpublished(&self, state: &UsageState) -> Vec<UnpublishedRefresh> {
        let Ok(file) = MeteredFile::open(&self.store.root().join(UNPUBLISHED_FILE)) else { return Vec::new() };
        let mut bytes = Vec::new();
        if file.take(MAX_UNPUBLISHED_BYTES + 1).read_to_end(&mut bytes).is_err() || bytes.len() as u64 > MAX_UNPUBLISHED_BYTES {
            return Vec::new();
        }
        let mut marks: Vec<UnpublishedRefresh> = serde_json::from_slice(&bytes).unwrap_or_default();
        marks.retain(|mark| state.account(mark.account()).is_none_or(|account| mark.at > account.polled_at));
        marks
    }

    /// CLAIM(one-usage-snapshot): samples, publication failures and history
    /// come from one load of the current state [S8, S15;
    /// a_verdict_reads_usage_state_once;
    /// r2_recovery_cannot_unmask_a_pre_failure_snapshot].
    pub(crate) fn snapshot(&self) -> UsageSnapshot {
        let mut local = self.failures.lock();
        let loaded = self.load();
        #[cfg(test)]
        tests::r2_after_state_read();
        if let Ok(Some(state)) = &loaded {
            local.observe(state);
        }
        let mut state = loaded.map(Option::unwrap_or_default);
        if let Ok(state) = &mut state {
            // The legacy sidecar is immutable for new writers, even after migration.
            // tq-mutant M-254 condition assumes=A-154 killed-by=r2_recovery_cannot_unmask_a_pre_failure_snapshot
            // | if true {
            if state.unpublished.is_none() {
                state.unpublished = Some(self.load_legacy_unpublished(state));
            }
            for failure in &local.failures {
                state.mark_unpublished(failure.clone());
            }
        }
        UsageSnapshot { state, unpublished_locally: local.failures.clone() }
    }

    #[cfg(test)]
    pub(crate) fn read(&self, account: Account<'_>, window: &Window, now: Timestamp) -> Reading {
        match self.snapshot().state {
            Ok(state) => {
                if let Some(mark) = state.unpublished(account) {
                    return Reading::Unknown(mark.error.clone());
                }
                state.account(account).map_or_else(|| Reading::Unknown("no sample".into()), |account| account.reading(window, now))
            }
            Err(reason) => Reading::Unknown(reason),
        }
    }

    /// Every stored window's reading; see [`UsageSnapshot::rows`].
    pub(crate) fn rows(&self, now: Timestamp) -> Vec<UsageRow> {
        self.snapshot().rows(now)
    }

    /// Up to `limit` newest retained observations, oldest first.
    #[cfg(test)]
    pub(crate) fn history(&self, account: Account<'_>, window: &Window, limit: usize) -> Vec<WindowSample> {
        self.snapshot().history(account, window, limit)
    }

    fn has_live_hold(&self, now: Timestamp) -> bool {
        self.store.list().is_ok_and(|watches| {
            watches.iter().any(|watch| {
                matches!(watch.spec.fire, FireRule::Hold)
                    && watch.status == WatchStatus::Pending
                    && watch.deadline_at > now
            })
        })
    }

    /// The state file, read through [`MAX_STATE_BYTES`] + 1 bytes. A missing
    /// path has no snapshot to observe. Errors: too large, unreadable, or
    /// not usage state.
    ///
    /// CLAIM(bounded-usage-state-read): no read consumes more than
    /// MAX_STATE_BYTES + 1 bytes of the state file, whatever its size [uw leak
    /// lesson, spec "Lesson from the uw leak";
    /// reading_state_stops_before_consuming_an_oversized_file].
    fn load(&self) -> Result<Option<UsageState>, String> {
        let path = self.store.usage_state_path();
        let file = match MeteredFile::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("usage state unreadable: {error}")),
        };
        let mut bytes = Vec::new();
        // ↳ CLAIM(bounded-usage-state-read)
        // tq-mutant M-122 wrong-constant assumes=A-22 killed-by=reading_state_stops_before_consuming_an_oversized_file
        // | file.take(u64::MAX)
        file.take(MAX_STATE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|error| format!("usage state unreadable: {error}"))?;
        if bytes.len() as u64 > MAX_STATE_BYTES {
            return Err(format!("usage state exceeds {MAX_STATE_BYTES} bytes"));
        }
        serde_json::from_slice(&bytes).map(Some).map_err(|error| format!("usage state is not valid: {error}"))
    }
}

/// One load of the usage state; see [`UsageStore::snapshot`].
#[derive(PartialEq)]
pub(crate) struct UsageSnapshot {
    state: Result<UsageState, String>,
    unpublished_locally: Vec<UnpublishedRefresh>,
}

impl UsageSnapshot {
    /// CLAIM(account-poll-cadence): each account's latest attempt sets its
    /// next due time, including a local attempt when state is unreadable.
    /// A clock that went backwards allows a new poll [spec R1, R2, review S19;
    /// refresh_opens_at_two_hundred_forty_seconds;
    /// r3_unreadable_state_keeps_local_poll_cadence].
    fn next_due(&self, account: Account<'_>, now: Timestamp) -> Option<Timestamp> {
        let attempt = match &self.state {
            Ok(state) => state.last_attempt(account),
            // ↳ CLAIM(account-poll-cadence)
            // tq-mutant M-260 wrong-fallback assumes=A-160 killed-by=r3_unreadable_state_keeps_local_poll_cadence
            // | Err(_) => None,
            Err(_) => self.unpublished_locally.iter().find(|mark| mark.is(account)).map(|mark| mark.at),
        }?;
        let elapsed = now.secs_since(attempt);
        // ↳ CLAIM(account-poll-cadence)
        // tq-mutant M-116 boundary assumes=A-16 killed-by=refresh_opens_at_two_hundred_forty_seconds
        // | if (0..=POLL_INTERVAL_S).contains(&elapsed) {
        if (0..POLL_INTERVAL_S).contains(&elapsed) {
            Some(attempt.plus_secs(POLL_INTERVAL_S.unsigned_abs()))
        } else {
            None
        }
    }

    pub(super) fn last_unpublished_attempt(&self) -> Option<Timestamp> {
        self.unpublished_locally.iter().map(|mark| mark.at).max()
    }

    /// Every stored window's reading: per account its
    /// windows in stored order, and an account with no window yet as one row
    /// with no window. An unreadable state file is one row with no provider.
    /// An account with an unpublished refresh reads as unknown with
    /// that refresh's error. Never probes.
    pub(crate) fn rows(&self, now: Timestamp) -> Vec<UsageRow> {
        let state = match &self.state {
            Ok(state) => state,
            Err(reason) => return vec![UsageRow { provider: None, account: None, window: None, reading: Reading::Unknown(reason.clone()) }],
        };
        let mut rows = Vec::new();
        for account in &state.accounts {
            let row = |window: Option<&Window>, reading| UsageRow {
                provider: Some(account.provider),
                account: Some(account.id.clone()),
                window: window.cloned(),
                reading,
            };
            // ↳ CLAIM(unpublished-refresh-unknown)
            // tq-mutant M-246 drop-effect assumes=A-146 killed-by=a_refresh_that_cannot_publish_masks_the_provider
            // | let unpublished: Option<&UnpublishedRefresh> = None;
            let unpublished = state.unpublished(Account { provider: account.provider, id: &account.id });
            if account.windows.is_empty() {
                let reason = unpublished.map(|mark| mark.error.clone()).or_else(|| account.outage.as_ref().map(|outage| outage.error.clone()));
                rows.push(row(None, Reading::Unknown(reason.unwrap_or_else(|| "no sample".to_owned()))));
            }
            for history in &account.windows {
                let reading = unpublished.map_or_else(|| account.reading(&history.window, now), |mark| Reading::Unknown(mark.error.clone()));
                rows.push(row(Some(&history.window), reading));
            }
        }
        for mark in state.unpublished.iter().flatten() {
            if state.account(Account { provider: mark.provider, id: &mark.id }).is_none() {
                rows.push(UsageRow {
                    provider: Some(mark.provider),
                    account: Some(mark.id.clone()),
                    window: None,
                    reading: Reading::Unknown(mark.error.clone()),
                });
            }
        }
        rows
    }

    /// Up to `limit` newest retained observations, oldest first.
    pub(crate) fn history(&self, account: Account<'_>, window: &Window, limit: usize) -> Vec<WindowSample> {
        let samples = self.state.as_ref().ok().and_then(|state| state.account(account)).map_or(&[][..], |state| state.samples(window));
        samples[samples.len().saturating_sub(limit)..].to_vec()
    }
}

fn rfc3339(at: Timestamp) -> String {
    at.0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

#[cfg(test)]
mod tests;
