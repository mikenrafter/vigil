//! Account-wide credit state (docs/specs/auto-interval.md AI2', AI8).
//!
//! Usage credits can start because of any session on the account, so a long
//! call re-checks every 240 s, independent of its own transcript. Two
//! sources: the stored Claude usage windows (`<root>/usage-state.json`,
//! written by the usage probes of live calls) and, when they cannot say,
//! recent main-session transcripts that moved from 1h writes to 5m writes. A
//! change of state ends the call with a `credit_state_changed` event and runs
//! an optional operator hook.
//!
//! Mating parts: `monitor.rs` (the engine side: cadence, lock, state file,
//! hook, event), `usage/polling.rs` (the stored windows) and the `testing`
//! doubles `ScriptedCreditProbe` and `ScriptedHookRunner`.
//!
//! Round 2 (docs/specs/auto-interval.md S1-S10): the verdict is tri-state (S5);
//! the last applied state and check time live in `<root>/credit-state.json`,
//! serialized across processes by `<root>/credit.lock` (S9); the hook is
//! bounded and killed with its descendants (S7); every read is bounded (S8).

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::clock::Timestamp;
use crate::config::Config;
use crate::judge::BoxFuture;
use crate::process::{lead_own_group, GroupGuard};
use crate::usage::polling::{Provider, PublicationFailures, Reading, UsageStore};

/// A10, S7: the whole check (stored usage, then the transcript fallback)
/// answers within this.
pub const CHECK_TIMEOUT: Duration = Duration::from_secs(5);
/// AI2' fallback: a transcript counts if modified within this many seconds.
pub const RECENT_TRANSCRIPT_S: u64 = 600;
/// A11: the hook's captured output is cut to this many bytes, marker included.
pub const MAX_HOOK_OUTPUT_BYTES: usize = 2048;
/// S8: the JSON the hook receives on stdin is at most this long.
pub const MAX_HOOK_STDIN_BYTES: usize = 4096;
/// S8: the transcript fallback looks at no more than this many files (newest first).
pub const MAX_FALLBACK_TRANSCRIPTS: usize = 20;
/// S7: budget margin kept back from the end of a call (the same 100 ms the
/// call loop keeps).
pub const CALL_MARGIN: Duration = Duration::from_millis(100);
/// S9: lock file serializing probe + hook across processes (`<root>/credit.lock`).
pub const CREDIT_LOCK_FILE: &str = "credit.lock";
/// S2/S9: the last applied state and the time of the last check
/// (`<root>/credit-state.json`).
pub const CREDIT_STATE_FILE: &str = "credit-state.json";

/// Where a credit verdict came from. Wire: `"usage"` / `"transcripts"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CreditSource {
    Usage,
    Transcripts,
}

/// One verdict. `windows` is the evidence: for `usage`, one `{window,
/// exceeded}` object per stored Claude window (A10); empty for the
/// transcript source.
#[derive(Debug, Clone, PartialEq)]
pub struct CreditState {
    /// S5: `Some(true)` on credits, `Some(false)` not, `None` unknown (no
    /// source could say). Unknown keeps the last known state and never
    /// causes an event or a hook.
    pub on_credits: Option<bool>,
    pub source: CreditSource,
    pub windows: Vec<serde_json::Value>,
}

impl CreditState {
    /// No source could say (S5).
    pub fn unknown(source: CreditSource) -> CreditState {
        CreditState { on_credits: None, source, windows: Vec::new() }
    }
}

/// The envelope's `cache.credit_check` (AI2'): the newest check of a long call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreditCheck {
    pub at: Timestamp,
    pub source: CreditSource,
    /// S5: `null` on the wire when the check could not say.
    pub on_credits: Option<bool>,
}

/// S2/S9: `<root>/credit-state.json`. `on_credits` is the last KNOWN state the
/// hook was applied for (or the baseline); `None` until a known state has
/// been seen. `checked_at` is the time of the newest check, unknown ones
/// included; it drives the check cadence of every process on the root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreditStateFile {
    pub on_credits: Option<bool>,
    pub checked_at: Timestamp,
}

/// The seam the engine checks credit state through. Production:
/// `SystemCreditProbe`; tests plug in `testing::ScriptedCreditProbe` for
/// paused-time sequences.
pub trait CreditProbe: Send + Sync {
    /// One check at wall-clock `now`. Infallible: when no source can say, the
    /// answer is "unknown" (`on_credits: None`, S5) from the transcript source.
    fn check<'a>(&'a self, now: Timestamp) -> BoxFuture<'a, CreditState>;

    /// S7: the longest one `check` may take. The engine skips a check when
    /// the call has less than this (plus the margin) left.
    fn timeout(&self) -> Duration {
        CHECK_TIMEOUT
    }
}

/// S7/S8: runs the operator hook. Production: [`ProcessHookRunner`]; tests
/// plug in `testing::ScriptedHookRunner` for paused-time sequences (a real
/// `sh` under paused tokio time lets virtual time race ahead of its I/O).
pub trait CreditHookRunner: Send + Sync {
    /// Run `command` with `input` (already bounded, see [`hook_input`]) on
    /// stdin, for at most `timeout`. Dropping the future kills the hook's
    /// whole process group (S7).
    fn run<'a>(&'a self, command: &'a str, input: &'a serde_json::Value, timeout: Duration) -> BoxFuture<'a, HookOutcome>;
}

/// `sh -c` through [`run_credit_hook`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessHookRunner;

impl CreditHookRunner for ProcessHookRunner {
    fn run<'a>(&'a self, command: &'a str, input: &'a serde_json::Value, timeout: Duration) -> BoxFuture<'a, HookOutcome> {
        Box::pin(run_credit_hook(command, input, timeout))
    }
}

/// S8: the JSON object handed to the hook on stdin: `{on_credits, source, at,
/// windows}`, serialized at most `MAX_HOOK_STDIN_BYTES - 1` long (the line the
/// runner writes ends with a newline, R2-A8). When the evidence does not fit,
/// `windows` is cut to a prefix (order kept); the other three keys are never
/// dropped.
pub fn hook_input(state: &CreditState, at: Timestamp) -> serde_json::Value {
    let object = |windows: &[serde_json::Value]| {
        serde_json::json!({"on_credits": state.on_credits, "source": state.source, "at": at, "windows": windows})
    };
    let limit = MAX_HOOK_STDIN_BYTES - 1;
    let mut size = object(&[]).to_string().len();
    let mut kept = 0;
    for window in &state.windows {
        let comma = usize::from(kept > 0);
        let added = window.to_string().len() + comma;
        if size + added > limit {
            break;
        }
        size += added;
        kept += 1;
    }
    object(&state.windows[..kept])
}

/// The stored Claude usage of a state root, else recent transcripts (A10).
/// Reads only; never probes a provider.
#[derive(Debug, Clone)]
pub struct SystemCreditProbe {
    state_root: PathBuf,
    projects_dir: Option<PathBuf>,
    publication_failures: PublicationFailures,
}

impl SystemCreditProbe {
    pub fn new(state_root: &Path, config: &Config) -> SystemCreditProbe {
        SystemCreditProbe {
            state_root: state_root.to_path_buf(),
            projects_dir: config.claude_projects_dir.clone(),
            publication_failures: PublicationFailures::default(),
        }
    }

    pub(crate) fn with_publication_failures(mut self, failures: PublicationFailures) -> Self {
        self.publication_failures = failures;
        self
    }
}

impl CreditProbe for SystemCreditProbe {
    fn check<'a>(&'a self, now: Timestamp) -> BoxFuture<'a, CreditState> {
        Box::pin(async move {
            let store = crate::store::Store::new(&self.state_root);
            // tq-mutant M-256 wrong-argument assumes=A-156 killed-by=r2_credit_checks_the_failed_refresh_when_both_writes_fail
            // | let usage = UsageStore::with_failures(store, PublicationFailures::default());
            let usage = UsageStore::with_failures(store, self.publication_failures.clone());
            // ↳ CLAIM(usage-credit-reader)
            // tq-mutant M-175 drop-effect assumes=A-75 killed-by=credit_prefers_the_module_then_falls_back_to_transcripts_on_probe_failure,current_claude_usage_decides_over_the_transcripts_and_keeps_its_windows_as_evidence
            // | match None::<CreditState>.filter(|_| usage_credit_state(&usage, now).is_some()) {
            match usage_credit_state(&usage, now) {
                Some(state) => state,
                None => match &self.projects_dir {
                    Some(dir) => transcript_credit_state(dir, now),
                    // tq-mutant M-257 wrong-fallback assumes=A-157 killed-by=when_neither_usage_nor_the_transcripts_can_answer_the_state_is_unknown_not_off,an_unknown_check_has_a_null_on_credits_on_the_wire
                    // | None => CreditState { on_credits: Some(false), ..CreditState::unknown(CreditSource::Transcripts) },
                    None => CreditState::unknown(CreditSource::Transcripts),
                },
            }
        })
    }
}

/// CLAIM(usage-credit-reader): the stored Claude windows decide credit state
/// when every one of them reads as current: on credits when any is used up
/// (100% used), otherwise not. No Claude window, a failed latest poll, a
/// stale sample or an unreadable state file is `None`, so the transcripts
/// decide [spec §6, R1; slice 5 contract;
/// credit_prefers_the_module_then_falls_back_to_transcripts_on_probe_failure].
fn usage_credit_state(usage: &UsageStore, now: Timestamp) -> Option<CreditState> {
    let mut windows = Vec::new();
    for row in usage.rows(now) {
        if row.provider.is_some_and(|provider| provider != Provider::Claude) {
            continue;
        }
        let window = serde_json::to_value(&row.window).unwrap_or_default();
        let sample = match row.reading {
            Reading::Known(sample) => sample,
            // ↳ CLAIM(usage-credit-reader)
            // tq-mutant M-176 wrong-fallback assumes=A-76 killed-by=credit_prefers_the_module_then_falls_back_to_transcripts_on_probe_failure,when_stored_usage_cannot_say_the_transcripts_decide,a_failed_claude_probe_in_the_store_lets_the_engine_read_the_transcripts
            // | Reading::Unknown(_) => crate::usage::WindowSample { at: now, used_pct: 0.0, resets_at: None },
            Reading::Unknown(_) => return None,
        };
        windows.push(serde_json::json!({"window": window, "exceeded": sample.used_pct >= 100.0}));
    }
    if windows.is_empty() {
        return None;
    }
    let exceeded = windows.iter().any(|window| window["exceeded"] == true);
    Some(CreditState { on_credits: Some(exceeded), source: CreditSource::Usage, windows })
}

/// The transcript fallback (A10): any `<projects_dir>/*/*.jsonl` (never
/// deeper, so never `subagents/`) modified within `RECENT_TRANSCRIPT_S` of
/// `now` whose newest cache write is 5m after an earlier 1h write. S8: regular
/// files only (symlinks and FIFOs are skipped, never opened), the newest
/// `MAX_FALLBACK_TRANSCRIPTS` by mtime, each read through its last 512 KiB.
/// S5: a projects dir that cannot be read at all is `on_credits: None`; a
/// readable one with no evidence is `Some(false)`.
pub fn transcript_credit_state(projects_dir: &Path, now: Timestamp) -> CreditState {
    if std::fs::read_dir(projects_dir).is_err() {
        return CreditState::unknown(CreditSource::Transcripts);
    }
    let now_s = now.0.timestamp();
    let mut recent: Vec<(i64, PathBuf)> = Vec::new();
    for project in crate::cache::regular_subdirectories(projects_dir) {
        let Ok(entries) = std::fs::read_dir(&project) else { continue };
        for entry in entries.filter_map(Result::ok) {
            let path = entry.path();
            if path.extension().is_none_or(|extension| extension != "jsonl") || !entry.file_type().is_ok_and(|kind| kind.is_file()) {
                continue;
            }
            let Ok(modified) = entry.metadata().and_then(|metadata| metadata.modified()) else { continue };
            let modified_s = modified.duration_since(std::time::UNIX_EPOCH).map_or(0, |elapsed| elapsed.as_secs() as i64);
            if now_s - modified_s <= RECENT_TRANSCRIPT_S as i64 {
                recent.push((modified_s, path));
            }
        }
    }
    recent.sort_by(|a, b| b.cmp(a));
    recent.truncate(MAX_FALLBACK_TRANSCRIPTS);
    let shifted = recent.iter().any(|(_, path)| {
        let Ok(tail) = crate::cache::read_tail(path, crate::cache::TRANSCRIPT_TAIL_BYTES) else { return false };
        let mut writes = crate::cache::cache_writes_newest_first(&tail);
        writes.next() == Some(crate::cache::Ttl::FiveMinutes) && writes.any(|ttl| ttl == crate::cache::Ttl::OneHour)
    });
    CreditState { on_credits: Some(shifted), source: CreditSource::Transcripts, windows: Vec::new() }
}

/// What the hook did (AI8, A11). Wire: the event's `hook` object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookOutcome {
    pub command: String,
    /// `None` when the hook timed out or could not be started.
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    /// stdout then stderr, at most `MAX_HOOK_OUTPUT_BYTES`.
    pub output: String,
}

/// Read `stream` to its end but keep only the first `MAX_HOOK_OUTPUT_BYTES`:
/// the rest is drained so a chatty hook never stalls on a full pipe.
async fn drain_keeping_first_bytes<R: tokio::io::AsyncRead + Unpin>(stream: &mut R) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut kept = Vec::new();
    let mut buffer = [0u8; 8192];
    loop {
        match stream.read(&mut buffer).await {
            Ok(0) | Err(_) => return kept,
            Ok(count) => {
                let room = MAX_HOOK_OUTPUT_BYTES.saturating_sub(kept.len());
                kept.extend_from_slice(&buffer[..count.min(room)]);
            }
        }
    }
}

/// Run `sh -c <command>` with `state` as one JSON line on stdin. After
/// `timeout` the whole process group is killed, and so it is when the future
/// is dropped (S7). Never fails: every problem is in the outcome.
pub async fn run_credit_hook(command: &str, state: &serde_json::Value, timeout: Duration) -> HookOutcome {
    use tokio::io::AsyncWriteExt;
    let outcome = |exit_code: Option<i32>, timed_out: bool, output: String| HookOutcome { command: command.to_string(), exit_code, timed_out, output };
    let mut shell = tokio::process::Command::new("sh");
    shell
        .arg("-c")
        .arg(command)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    lead_own_group(&mut shell);
    let mut child = match shell.spawn() {
        Ok(child) => child,
        Err(error) => return outcome(None, false, format!("cannot run the hook: {error}")),
    };
    let mut guard = GroupGuard::of(&child);
    let (Some(mut stdin), Some(mut stdout), Some(mut stderr)) = (child.stdin.take(), child.stdout.take(), child.stderr.take()) else {
        return outcome(None, false, "cannot capture the hook's streams".to_string());
    };
    let mut line = state.to_string();
    line.push('\n');
    let run = async {
        let feed = async {
            // A hook that never reads stdin must not hold the check: the line
            // is at most 4 KiB, which a pipe takes whole, and errors are ignored.
            let _ = stdin.write_all(line.as_bytes()).await;
            drop(stdin);
        };
        let ((), out, err, status) = tokio::join!(feed, drain_keeping_first_bytes(&mut stdout), drain_keeping_first_bytes(&mut stderr), child.wait());
        (status, out, err)
    };
    match tokio::time::timeout(timeout, run).await {
        Ok((status, mut out, err)) => {
            out.extend_from_slice(&err);
            let text = String::from_utf8_lossy(&out).into_owned();
            let exit_code = status.ok().and_then(|status| status.code());
            outcome(exit_code, false, crate::tick::cap_bytes(&text, MAX_HOOK_OUTPUT_BYTES))
        }
        Err(_) => {
            guard.kill_now();
            let _ = child.wait().await;
            outcome(None, true, String::new())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::*;
    use serde_json::json;

    /// A state root whose `usage-state.json` holds `accounts`.
    fn usage_root(accounts: serde_json::Value) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("usage-state.json"), json!({"accounts": accounts}).to_string()).unwrap();
        root
    }

    /// One account polled at `spec_instant()` with one sample per
    /// `(window minutes, used %)`, `age_s` old.
    fn account(provider: &str, windows: &[(u32, f64)], age_s: i64) -> serde_json::Value {
        let sampled = serde_json::to_value(spec_instant().0 - chrono::Duration::seconds(age_s)).unwrap();
        let windows: Vec<serde_json::Value> = windows
            .iter()
            .map(|(minutes, used)| json!({"window": {"rolling": minutes}, "samples": [{"at": sampled, "used_pct": used, "resets_at": null}]}))
            .collect();
        json!({"provider": provider, "id": "default", "polled_at": spec_instant(), "windows": windows})
    }

    fn probe(state_root: &Path, projects: &Path) -> SystemCreditProbe {
        SystemCreditProbe { state_root: state_root.to_path_buf(), projects_dir: Some(projects.to_path_buf()), publication_failures: PublicationFailures::default() }
    }

    // ---- transcript_credit_state (AI2' step 2) ----

    /// A main-session transcript last modified `age_s` before `spec_instant()`.
    fn fresh(root: &Path, project: &str, session: &str, lines: &[String], age_s: u64) -> PathBuf {
        let path = write_transcript(root, project, session, lines);
        set_age(&path, spec_instant(), age_s);
        path
    }

    fn shifted() -> Vec<String> {
        vec![assistant_line(900, 0), assistant_line(0, 0), assistant_line(900, 0), assistant_line(0, 500)]
    }

    #[test]
    fn a_recent_main_transcript_that_fell_from_1h_to_5m_means_on_credits() {
        // why: AI2' step 2: "newest cache write is 5m after earlier 1h
        //      writes". Under the 1h pin a 5m write only happens on credits
        //      (AI8's verified mechanism).
        // proves: CLAIM(AI2')
        let root = tempfile::tempdir().unwrap();
        fresh(root.path(), "p", "S1", &shifted(), 60);
        let state = transcript_credit_state(root.path(), spec_instant());
        assert_eq!(state.on_credits, Some(true));
        assert_eq!(state.source, CreditSource::Transcripts);
    }

    #[test]
    fn a_transcript_must_show_the_shift_to_count() {
        // why: AI2': a session that only ever wrote 5m (never pinned, or a
        //      Codex-like client) is not evidence; neither is one that went
        //      5m -> 1h (credits ended). Three fixtures, all fresh, none
        //      shifted down: only-5m, 5m then 1h, only-1h.
        // proves: CLAIM(AI2')
        let root = tempfile::tempdir().unwrap();
        fresh(root.path(), "p", "only5m", &[assistant_line(0, 500), assistant_line(0, 600)], 30);
        fresh(root.path(), "p", "recovered", &[assistant_line(0, 500), assistant_line(900, 0)], 30);
        fresh(root.path(), "p", "only1h", &[assistant_line(900, 0), assistant_line(900, 0)], 30);
        assert_eq!(transcript_credit_state(root.path(), spec_instant()).on_credits, Some(false));
        // Positive control: one real shift among them flips the verdict.
        fresh(root.path(), "p", "shifted", &shifted(), 30);
        assert_eq!(transcript_credit_state(root.path(), spec_instant()).on_credits, Some(true));
    }

    #[test]
    fn only_transcripts_modified_in_the_last_ten_minutes_count() {
        // why: AI2' "modified in the last 10 minutes": an old session that
        //      once dropped to 5m says nothing about now. Ages 599 s (counts)
        //      and 601 s (does not) bracket the 600 s line (A10: <= 600 s).
        // proves: CLAIM(AI2')
        let root = tempfile::tempdir().unwrap();
        let path = fresh(root.path(), "p", "S1", &shifted(), 599);
        assert_eq!(transcript_credit_state(root.path(), spec_instant()).on_credits, Some(true), "599 s old");
        set_age(&path, spec_instant(), 601);
        assert_eq!(transcript_credit_state(root.path(), spec_instant()).on_credits, Some(false), "601 s old");
    }

    #[test]
    fn a_subagent_transcript_never_counts() {
        // why: AI2' "(not under subagents/)": subagents use 5m caches always,
        //      so their transcripts look exactly like a shift. The same
        //      content at the main-session path is the positive control in
        //      this test, so the location is what decides.
        // proves: CLAIM(AI2')
        let root = tempfile::tempdir().unwrap();
        let sub = write_subagent_transcript(root.path(), "p", "S1", "agent-1", &shifted());
        set_age(&sub, spec_instant(), 30);
        assert_eq!(transcript_credit_state(root.path(), spec_instant()).on_credits, Some(false), "subagent only");
        fresh(root.path(), "p", "S1", &shifted(), 30);
        assert_eq!(transcript_credit_state(root.path(), spec_instant()).on_credits, Some(true), "same content, main path");
    }

    #[test]
    fn unreadable_or_empty_transcripts_are_ignored() {
        // why: the fallback is the last resort; a junk file and an empty file
        //      answer "not on credits"; a projects dir that cannot be read at
        //      all answers UNKNOWN (S5: no evidence either way is not "no"),
        //      none of them may panic or error.
        // proves: CLAIM(AI2')
        let root = tempfile::tempdir().unwrap();
        fresh(root.path(), "p", "junk", &["not json".to_string()], 10);
        fresh(root.path(), "p", "empty", &[], 10);
        assert_eq!(transcript_credit_state(root.path(), spec_instant()).on_credits, Some(false));
        assert_eq!(transcript_credit_state(&root.path().join("missing"), spec_instant()).on_credits, None, "S5: a projects dir that cannot be read says unknown, not no");
        // Positive control: junk beside a real shifted transcript does not hide it.
        fresh(root.path(), "p", "real", &shifted(), 10);
        assert_eq!(transcript_credit_state(root.path(), spec_instant()).on_credits, Some(true));
    }

    // ---- SystemCreditProbe (stored usage, then transcripts) ----

    #[tokio::test]
    async fn current_claude_usage_decides_over_the_transcripts_and_keeps_its_windows_as_evidence() {
        // why: AI2' step 1, now read from the usage store. A used-up weekly
        //      window means on credits and every Claude window is kept as
        //      `{window, exceeded}` evidence. A used-up Codex or Gemini window
        //      must not count (the real capture had Codex exceeded while
        //      Claude was fine). Then the store says no while a fresh shifted
        //      transcript says yes: the store wins when it can say.
        // proves: CLAIM(usage-credit-reader)
        // catches: M-175 ignore the stored usage and read the transcripts.
        let projects = tempfile::tempdir().unwrap();
        let used_up = usage_root(json!([account("claude", &[(300, 40.0), (10_080, 100.0)], 30)]));
        let state = probe(used_up.path(), projects.path()).check(spec_instant()).await;
        assert_eq!((state.on_credits, state.source), (Some(true), CreditSource::Usage));
        assert_eq!(state.windows, vec![json!({"window": {"rolling": 300}, "exceeded": false}), json!({"window": {"rolling": 10_080}, "exceeded": true})]);

        fresh(projects.path(), "p", "S1", &shifted(), 30);
        let fine = usage_root(json!([
            account("codex", &[(10_080, 100.0)], 30),
            account("claude", &[(300, 99.5)], 30),
            account("gemini", &[(300, 100.0)], 30),
        ]));
        let state = probe(fine.path(), projects.path()).check(spec_instant()).await;
        assert_eq!((state.on_credits, state.source), (Some(false), CreditSource::Usage), "the store says no, the transcript must not override it");
        assert_eq!(state.windows, vec![json!({"window": {"rolling": 300}, "exceeded": false})]);
    }

    #[tokio::test]
    async fn when_stored_usage_cannot_say_the_transcripts_decide() {
        // why: AI2' step 2 after a failed probe (R1). Each case is over the
        //      same fresh shifted transcript: no state file, no Claude
        //      account (only Gemini), a failed latest poll beside a fresh
        //      sample, a sample past the 480 s cache lifetime, and a state
        //      file that is not usage state. All end in source
        //      `transcripts`, on credits.
        // proves: CLAIM(usage-credit-reader), CLAIM(failure-is-unknown)
        // catches: M-176 read an unknown window as a known reading.
        let projects = tempfile::tempdir().unwrap();
        fresh(projects.path(), "p", "S1", &shifted(), 30);
        let mut outage = account("claude", &[(300, 10.0)], 30);
        outage["outage"] = json!({"since": spec_instant(), "failures": 1, "error": "HTTP 401"});
        let junk = tempfile::tempdir().unwrap();
        std::fs::write(junk.path().join("usage-state.json"), "not json").unwrap();
        let cases = [
            ("no state", tempfile::tempdir().unwrap()),
            ("no Claude account", usage_root(json!([account("gemini", &[(300, 10.0)], 30)]))),
            ("outage", usage_root(json!([outage]))),
            ("stale", usage_root(json!([account("claude", &[(300, 10.0)], 481)]))),
            ("junk", junk),
        ];
        for (name, root) in cases {
            let state = probe(root.path(), projects.path()).check(spec_instant()).await;
            assert_eq!((state.source, state.on_credits), (CreditSource::Transcripts, Some(true)), "{name}");
        }
        // Control: the same store with a current sample decides.
        let current = usage_root(json!([account("claude", &[(300, 10.0)], 480)]));
        assert_eq!(probe(current.path(), projects.path()).check(spec_instant()).await.source, CreditSource::Usage);
    }

    // ---- run_credit_hook (AI8) ----

    fn hook_state() -> serde_json::Value {
        json!({"on_credits": true, "source": "usage", "at": "2026-10-29T14:07:11Z", "windows": [{"exceeded": true}]})
    }

    #[tokio::test]
    async fn the_hook_gets_the_state_as_json_on_stdin() {
        // why: AI8 "with the new state as JSON on stdin": the default hook
        //      (claude-cache-ttl-policy) parses stdin with jq. `cat > out`
        //      captures exactly what the hook was fed; it must parse to the
        //      state, key for key.
        // proves: CLAIM(AI8)
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("stdin.json");
        let outcome = run_credit_hook(&format!("cat > '{}'", out.display()), &hook_state(), Duration::from_secs(10)).await;
        assert_eq!(outcome.exit_code, Some(0));
        assert!(!outcome.timed_out);
        let seen: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&out).unwrap()).unwrap();
        assert_eq!(seen, hook_state());
    }

    #[tokio::test]
    async fn the_exit_code_and_both_output_streams_are_captured_and_a_failing_hook_is_not_an_error() {
        // why: AI8 "output and exit code captured in the event". Exit 3 with
        //      text on stdout and on stderr; and a command that does not exist
        //      (sh reports 127). Neither may panic or hide the outcome.
        // proves: CLAIM(AI8)
        let outcome = run_credit_hook("echo out-text; echo err-text >&2; exit 3", &hook_state(), Duration::from_secs(10)).await;
        assert_eq!(outcome.exit_code, Some(3));
        assert!(outcome.output.contains("out-text") && outcome.output.contains("err-text"), "{:?}", outcome.output);
        assert_eq!(outcome.command, "echo out-text; echo err-text >&2; exit 3");
        let missing = run_credit_hook("/nonexistent/vigil-hook", &hook_state(), Duration::from_secs(10)).await;
        assert_eq!(missing.exit_code, Some(127));
    }

    #[tokio::test]
    async fn a_hook_that_outlives_its_timeout_is_killed_with_its_children() {
        // why: AI8 "10 s timeout" (shortened to 300 ms here; the 10 s default
        //      is pinned in config). The hook backgrounds a `sleep 60` and
        //      waits: killing only `sh` would leave the sleeper behind (the
        //      C9 lesson for cmd inputs). Outcome: timed_out, no exit code,
        //      returned well inside 5 s, and the sleeper's pid is dead.
        // proves: CLAIM(AI8)
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pid");
        let command = format!("sleep 60 & echo $! > '{}'; wait", pid_file.display());
        let started = std::time::Instant::now();
        let outcome = run_credit_hook(&command, &hook_state(), Duration::from_millis(300)).await;
        assert!(started.elapsed() < Duration::from_secs(5), "waited {:?}", started.elapsed());
        assert!(outcome.timed_out);
        assert_eq!(outcome.exit_code, None);
        let pid: u32 = std::fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
        let mut dead = false;
        for _ in 0..40 {
            let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok();
            dead = match stat {
                None => true,
                Some(line) => line[line.rfind(')').unwrap() + 1..].trim_start().starts_with('Z'),
            };
            if dead {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(dead, "the hook's background child {pid} survived the timeout");
    }

    #[tokio::test]
    async fn hook_output_is_cut_to_the_cap() {
        // why: A11: the output rides in the event, which rides in the agent's
        //      context. 100 000 bytes of 'a' must come back as at most
        //      MAX_HOOK_OUTPUT_BYTES (2048), not empty and not whole.
        // proves: CLAIM(AI8), CLAIM(S8-output)
        let outcome = run_credit_hook("head -c 100000 /dev/zero | tr '\\0' 'a'", &hook_state(), Duration::from_secs(10)).await;
        assert_eq!(outcome.exit_code, Some(0));
        assert!(outcome.output.contains('a'));
        assert!(outcome.output.len() <= MAX_HOOK_OUTPUT_BYTES, "{} bytes", outcome.output.len());
        // S8: "test against the literal": the cap is 2048 bytes, and 100 000
        // bytes of output fill it exactly (ASCII, so no character is split).
        assert_eq!(outcome.output.len(), 2048, "{} bytes", outcome.output.len());
    }

    #[test]
    fn the_credit_check_has_the_wire_shape_of_ai2() {
        // why: AI2' `cache.credit_check: {at, source, on_credits}` as literal
        //      JSON, with the whole-second `Z` timestamp.
        // proves: CLAIM(AI2')
        let check = CreditCheck { at: at("2026-10-29T14:07:11Z"), source: CreditSource::Usage, on_credits: Some(true) };
        assert_eq!(serde_json::to_string(&check).unwrap(), r#"{"at":"2026-10-29T14:07:11Z","source":"usage","on_credits":true}"#);
        let check = CreditCheck { at: at("2026-10-29T14:07:11Z"), source: CreditSource::Transcripts, on_credits: Some(false) };
        assert_eq!(serde_json::to_string(&check).unwrap(), r#"{"at":"2026-10-29T14:07:11Z","source":"transcripts","on_credits":false}"#);
    }

    // ---- round 2: helpers ----

    fn pid_is_gone(pid: u32) -> bool {
        match std::fs::read_to_string(format!("/proc/{pid}/stat")).ok() {
            None => true,
            Some(line) => line[line.rfind(')').unwrap() + 1..].trim_start().starts_with('Z'),
        }
    }

    async fn gone_within_2_s(pid: u32) -> bool {
        for _ in 0..40 {
            if pid_is_gone(pid) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }

    /// Wait (real time, at most 5 s) for a script to write its child's pid.
    async fn pid_written_to(pid_file: &Path) -> Option<u32> {
        for _ in 0..100 {
            if let Some(pid) = std::fs::read_to_string(pid_file).ok().and_then(|text| text.trim().parse().ok()) {
                return Some(pid);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        None
    }

    fn within_5_s<T: Send + 'static>(what: &str, work: impl FnOnce() -> T + Send + 'static) -> T {
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = sender.send(work());
        });
        receiver.recv_timeout(Duration::from_secs(5)).unwrap_or_else(|_| panic!("{what} did not return in 5 s"))
    }

    // ---- S5: unknown is a third answer ----

    #[tokio::test]
    async fn when_neither_usage_nor_the_transcripts_can_answer_the_state_is_unknown_not_off() {
        // why: S5. No usage is stored AND there is no projects dir to read
        //      (none configured, or the path does not exist): vigil has no
        //      evidence. Reporting "off" would make the engine flip a known
        //      "on" to off and run the hook that restores the 1h TTL while
        //      credits are still being spent. The answer must be None, from
        //      the transcript source (the last one tried). Control: a
        //      readable but empty projects dir is evidence of nothing
        //      shifting: Some(false).
        // proves: CLAIM(S5)
        // catches: M-257 report off when no transcripts are configured.
        let dir = tempfile::tempdir().unwrap();
        let empty = tempfile::tempdir().unwrap();
        let control = probe(dir.path(), empty.path()).check(spec_instant()).await;
        assert_eq!((control.on_credits, control.source), (Some(false), CreditSource::Transcripts), "control: readable and empty");

        let nowhere = probe(dir.path(), &dir.path().join("no-projects"));
        let state = nowhere.check(spec_instant()).await;
        assert_eq!((state.on_credits, state.source), (None, CreditSource::Transcripts), "projects dir does not exist");
        let unset = SystemCreditProbe { state_root: dir.path().to_path_buf(), projects_dir: None, publication_failures: PublicationFailures::default() };
        assert_eq!(unset.check(spec_instant()).await.on_credits, None, "no projects dir configured");
    }

    #[tokio::test]
    async fn an_unknown_check_has_a_null_on_credits_on_the_wire() {
        // why: S5 wire: `cache.credit_check.on_credits` is true / false / null.
        //      Pinned as literal JSON, with `credit-state.json`'s shape beside
        //      it (S2/S9): both are written by one process and read by another.
        //      Use the production probe's unavailable-source answer, so a stub
        //      that falsely reports off fails this wire assertion too.
        // proves: CLAIM(S5), CLAIM(S9)
        // catches: M-257 serialize off as the credit verdict when no transcripts are configured.
        let dir = tempfile::tempdir().unwrap();
        let state = SystemCreditProbe { state_root: dir.path().join("missing"), projects_dir: None, publication_failures: PublicationFailures::default() }.check(spec_instant()).await;
        let check = CreditCheck { at: at("2026-10-29T14:07:11Z"), source: state.source, on_credits: state.on_credits };
        assert_eq!(serde_json::to_string(&check).unwrap(), r#"{"at":"2026-10-29T14:07:11Z","source":"transcripts","on_credits":null}"#);
        let file = CreditStateFile { on_credits: Some(false), checked_at: at("2026-10-29T14:07:11Z") };
        assert_eq!(serde_json::to_string(&file).unwrap(), r#"{"on_credits":false,"checked_at":"2026-10-29T14:07:11Z"}"#);
        let never_known = CreditStateFile { on_credits: None, checked_at: at("2026-10-29T14:07:11Z") };
        assert_eq!(serde_json::to_string(&never_known).unwrap(), r#"{"on_credits":null,"checked_at":"2026-10-29T14:07:11Z"}"#);
        assert_eq!(serde_json::from_str::<CreditStateFile>(r#"{"on_credits":true,"checked_at":"2026-10-29T14:07:11Z"}"#).unwrap().on_credits, Some(true));
    }

    // ---- S7: cancel and timeout kill descendants ----

    #[tokio::test]
    async fn dropping_a_hook_in_flight_kills_its_whole_process_group() {
        // why: S7 "cancel during hook". Same shape, for run_credit_hook with a
        //      30 s timeout: the future is dropped while the hook waits on its
        //      background child.
        // proves: CLAIM(S7-kill)
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pid");
        let command = format!("sleep 60 & echo $! > '{}'; wait", pid_file.display());
        let state = hook_state();
        let mut run = Box::pin(run_credit_hook(&command, &state, Duration::from_secs(30)));
        let pid = tokio::select! {
            _ = &mut run => panic!("the hook returned before it could be cancelled"),
            pid = pid_written_to(&pid_file) => pid.expect("the hook was run"),
        };
        drop(run);
        assert!(gone_within_2_s(pid).await, "the hook's background child {pid} survived the cancel");
    }

    // ---- S8: bounded reads ----

    #[test]
    fn the_hook_stdin_is_one_object_of_at_most_4_kib_and_cuts_the_windows_not_the_verdict() {
        // why: S8 "hook stdin <= 4 KiB". The evidence can list many windows and the hook
        //      reads stdin with jq. (1) A small state passes through whole:
        //      on_credits, source, at, and every window (control). (2) 300
        //      windows (~56 bytes each = 16.8 KB) is cut: the object is still
        //      valid JSON of at most 4096 bytes, keeps on_credits / source / at
        //      untouched, and `windows` is a prefix of the originals (order
        //      kept) with at least 40 of them (4096 - ~110 bytes of wrapper =
        //      ~3980 / 56 = ~71 fit; 40 leaves room for a marker).
        // proves: CLAIM(S8-stdin)
        let small = credit_state_with_windows(true, 3);
        let whole = hook_input(&small, at("2026-10-29T14:07:11Z"));
        assert_eq!(whole["on_credits"], true);
        assert_eq!(whole["source"], "usage");
        assert_eq!(whole["at"], "2026-10-29T14:07:11Z");
        assert_eq!(whole["windows"], serde_json::Value::Array(small.windows.clone()));

        let big = credit_state_with_windows(true, 300);
        let cut = hook_input(&big, at("2026-10-29T14:07:11Z"));
        let text = cut.to_string();
        assert!(text.len() <= 4096, "{} bytes", text.len());
        assert_eq!((&cut["on_credits"], &cut["source"], &cut["at"]), (&json!(true), &json!("usage"), &json!("2026-10-29T14:07:11Z")));
        let kept = cut["windows"].as_array().expect("windows stays an array");
        assert!(kept.len() >= 40 && kept.len() < 300, "kept {} windows", kept.len());
        assert_eq!(kept.as_slice(), &big.windows[..kept.len()], "a prefix, in order");
    }

    #[test]
    fn at_most_the_20_newest_main_transcripts_are_looked_at() {
        // why: S8 "fallback scans at most 20 newest main-session transcripts". The
        //      one shifted transcript (a real 1h -> 5m drop) is the 20th newest
        //      of 20 (19 plain 5m-only files 1..19 s old, shifted 20 s old):
        //      counted. Pushed to 21st (20 plain files 1..20 s old, shifted
        //      21 s old): not looked at, so not on credits. A scan of every
        //      file finds it in both layouts.
        // proves: CLAIM(S8-scan)
        let plain = || vec![assistant_line(0, 500)];
        let layout = |plain_files: u64, shifted_age: u64| {
            let root = tempfile::tempdir().unwrap();
            for age in 1..=plain_files {
                fresh(root.path(), "p", &format!("plain-{age:02}"), &plain(), age);
            }
            fresh(root.path(), "p", "shifted", &shifted(), shifted_age);
            transcript_credit_state(root.path(), spec_instant()).on_credits
        };
        assert_eq!(layout(19, 20), Some(true), "20th newest of 20 is scanned");
        assert_eq!(layout(20, 21), Some(false), "21st newest is not");
    }

    #[test]
    fn a_symlinked_or_fifo_transcript_never_counts_for_the_fallback() {
        // why: S8 "regular files only, symlinks not followed" for the fallback
        //      scan too. A recent shifted transcript reached only through a
        //      symlink (file link, and a project dir link) is ignored; so is a
        //      FIFO named like a transcript, which must not block the scan
        //      (bounded to 5 s). Control: the same content as a regular file
        //      flips the verdict.
        // proves: CLAIM(S8-symlink)
        let outside = tempfile::tempdir().unwrap();
        let real = fresh(outside.path(), "x", "real", &shifted(), 10);
        let real_dir = fresh(outside.path(), "d", "inside", &shifted(), 10);
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("p")).unwrap();
        std::os::unix::fs::symlink(&real, root.path().join("p/linked.jsonl")).unwrap();
        std::os::unix::fs::symlink(real_dir.parent().unwrap(), root.path().join("linked-project")).unwrap();
        let fifo = root.path().join("p/fifo.jsonl");
        assert!(std::process::Command::new("mkfifo").arg(&fifo).status().expect("mkfifo is available").success());
        let dir = root.path().to_path_buf();
        let state = within_5_s("the fallback scan", move || transcript_credit_state(&dir, spec_instant()));
        assert_eq!(state.on_credits, Some(false), "links and FIFOs are not transcripts");
        fresh(root.path(), "p", "regular", &shifted(), 10);
        assert_eq!(transcript_credit_state(root.path(), spec_instant()).on_credits, Some(true), "control");
    }

    #[test]
    fn the_fallback_reads_only_the_last_512_kib_of_each_transcript() {
        // why: S8 + D4 for the fallback. A recent transcript holds the 1h write
        //      700 lines (~700 KB) before its final 5m write: the shift is
        //      outside the 512 KiB tail, so it is not seen (off). Control: the
        //      same file with only 100 filler lines (~100 KB) between them
        //      shows the shift (on), so the "off" is the bound.
        // proves: CLAIM(S8-tail)
        let filler = |n: usize| -> Vec<String> { (0..n).map(|i| user_line_quoting(&format!("filler {i} {}", "x".repeat(900)))).collect() };
        let build = |fillers: usize| {
            let root = tempfile::tempdir().unwrap();
            let mut lines = vec![assistant_line(900, 0)];
            lines.extend(filler(fillers));
            lines.push(assistant_line(0, 500));
            fresh(root.path(), "p", "S1", &lines, 10);
            transcript_credit_state(root.path(), spec_instant()).on_credits
        };
        assert_eq!(build(100), Some(true), "control: the 1h write is inside the tail");
        assert_eq!(build(700), Some(false), "the 1h write is beyond 512 KiB");
    }

    // ---- N2: consumption on the production paths ----

    #[test]
    fn the_fallback_scan_consumes_at_most_20_files_and_the_last_512_kib_of_each() {
        // why: N2 + S8. The scan's bounds asserted on what the PRODUCTION code
        //      consumed (read meter), not on its verdict alone. 24 recent main
        //      transcripts, 1..=24 s old, each a 1h write plus 640 lines of
        //      ~1 KB filler (~660 KB, over the 512 KiB tail). Only the 20th
        //      newest (20 s old) ends with a real 1h -> 5m shift, so the verdict
        //      (on credits) is only reachable by reading that file's tail; the
        //      four oldest (21..24 s) hold the same shift and must stay
        //      untouched. Expected: exactly 20 files opened (ages 1..=20), each
        //      read at most 524 289 bytes (cap + 1) and none from before
        //      len - 524 289.
        // proves: CLAIM(N2), CLAIM(S8-scan), CLAIM(S8-tail)
        let filler: Vec<String> = (0..640).map(|i| user_line_quoting(&format!("filler {i} {}", "x".repeat(900)))).collect();
        let root = tempfile::tempdir().unwrap();
        let mut paths = Vec::new();
        for age in 1..=24u64 {
            let mut lines = vec![assistant_line(900, 0)];
            lines.extend(filler.clone());
            if age >= 20 {
                lines.extend([assistant_line(900, 0), assistant_line(0, 500)]);
            }
            paths.push((age, fresh(root.path(), "p", &format!("s{age:02}"), &lines, age)));
        }
        let tap = crate::meter::ReadTap::on(root.path());
        assert_eq!(transcript_credit_state(root.path(), spec_instant()).on_credits, Some(true), "the 20th newest shows the shift");
        for (age, path) in &paths {
            let len = std::fs::metadata(path).unwrap().len();
            let tally = tap.of(path);
            if *age <= 20 {
                assert!(tally.opens >= 1 && tally.bytes_read > 0, "age {age}: the 20 newest are looked at: {tally:?}");
                assert!(tally.bytes_read <= 524_289, "age {age}: consumed {} of {len} bytes", tally.bytes_read);
                assert!(tally.lowest_offset.expect("read") >= len - 524_289, "age {age}: read from {:?} of {len}", tally.lowest_offset);
            } else {
                assert_eq!(tally.opens + tally.bytes_read, 0, "age {age}: beyond the 20 newest, never opened");
            }
        }
        assert_eq!(tap.files_opened(), 20);
    }
}
