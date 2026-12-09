//! Tests for the Codex cache-window calibrator (`calibrate.rs`,
//! docs/cache-calibrator.md). The rule and the classifier are pinned as pure
//! functions; the ledger, the rollout lookup and the keepalive wiring run
//! against tempdirs (never the real `~/.codex`) and paused tokio time.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use crate::cache::AgentEnv;
use crate::calibrate::*;
use crate::clock::Timestamp;
use crate::credit::CreditSource;
use crate::keepalive::KeepaliveRequest;
use crate::store::Store;
use crate::testing::*;
use crate::Vigil;

const THREAD: &str = "01a24e87-9e75-73a3-a306-b33e7b94f1f7";
const OTHER_THREAD: &str = "01a24e87-9e75-73a3-a306-b33e7b94f1f8";
const MODEL: &str = "gpt-6.2-sol";

fn codex_rule() -> Rule {
    rule("codex").expect("codex is calibrated")
}

fn t(offset_s: i64) -> Timestamp {
    if offset_s >= 0 { spec_instant().plus_secs(offset_s as u64) } else { spec_instant().minus_secs(offset_s.unsigned_abs()) }
}

fn stamp(at: Timestamp) -> String {
    at.0.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// A `token_count` whose cumulative `total_token_usage` advances with time,
/// as a real log's does (`total_tokens` is what vigil reads).
fn token_line(at: Timestamp, input: u64, cached: u64) -> String {
    token_line_total(at, input, cached, u64::try_from(at.0.timestamp()).unwrap_or(0) * 1000)
}

/// A `token_count` with an explicit cumulative `total_tokens`.
fn token_line_total(at: Timestamp, input: u64, cached: u64, total: u64) -> String {
    json!({"timestamp": stamp(at), "ordinal": 1, "type": "event_msg", "payload": {"type": "token_count", "info": {
        "total_token_usage": {"input_tokens": input * 3, "cached_input_tokens": cached * 3, "total_tokens": total},
        "last_token_usage": {"input_tokens": input, "cached_input_tokens": cached, "output_tokens": 100},
        "model_context_window": 475000}}})
    .to_string()
}

/// A `token_count` with `info` as given (for missing or invalid totals).
fn token_line_info(at: Timestamp, info: Value) -> String {
    json!({"timestamp": stamp(at), "ordinal": 1, "type": "event_msg", "payload": {"type": "token_count", "info": info}}).to_string()
}

fn context_line(at: Timestamp, model: &str) -> String {
    json!({"timestamp": stamp(at), "ordinal": 1, "type": "turn_context", "payload": {"cwd": "/x", "model": model}}).to_string()
}

fn meta_line(at: Timestamp) -> String {
    json!({"timestamp": stamp(at), "ordinal": 0, "type": "session_meta", "payload": {"id": THREAD}}).to_string()
}

/// A `compacted` record padded to `bytes` (real ones exceed 1 MB), with its
/// keys in the order Codex writes them: the record type comes before the
/// payload, so a line too long to parse is still recognised by its start.
fn compacted_line(at: Timestamp, bytes: usize) -> String {
    format!(r#"{{"timestamp":"{}","ordinal":1,"type":"compacted","payload":{{"message":"{}"}}}}"#, stamp(at), "s".repeat(bytes))
}

fn lines_bytes(lines: &[String]) -> Vec<u8> {
    let mut text = lines.join("\n");
    text.push('\n');
    text.into_bytes()
}

fn usage(at_s: i64, input: u64, cached: u64) -> Usage {
    Usage { at: t(at_s), input, cached, model: Some(MODEL.into()), restarts: 0, compactions: 0 }
}

/// `<sessions>/2026/10/29/rollout-...-<thread>.jsonl`.
fn write_rollout(sessions: &Path, thread: &str, lines: &[String]) -> PathBuf {
    let path = sessions.join(format!("2026/10/29/rollout-2026-10-29T14-00-00-{thread}.jsonl"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, lines_bytes(lines)).unwrap();
    path
}

fn append_rollout(path: &Path, lines: &[String]) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(&lines_bytes(lines)).unwrap();
}

/// A Codex home whose `config.toml` gives vigil `timeout_s` (None: no file).
fn codex_home(timeout_s: Option<u64>) -> (tempfile::TempDir, PathBuf) {
    let home = tempfile::tempdir().unwrap();
    let sessions = home.path().join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    if let Some(timeout) = timeout_s {
        std::fs::write(home.path().join("config.toml"), format!("[mcp_servers.vigil]\ncommand = \"vigil\"\nargs = [\"mcp\"]\ntool_timeout_sec = {timeout}\n")).unwrap();
    }
    (home, sessions)
}

fn learned(note: &crate::cache::CacheNote) -> (u64, u64, u64, u64, bool) {
    match note.calibration.as_ref() {
        Some(CalibrationNote::Learned { window_s, hits, misses, paused, .. }) => (note.interval_s, *window_s, *hits, *misses, *paused),
        other => panic!("expected a learned note, got {other:?} in {note:?}"),
    }
}

// ---- the rule ----

#[test]
fn the_codex_rule_is_the_owner_s_option_b() {
    // why: owner design option B (2026-12-09): start 330 s, +20 s per hit,
    //      x0.6 per miss, bounds 180..=900 s, two misses within one hour
    //      freeze climbing for one hour. Claude is not calibrated (its
    //      transcript states the TTL), so it has no row.
    // proves: CLAIM(calibrate-rule)
    assert_eq!(
        codex_rule(),
        Rule { start_s: 330, step_s: 20, shrink_percent: 60, min_s: 180, max_s: 900, incident_s: 3600, pause_s: 3600 }
    );
    assert_eq!(rule("claude"), None);
    assert_eq!(rule("antigravity"), None);
    // Q-23 (owner, 2026-12-09): misses within this many seconds are one eviction.
    assert_eq!(SAME_EVICTION_S, 60);
    let fresh = ModelState::new(&codex_rule());
    assert_eq!((fresh.window_s, fresh.hits, fresh.misses, fresh.paused(t(0))), (330, 0, 0, false));
}

#[test]
fn each_hit_at_the_current_window_adds_20_s_up_to_900() {
    // why: linear climb, 5.5 min + 0.34 min per hit (the owner's staircase
    //      fitted within 10%). 330 -> 350 -> 370; from 890 one hit reaches
    //      the 900 ceiling and the next stays there (still counted).
    // proves: CLAIM(calibrate-rule)
    let rule = codex_rule();
    let mut state = ModelState::new(&rule);
    assert!(state.apply(&rule, Outcome::Hit, 330, t(0)));
    assert_eq!(state.window_s, 350);
    assert!(state.apply(&rule, Outcome::Hit, 350, t(400)));
    assert_eq!((state.window_s, state.hits), (370, 2));
    state.window_s = 890;
    assert!(state.apply(&rule, Outcome::Hit, 890, t(1000)));
    assert_eq!(state.window_s, 900);
    assert!(state.apply(&rule, Outcome::Hit, 900, t(2000)));
    assert_eq!((state.window_s, state.hits), (900, 4));
}

#[test]
fn a_hit_at_a_shorter_wait_than_the_window_is_no_evidence_and_does_not_climb() {
    // why: "never grow on a wrong classification". A wake that blocked 270 s
    //      (Codex tool timeout clamp, or a second session that probed the
    //      old window after the first climbed) says nothing about 330 s.
    //      The hit is still counted: `hits` is what was observed.
    // catches: climbing on every hit regardless of what was probed.
    let rule = codex_rule();
    let mut state = ModelState::new(&rule);
    assert!(!state.apply(&rule, Outcome::Hit, 270, t(0)));
    assert_eq!((state.window_s, state.hits), (330, 1));
    assert!(!state.apply(&rule, Outcome::Hit, 329, t(10)));
    assert_eq!((state.window_s, state.hits), (330, 2));
    // Control: the same hit at the window climbs.
    assert!(state.apply(&rule, Outcome::Hit, 330, t(20)));
    assert_eq!(state.window_s, 350);
}

#[test]
fn a_miss_cuts_the_window_to_60_percent_and_never_below_180() {
    // why: option B "on a miss: window x 0.6", floor 180 s. 330 -> 198 ->
    //      180 (118.8 is below the floor) -> 180. Misses an hour and more
    //      apart, so no pause interferes.
    // proves: CLAIM(calibrate-rule)
    let rule = codex_rule();
    let mut state = ModelState::new(&rule);
    assert!(state.apply(&rule, Outcome::Miss, 330, t(0)));
    assert_eq!(state.window_s, 198);
    assert!(state.apply(&rule, Outcome::Miss, 198, t(4000)));
    assert_eq!(state.window_s, 180);
    assert!(state.apply(&rule, Outcome::Miss, 180, t(8000)));
    assert_eq!((state.window_s, state.misses), (180, 3));
    assert!(!state.paused(t(8001)));
}

#[test]
fn a_miss_after_a_wait_well_past_the_window_is_ignored() {
    // why: a miss after 20 minutes says nothing about a 330 s window; only a
    //      miss within the window (plus 60 s of request time) cuts it. It
    //      is still counted as an eviction (S2: it is evidence the cache was
    //      gone, only not about this window) but one miss starts no pause.
    let rule = codex_rule();
    let mut state = ModelState::new(&rule);
    assert!(!state.apply(&rule, Outcome::Miss, 1200, t(0)));
    assert_eq!((state.window_s, state.misses, state.last_miss_at, state.paused_until), (330, 1, Some(t(0)), None));
    assert!(state.apply(&rule, Outcome::Miss, 390, t(10)));
    assert_eq!(state.window_s, 198);
}

#[test]
fn two_misses_within_an_hour_freeze_climbing_for_an_hour_but_misses_still_cut() {
    // why: option B incident pause. Misses at 0 and 3599 s -> paused until
    //      3599 + 3600. A hit during the pause counts but does not climb; a
    //      third miss during the pause still cuts; the first hit after the
    //      pause climbs again. Control: misses 3601 s apart start no pause.
    // proves: CLAIM(calibrate-rule)
    let rule = codex_rule();
    let mut state = ModelState::new(&rule);
    state.window_s = 600;
    state.apply(&rule, Outcome::Miss, 600, t(0));
    assert_eq!(state.window_s, 360);
    assert!(!state.paused(t(1)));
    state.apply(&rule, Outcome::Miss, 360, t(3599));
    assert_eq!(state.window_s, 216);
    assert!(state.paused(t(3600)));
    assert!(state.apply(&rule, Outcome::Hit, 216, t(4000)));
    assert_eq!((state.window_s, state.hits), (216, 1), "a paused hit counts but does not climb");
    state.apply(&rule, Outcome::Miss, 216, t(5000));
    assert_eq!(state.window_s, 180, "misses still cut while paused");
    assert!(state.paused(t(5000 + 3599)), "the third miss within an hour extends the pause");
    assert!(!state.paused(t(5000 + 3600)));
    assert!(state.apply(&rule, Outcome::Hit, 180, t(5000 + 3600)));
    assert_eq!(state.window_s, 200);

    let mut control = ModelState::new(&rule);
    control.apply(&rule, Outcome::Miss, 330, t(0));
    control.apply(&rule, Outcome::Miss, 198, t(3601));
    assert!(!control.paused(t(3602)));
}

#[test]
fn misses_within_60_s_are_one_eviction_and_two_evictions_in_an_hour_pause_climbing() {
    // why: S2 / Q-23 (owner, 2026-12-09, "B: one eviction = one miss"):
    //      misses whose event times fall within 60 s of each other, across
    //      sessions, are one eviction. Two evictions (more than 60 s apart)
    //      within an hour freeze climbing for an hour. The second session's
    //      miss probed the old 330 s window, so it does not cut again: the
    //      pause is accounted separately from the single-cut probe gate.
    // catches: incident bookkeeping behind the probe gate (a second session's
    //      miss never reached it) and a pause on one eviction seen twice.
    let rule = codex_rule();
    let miss_pair = |gap_s: i64| {
        let mut state = ModelState::new(&rule);
        state.apply(&rule, Outcome::Miss, 330, t(0));
        state.apply(&rule, Outcome::Miss, 330, t(gap_s));
        state
    };
    let one = miss_pair(59);
    assert_eq!((one.window_s, one.misses), (198, 2), "one cut for one eviction");
    assert!(!one.paused(t(100)), "59 s apart is one eviction");
    let same = miss_pair(60);
    assert!(!same.paused(t(100)), "exactly 60 s is still one eviction");

    let two = miss_pair(61);
    assert_eq!((two.window_s, two.misses), (198, 2));
    assert!(two.paused(t(100)), "61 s apart is two evictions");
    assert!(two.paused(t(61 + 3599)));
    assert!(!two.paused(t(61 + 3600)), "the pause runs an hour from the later eviction");
    let mut climb = two.clone();
    assert!(climb.apply(&rule, Outcome::Hit, 198, t(500)));
    assert_eq!(climb.window_s, 198, "paused: a hit counts but does not climb");
    let mut control = one;
    assert!(control.apply(&rule, Outcome::Hit, 198, t(500)));
    assert_eq!(control.window_s, 218, "one eviction does not pause");
}

#[test]
fn chained_misses_pause_climbing_from_the_first_event_in_each_group() {
    // why: S2 regression. Advancing the grouping boundary on every miss
    //      absorbs a sustained bad period forever, even with ineligible probes.
    // catches: grouping against the latest miss instead of the group's first event.
    let rule = codex_rule();
    for times in [[0, 50, 100], [0, 60, 120]] {
        let mut state = ModelState::new(&rule);
        for at in times {
            state.apply(&rule, Outcome::Miss, 330, t(at));
        }
        let last = times[2];
        assert_eq!(state.paused_until, Some(t(last + 3600)), "chain {times:?}");
        assert_eq!(state.eviction_started_at, Some(t(last)));
        assert_eq!((state.window_s, state.misses), (198, 3));
        assert!(state.apply(&rule, Outcome::Hit, 198, t(last + 1)));
        assert_eq!(state.window_s, 198, "an eligible hit cannot climb during the pause");
    }
}

#[test]
fn sub_second_miss_times_reach_the_same_state_in_either_order_through_the_ledger() {
    // why: rollouts carry milliseconds but the ledger stores whole seconds,
    //      so a stored miss loses its fraction before the next one is compared.
    // catches: two misses 60.3 s apart pausing in time order but not reversed
    //          (r3 S4; r3-repros/anchor_witness.sh case 3).
    let rule = codex_rule();
    let early = t(300).plus_duration(std::time::Duration::from_millis(900));
    let late = t(361).plus_duration(std::time::Duration::from_millis(200));
    let stored = |state: &ModelState| -> ModelState {
        serde_json::from_value(serde_json::to_value(state).unwrap()).unwrap()
    };
    let after = |first: Timestamp, second: Timestamp| {
        let mut state = ModelState::new(&rule);
        state.apply(&rule, Outcome::Miss, 330, first);
        let mut state = stored(&state);
        state.apply(&rule, Outcome::Miss, 330, second);
        stored(&state)
    };
    let chronological = after(early, late);
    assert_eq!(chronological, after(late, early));
    assert_eq!(chronological.paused_until, Some(t(361 + 3600)));
}

#[test]
fn the_incident_pause_does_not_depend_on_the_order_misses_are_resolved_in() {
    // why: S2. Sessions return to vigil in any order, so a miss with an
    //      earlier event time can arrive after a later one. Event-time
    //      distance is absolute, the pause is anchored to the later event,
    //      the larger `paused_until` is kept and `last_miss_at` never moves
    //      back: both orders reach the same state.
    let rule = codex_rule();
    let state_after = |first: i64, second: i64, window_s: u64| {
        let mut state = ModelState::new(&rule);
        state.window_s = window_s;
        state.apply(&rule, Outcome::Miss, window_s, t(first));
        state.apply(&rule, Outcome::Miss, window_s, t(second));
        state
    };
    for (early, late, paused) in [(300, 300, false), (300, 360, false), (300, 361, true), (300, 359, false), (300, 3899, true), (300, 4000, false)] {
        let chronological = state_after(early, late, 330);
        let reversed = state_after(late, early, 330);
        assert_eq!(chronological, reversed, "misses at {early} and {late}");
        assert_eq!(reversed.paused(t(late + 1)), paused, "misses at {early} and {late}");
        assert_eq!(reversed.last_miss_at, Some(t(late)), "last_miss_at never moves back");
        let anchor = if late - early <= 60 { early } else { late };
        assert_eq!(reversed.eviction_started_at, Some(t(anchor)));
    }
    // Two eligible 180 s misses (the floor) a minute apart: the reviewer's pair.
    let reversed = state_after(341, 280, 180);
    assert_eq!(reversed, state_after(280, 341, 180));
    assert!(reversed.paused(t(342)));
    assert_eq!(reversed.paused_until, Some(t(341 + 3600)));
    // A later pause is never shortened by an earlier-dated miss.
    let mut state = ModelState::new(&rule);
    for at in [0, 100, 5000] {
        state.apply(&rule, Outcome::Miss, 330, t(at));
    }
    let before = state.paused_until;
    state.apply(&rule, Outcome::Miss, 330, t(50));
    assert_eq!(state.paused_until, before);
    assert_eq!(state.last_miss_at, Some(t(5000)));
}

// ---- classification ----

#[test]
fn reuse_of_at_least_80_percent_is_a_hit_and_below_20_percent_a_miss() {
    // why: option B thresholds on cached_input_tokens(next) / input(prev):
    //      >= 0.8 hit, < 0.2 miss, in between ignored (partial reuse).
    let prev = usage(0, 100_000, 90_000);
    assert_eq!(classify(&prev, &usage(335, 110_000, 100_000)), Verdict::Hit);
    assert_eq!(classify(&prev, &usage(335, 110_000, 80_000)), Verdict::Hit, "exactly 0.8");
    assert_eq!(classify(&prev, &usage(335, 110_000, 79_999)), Verdict::Ignored("partial reuse"));
    assert_eq!(classify(&prev, &usage(335, 110_000, 50_000)), Verdict::Ignored("partial reuse"));
    assert_eq!(classify(&prev, &usage(335, 110_000, 20_000)), Verdict::Ignored("partial reuse"), "exactly 0.2");
    assert_eq!(classify(&prev, &usage(335, 110_000, 19_999)), Verdict::Miss);
    assert_eq!(classify(&prev, &usage(335, 110_000, 0)), Verdict::Miss);
}

#[test]
fn a_compacted_prompt_is_never_a_miss_and_never_a_hit() {
    // why: compaction rewrites the prompt, so its prefix is gone and reuse
    //      drops to ~0 although the cache was warm. Rule: input < 0.9 x
    //      previous, or a `compacted` record between the two, is ignored.
    //      The shrunk prompt fully cached (85%) must not count as a hit
    //      either; a compaction whose new prompt grew back must not count.
    let prev = usage(0, 100_000, 0);
    assert_eq!(classify(&prev, &usage(300, 30_000, 0)), Verdict::Ignored("prompt shrank"));
    assert_eq!(classify(&prev, &usage(300, 85_000, 85_000)), Verdict::Ignored("prompt shrank"));
    let mut regrown = usage(300, 120_000, 0);
    regrown.compactions = 1;
    assert_eq!(classify(&prev, &regrown), Verdict::Ignored("prompt shrank"));
    // Control: 90% of the previous prompt is not a shrink.
    assert_eq!(classify(&prev, &usage(300, 90_000, 0)), Verdict::Miss);
}

#[test]
fn a_model_switch_a_restart_an_unknown_model_or_a_tiny_prompt_is_ignored() {
    // why: a different model has a different cache; a restarted session
    //      sends a new prompt; a usage before any turn_context in what was
    //      read has no model to file it under; a prompt under 1024 tokens is
    //      below the provider's cache minimum.
    let prev = usage(0, 100_000, 0);
    let mut switched = usage(300, 100_000, 0);
    switched.model = Some("gpt-6-luna".into());
    assert_eq!(classify(&prev, &switched), Verdict::Ignored("model changed"));
    let mut restarted = usage(300, 100_000, 0);
    restarted.restarts = 1;
    assert_eq!(classify(&prev, &restarted), Verdict::Ignored("session restarted"));
    let mut unknown = usage(300, 100_000, 0);
    unknown.model = None;
    assert_eq!(classify(&prev, &unknown), Verdict::Ignored("model unknown"));
    assert_eq!(classify(&usage(0, 1000, 0), &usage(300, 1000, 0)), Verdict::Ignored("prompt too small"));
}

// ---- reading a rollout ----

#[test]
fn rollout_usages_carry_model_restarts_and_compactions_and_skip_junk() {
    // why: the classifier needs, per token_count, the model of the newest
    //      turn_context before it and how many session_meta / compacted
    //      records preceded it. A compacted record larger than the line
    //      parse limit (real ones exceed 1 MB) must still be counted; a
    //      token_count without info, junk and a torn last line are skipped.
    let lines = vec![
        meta_line(t(-100)),
        token_line(t(-90), 5000, 0),
        context_line(t(-80), MODEL),
        token_line(t(-70), 6000, 5000),
        json!({"timestamp": stamp(t(-65)), "type": "event_msg", "payload": {"type": "token_count", "info": null}}).to_string(),
        "not json".to_string(),
        compacted_line(t(-60), 200 * 1024),
        token_line(t(-50), 3000, 0),
        meta_line(t(-40)),
        context_line(t(-30), "gpt-6-luna"),
        token_line(t(-20), 3500, 3000),
    ];
    let mut bytes = lines_bytes(&lines);
    bytes.extend_from_slice(br#"{"timestamp":"2026-10-29T14:03:11Z","type":"event_msg","payload":{"type":"token_co"#);
    let got = rollout_usages(&bytes);
    let summary: Vec<_> = got.iter().map(|u| (u.at, u.input, u.cached, u.model.clone(), u.restarts, u.compactions)).collect();
    assert_eq!(
        summary,
        vec![
            (t(-90), 5000, 0, None, 1, 0),
            (t(-70), 6000, 5000, Some(MODEL.to_string()), 1, 0),
            (t(-50), 3000, 0, Some(MODEL.to_string()), 1, 1),
            (t(-20), 3500, 3000, Some("gpt-6-luna".to_string()), 2, 1),
        ]
    );
    assert_eq!(rollout_model(&bytes), Some("gpt-6-luna".to_string()));
    assert_eq!(rollout_model(b"junk\n"), None);
}

// ---- resolving a wake ----

fn wake(rollout: &Path, started_s: i64, ended_s: i64, interval_s: u64) -> Wake {
    Wake { rollout: rollout.to_path_buf(), started_at: t(started_s), ended_at: t(ended_s), interval_s, awake: true }
}

#[test]
fn a_full_wait_followed_by_a_warm_request_is_a_hit_probed_at_the_blocked_window() {
    // why: the request that issued the call finished at -2 s, the call
    //      blocked 0..330, the next request finished at 336 reusing it all.
    //      The probe is what vigil blocked (330), not the request gap.
    let path = PathBuf::from("/r");
    let usages = vec![usage(-40, 80_000, 70_000), usage(-2, 100_000, 90_000), usage(336, 101_000, 100_000)];
    assert_eq!(
        resolve(&wake(&path, 0, 330, 330), &usages, t(340)),
        Resolution::Counted { model: MODEL.into(), outcome: Outcome::Hit, probe_s: 330, at: t(336) }
    );
    let cold = vec![usage(-2, 100_000, 90_000), usage(336, 101_000, 0)];
    assert_eq!(
        resolve(&wake(&path, 0, 330, 330), &cold, t(340)),
        Resolution::Counted { model: MODEL.into(), outcome: Outcome::Miss, probe_s: 330, at: t(336) }
    );
}

#[test]
fn a_wait_across_host_suspend_is_ignored() {
    // why: option B "only count gaps during which vigil itself was awake":
    //      a suspended host makes the gap look longer than the wait. Wall
    //      time 400 s against 330 s of monotonic time is a suspend; 335 s is
    //      scheduling noise.
    assert!(!awake(t(0), t(400), Duration::from_secs(330)));
    assert!(awake(t(0), t(335), Duration::from_secs(330)));
    assert!(awake(t(0), t(330), Duration::from_secs(330)));
    let path = PathBuf::from("/r");
    let usages = vec![usage(-2, 100_000, 90_000), usage(406, 101_000, 0)];
    let mut slept = wake(&path, 0, 400, 330);
    slept.awake = false;
    assert_eq!(resolve(&slept, &usages, t(410)), Resolution::Ignored("host suspended"));
}

#[test]
fn a_wake_is_kept_until_the_next_request_is_written_and_dropped_after_two_hours() {
    let path = PathBuf::from("/r");
    let usages = vec![usage(-2, 100_000, 90_000)];
    assert_eq!(resolve(&wake(&path, 0, 330, 330), &usages, t(400)), Resolution::NotYet);
    assert_eq!(resolve(&wake(&path, 0, 330, 330), &usages, t(330 + 7201)), Resolution::Ignored("no request after the wait"));
}

#[test]
fn a_request_during_the_wait_or_a_long_gap_outside_it_is_ignored() {
    // why: the gap must be vigil's wait. A request that finished 100 s into
    //      the call means the session was busy; a next request 10 minutes
    //      after the call ended means the idle time was not the window.
    let path = PathBuf::from("/r");
    let busy = vec![usage(-2, 100_000, 90_000), usage(100, 100_500, 100_000), usage(336, 101_000, 0)];
    assert_eq!(resolve(&wake(&path, 0, 330, 330), &busy, t(340)), Resolution::Ignored("session was busy during the wait"));
    let late = vec![usage(-2, 100_000, 90_000), usage(930, 101_000, 0)];
    assert_eq!(resolve(&wake(&path, 0, 330, 330), &late, t(940)), Resolution::Ignored("gap longer than the wait"));
    let none_before = vec![usage(336, 101_000, 0)];
    assert_eq!(resolve(&wake(&path, 0, 330, 330), &none_before, t(340)), Resolution::Ignored("no request before the wait"));
}

// ---- the Codex tool timeout ----

#[test]
fn the_window_ceiling_is_codex_s_vigil_tool_timeout_minus_60_s() {
    // why: Codex cuts an MCP call at its `tool_timeout_sec`; 270 s fitted the
    //      README's 330. A 900 s window needs 960. No config, no vigil entry
    //      or no timeout keeps the old 270 s ceiling.
    let vigil = |timeout: &str| format!("[mcp_servers.vigil]\ncommand = \"/nix/store/x-vigil-0.1.0/bin/vigil\"\nargs = [\"mcp\"]\n{timeout}\n");
    assert_eq!(codex_tool_ceiling(Some(&vigil("tool_timeout_sec = 330"))), 270);
    assert_eq!(codex_tool_ceiling(Some(&vigil("tool_timeout_sec = 960"))), 900);
    assert_eq!(codex_tool_ceiling(Some(&vigil("tool_timeout_sec = 600.5"))), 540);
    assert_eq!(codex_tool_ceiling(Some(&vigil(""))), 270);
    assert_eq!(codex_tool_ceiling(Some("[mcp_servers.other]\ncommand = \"x\"\ntool_timeout_sec = 960\n")), 270);
    assert_eq!(
        codex_tool_ceiling(Some("[mcp_servers.watcher]\ncommand = \"/usr/bin/vigil\"\ntool_timeout_sec = 700\n")),
        640,
        "found by its command, whatever the server is called"
    );
    assert_eq!(codex_tool_ceiling(Some("not toml [[[")), 270);
    assert_eq!(codex_tool_ceiling(None), 270);
}

// ---- the ledger and the planned window ----

fn store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::new(dir.path().join("state"));
    (dir, store)
}

#[test]
fn without_a_usable_codex_rollout_the_window_falls_back_to_270_and_says_why() {
    // why: option B fallbacks: no log or no parse -> 270 s and say so.
    //      Wire: codex-default plus calibration.fallback.
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    let fallback = |thread: Option<&str>, sessions: Option<&Path>| {
        let (note, probe) = plan_codex(&store, thread, sessions, t(0));
        assert_eq!(probe, None);
        serde_json::to_value(note).unwrap()
    };
    let want = |reason: &str| json!({"ttl": "5m", "source": "codex-default", "interval_s": 270, "calibration": {"fallback": reason}});
    assert_eq!(fallback(None, Some(&sessions)), want("no CODEX_THREAD_ID"));
    assert_eq!(fallback(Some(THREAD), None), want("no Codex sessions directory"));
    assert_eq!(fallback(Some(THREAD), Some(&sessions)), want("no Codex rollout for this session"));
    write_rollout(&sessions, THREAD, &[token_line(t(-5), 50_000, 0), "junk".into()]);
    assert_eq!(fallback(Some(THREAD), Some(&sessions)), want("no model in the Codex rollout"));
}

#[test]
fn a_model_with_no_state_starts_at_330_s_within_codex_s_tool_timeout() {
    // why: option B "a model with no state starts at 330 s"; never block
    //      longer than Codex allows: with the README's old 330 s timeout the
    //      call blocks 270 s while the learned window stays 330.
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    let rollout = write_rollout(&sessions, THREAD, &[context_line(t(-10), MODEL), token_line(t(-5), 50_000, 0)]);
    let (note, probe) = plan_codex(&store, Some(THREAD), Some(&sessions), t(0));
    assert_eq!(
        serde_json::to_value(&note).unwrap(),
        json!({"ttl": "unknown", "source": "calibrated", "interval_s": 330,
               "calibration": {"model": MODEL, "window_s": 330, "hits": 0, "misses": 0, "paused": false, "ceiling_s": 900}})
    );
    assert_eq!(probe, Some(Probe { thread: THREAD.into(), rollout }));

    let (_old_home, old_sessions) = codex_home(Some(330));
    write_rollout(&old_sessions, THREAD, &[context_line(t(-10), MODEL), token_line(t(-5), 50_000, 0)]);
    let (clamped, _) = plan_codex(&store, Some(THREAD), Some(&old_sessions), t(0));
    assert_eq!(learned(&clamped), (270, 330, 0, 0, false));
}

#[test]
fn a_recorded_wake_is_classified_at_the_next_call_and_learning_is_shared_per_model() {
    // why: the whole loop without the engine. Session A blocks 330 s, its
    //      next request is warm -> 350. Session B (another thread, same
    //      model) starts from the shared 350. A wake whose model then
    //      changed is ignored and leaves 350.
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    let a = write_rollout(&sessions, THREAD, &[context_line(t(-10), MODEL), token_line(t(-2), 100_000, 90_000)]);
    let (_, probe) = plan_codex(&store, Some(THREAD), Some(&sessions), t(0));
    record_wake(&store, &probe.unwrap(), wake(&a, 0, 330, 330), t(330));
    append_rollout(&a, &[token_line(t(336), 101_000, 100_000)]);
    let (note, _) = plan_codex(&store, Some(THREAD), Some(&sessions), t(337));
    assert_eq!(learned(&note), (350, 350, 1, 0, false));

    write_rollout(&sessions, OTHER_THREAD, &[context_line(t(400), MODEL), token_line(t(401), 60_000, 0)]);
    let (other, _) = plan_codex(&store, Some(OTHER_THREAD), Some(&sessions), t(402));
    assert_eq!(learned(&other), (350, 350, 1, 0, false));

    append_rollout(&a, &[token_line(t(998), 101_500, 100_000)]);
    let (_, probe) = plan_codex(&store, Some(THREAD), Some(&sessions), t(1000));
    record_wake(&store, &probe.unwrap(), wake(&a, 1000, 1350, 350), t(1350));
    append_rollout(&a, &[context_line(t(1351), "gpt-6-luna"), token_line(t(1356), 101_000, 0)]);
    plan_codex(&store, Some(THREAD), Some(&sessions), t(1357));
    let ledger = read_ledger(&store);
    assert_eq!(ledger.models[&format!("codex/{MODEL}")].window_s, 350, "a model switch is not a miss");
    assert_eq!(ledger.models[&format!("codex/{MODEL}")].misses, 0);
}

#[test]
fn a_wake_on_a_replaced_rollout_is_dropped_as_a_restart() {
    // why: a restarted session writes a new rollout; its first request
    //      sends a fresh prompt, which would read as a miss.
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    let old = write_rollout(&sessions, THREAD, &[context_line(t(-10), MODEL), token_line(t(-2), 100_000, 90_000)]);
    let (_, probe) = plan_codex(&store, Some(THREAD), Some(&sessions), t(0));
    record_wake(&store, &probe.unwrap(), wake(&old, 0, 330, 330), t(330));
    let newer = sessions.join(format!("2026/10/30/rollout-2026-10-30T09-00-00-{THREAD}.jsonl"));
    std::fs::create_dir_all(newer.parent().unwrap()).unwrap();
    std::fs::write(&newer, lines_bytes(&[meta_line(t(340)), context_line(t(341), MODEL), token_line(t(345), 101_000, 0)])).unwrap();
    // Make the new file the newest regardless of filesystem timestamp granularity.
    set_age(&old, Timestamp(chrono::Utc::now()), 100);
    let (note, _) = plan_codex(&store, Some(THREAD), Some(&sessions), t(346));
    assert_eq!(learned(&note), (330, 330, 0, 0, false));
    assert!(read_ledger(&store).threads[THREAD].pending.is_none());
}

#[test]
fn sessions_resolving_at_once_lose_no_update() {
    // why: option B "safe with several sessions updating at once". Eight
    //      sessions (separate Store handles on one root, as separate
    //      processes) each resolve a cold 330 s wake concurrently. Every
    //      miss is kept (misses == 8; a lost write would show fewer) and
    //      every pending wake is gone. Only the first cuts (330 -> 198): the
    //      others probed 330 s, which says nothing about 198 s, so one
    //      provider hiccup seen by eight sessions is one cut, not eight.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("state");
    let (_home, sessions) = codex_home(Some(960));
    let threads: Vec<String> = (0..8).map(|n| format!("01a24e87-9e75-73a3-a306-b33e7b94f2{n:02}")).collect();
    for thread in &threads {
        let store = Store::new(&root);
        let path = write_rollout(&sessions, thread, &[context_line(t(-10), MODEL), token_line(t(-2), 100_000, 90_000)]);
        let (_, probe) = plan_codex(&store, Some(thread), Some(&sessions), t(0));
        record_wake(&store, &probe.unwrap(), wake(&path, 0, 330, 330), t(330));
        append_rollout(&path, &[token_line(t(336), 101_000, 0)]);
    }
    std::thread::scope(|scope| {
        for thread in &threads {
            let (root, sessions) = (root.clone(), sessions.clone());
            scope.spawn(move || plan_codex(&Store::new(&root), Some(thread), Some(&sessions), t(337)));
        }
    });
    let ledger = read_ledger(&Store::new(&root));
    let state = &ledger.models[&format!("codex/{MODEL}")];
    assert_eq!((state.misses, state.hits, state.window_s), (8, 0, 198));
    // S2 / Q-23: eight sessions missing within a second are one eviction, so
    // climbing is not paused and a hit at 198 s still climbs.
    assert!(!state.paused(t(338)));
    let mut next = state.clone();
    assert!(next.apply(&codex_rule(), Outcome::Hit, 198, t(400)));
    assert_eq!(next.window_s, 218);
    assert!(ledger.threads.values().all(|thread| thread.pending.is_none()));
}

#[test]
fn reset_forgets_one_model_or_all() {
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    for (thread, model) in [(THREAD, MODEL), (OTHER_THREAD, "gpt-6-luna")] {
        let path = write_rollout(&sessions, thread, &[context_line(t(-10), model), token_line(t(-2), 100_000, 90_000)]);
        let (_, probe) = plan_codex(&store, Some(thread), Some(&sessions), t(0));
        record_wake(&store, &probe.unwrap(), wake(&path, 0, 330, 330), t(330));
        append_rollout(&path, &[token_line(t(336), 101_000, 100_000)]);
        plan_codex(&store, Some(thread), Some(&sessions), t(337));
    }
    assert_eq!(read_ledger(&store).models.len(), 2);
    assert_eq!(reset(&store, Some(MODEL)).unwrap(), 1);
    assert_eq!(read_ledger(&store).models.keys().cloned().collect::<Vec<_>>(), vec!["codex/gpt-6-luna".to_string()]);
    assert_eq!(reset(&store, None).unwrap(), 1);
    assert!(read_ledger(&store).models.is_empty());
}

#[test]
fn backfill_seeds_models_without_state_using_the_same_classification() {
    // why: lower priority. One rollout: a warm 400 s gap (hit, probed at
    //      400 - 60 = 340 >= 330 -> 350), a compaction (ignored), a cold
    //      200 s gap (miss -> 210). Gaps under the 180 s floor say nothing
    //      about any window and are not observations. A model that already
    //      has state is kept.
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    write_rollout(
        &sessions,
        THREAD,
        &[
            context_line(t(0), MODEL),
            token_line(t(10), 100_000, 0),
            token_line(t(410), 101_000, 100_000),
            token_line(t(420), 30_000, 0),
            token_line(t(620), 31_000, 0),
        ],
    );
    let report = backfill(&store, &sessions).unwrap();
    assert_eq!((report.rollouts, report.hits, report.misses), (1, 1, 1));
    assert_eq!(report.seeded, vec![format!("codex/{MODEL}")]);
    assert_eq!(read_ledger(&store).models[&format!("codex/{MODEL}")].window_s, 210);
    let again = backfill(&store, &sessions).unwrap();
    assert_eq!((again.seeded.len(), again.kept.clone()), (0, vec![format!("codex/{MODEL}")]));
}

// ---- repeated and ambiguous token_count notifications (S1) ----

/// A call that blocked 0..330 after a warm request at -2 (cumulative total
/// 1 000 000), its wake recorded against the returned rollout.
fn wake_after_a_warm_request(store: &Store, sessions: &Path, thread: &str) -> PathBuf {
    let path = write_rollout(sessions, thread, &[context_line(t(-10), MODEL), token_line_total(t(-2), 100_000, 90_000, 1_000_000)]);
    let (_, probe) = plan_codex(store, Some(thread), Some(sessions), t(0));
    record_wake(store, &probe.unwrap(), wake(&path, 0, 330, 330), t(330));
    path
}

/// The same snapshot Codex repeats for a usage or rate-limit update.
fn repeat_of_the_warm_request(at_s: i64) -> String {
    token_line_total(t(at_s), 100_000, 90_000, 1_000_000)
}

#[test]
fn an_unchanged_warm_notification_before_a_cold_request_is_not_a_hit() {
    // why: S1 (blocker). Codex repeats `token_count` with the same cumulative
    //      totals and the same last usage; it is a notification, not a model
    //      request. After a 330 s wake the repeat of the warm request at
    //      +333 s read as a hit, consumed the wake, and the cold request at
    //      +338 s was never learned: the window grew on an eviction.
    // proves: CLAIM(calibrate-request-identity)
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    let path = wake_after_a_warm_request(&store, &sessions, THREAD);
    append_rollout(&path, &[repeat_of_the_warm_request(333), token_line_total(t(338), 101_000, 0, 1_101_000)]);
    let (note, _) = plan_codex(&store, Some(THREAD), Some(&sessions), t(339));
    assert_eq!(learned(&note), (198, 198, 0, 1, false), "the cold request is a miss: it shrinks the window");
}

#[test]
fn a_wake_stays_pending_while_only_a_repeated_notification_follows() {
    // why: S1. With no accepted next request the wake is not resolved: it is
    //      kept, and the real request that comes later is still judged.
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    let path = wake_after_a_warm_request(&store, &sessions, THREAD);
    append_rollout(&path, &[repeat_of_the_warm_request(333)]);
    let (note, _) = plan_codex(&store, Some(THREAD), Some(&sessions), t(340));
    assert_eq!(learned(&note), (330, 330, 0, 0, false));
    assert!(read_ledger(&store).threads[THREAD].pending.is_some(), "the wake stays pending");
    append_rollout(&path, &[token_line_total(t(345), 101_000, 100_000, 1_101_000)]);
    let (note, _) = plan_codex(&store, Some(THREAD), Some(&sessions), t(346));
    assert_eq!(learned(&note), (350, 350, 1, 0, false), "the genuine next request is a hit");
}

#[test]
fn a_notification_with_missing_or_invalid_totals_is_no_classified_request() {
    // why: S1. Without a cumulative total the notification cannot be told
    //      from a repeat, so it is ambiguous: the warm-looking notification
    //      at +333 s must not be the next request. The cold request after it
    //      is.
    let variants = [
        ("no total_token_usage", json!({"last_token_usage": {"input_tokens": 100_000, "cached_input_tokens": 90_000}})),
        ("no total_tokens", json!({"total_token_usage": {"input_tokens": 300_000}, "last_token_usage": {"input_tokens": 100_000, "cached_input_tokens": 90_000}})),
        ("a text total", json!({"total_token_usage": {"total_tokens": "1000"}, "last_token_usage": {"input_tokens": 100_000, "cached_input_tokens": 90_000}})),
        ("a negative total", json!({"total_token_usage": {"total_tokens": -5}, "last_token_usage": {"input_tokens": 100_000, "cached_input_tokens": 90_000}})),
        ("a null total", json!({"total_token_usage": null, "last_token_usage": {"input_tokens": 100_000, "cached_input_tokens": 90_000}})),
    ];
    for (what, info) in variants {
        let (_dir, store) = store();
        let (_home, sessions) = codex_home(Some(960));
        let path = wake_after_a_warm_request(&store, &sessions, THREAD);
        append_rollout(&path, &[token_line_info(t(333), info), token_line_total(t(338), 101_000, 0, 1_101_000)]);
        let (note, _) = plan_codex(&store, Some(THREAD), Some(&sessions), t(339));
        assert_eq!(learned(&note), (198, 198, 0, 1, false), "{what}");
    }
}

#[test]
fn a_compaction_summary_repeating_the_totals_is_not_a_request() {
    // why: S1. After a compaction Codex writes a zero-input summary notification
    //      under the unchanged totals. It is no request; the compaction
    //      still makes the request after it ineligible (prompt shrank).
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    let path = wake_after_a_warm_request(&store, &sessions, THREAD);
    append_rollout(&path, &[compacted_line(t(332), 200), token_line_total(t(333), 0, 0, 1_000_000), token_line_total(t(338), 101_000, 0, 1_101_000)]);
    let usages = rollout_usages(&std::fs::read(&path).unwrap());
    assert_eq!(usages.iter().map(|usage| (usage.input, usage.compactions)).collect::<Vec<_>>(), vec![(100_000, 0), (101_000, 1)]);
    let (note, _) = plan_codex(&store, Some(THREAD), Some(&sessions), t(339));
    assert_eq!(learned(&note), (330, 330, 0, 0, false), "a compaction is neither a hit nor a miss");
    assert!(read_ledger(&store).threads[THREAD].pending.is_none());
}

#[test]
fn a_total_that_goes_down_breaks_continuity() {
    // why: S1. Cumulative totals only grow within one session. A smaller
    //      total means the counter restarted (a new session, a reset):
    //      nothing is guessed, the next request is ineligible as a restart.
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    let path = wake_after_a_warm_request(&store, &sessions, THREAD);
    append_rollout(&path, &[token_line_total(t(338), 101_000, 0, 500_000)]);
    let usages = rollout_usages(&std::fs::read(&path).unwrap());
    assert_eq!(usages.iter().map(|usage| usage.restarts).collect::<Vec<_>>(), vec![0, 1]);
    let (note, _) = plan_codex(&store, Some(THREAD), Some(&sessions), t(339));
    assert_eq!(learned(&note), (330, 330, 0, 0, false));
    // The counter after the break is the new baseline: its growth is normal.
    append_rollout(&path, &[token_line_total(t(700), 102_000, 101_000, 600_000)]);
    let usages = rollout_usages(&std::fs::read(&path).unwrap());
    assert_eq!(usages.iter().map(|usage| usage.restarts).collect::<Vec<_>>(), vec![0, 1, 1]);
}

#[test]
fn a_skipped_notification_keeps_the_first_timestamp_and_still_records_boundaries() {
    // why: S1. The accepted notification keeps its own time (a repeat does not
    //      move it); a session_meta, compacted or turn_context seen between
    //      two accepted notifications still counts for the next one even
    //      when the notification beside it is skipped.
    let lines = vec![
        context_line(t(-100), MODEL),
        token_line_total(t(-90), 5000, 0, 10_000),
        token_line_total(t(-80), 5000, 0, 10_000),
        meta_line(t(-70)),
        compacted_line(t(-65), 100),
        context_line(t(-60), "gpt-6-luna"),
        token_line_total(t(-50), 5000, 0, 10_000),
        token_line_total(t(-40), 6000, 5000, 16_000),
    ];
    let got = rollout_usages(&lines_bytes(&lines));
    let summary: Vec<_> = got.iter().map(|u| (u.at, u.input, u.model.clone(), u.restarts, u.compactions)).collect();
    assert_eq!(summary, vec![(t(-90), 5000, Some(MODEL.to_string()), 0, 0), (t(-40), 6000, Some("gpt-6-luna".to_string()), 1, 1)]);
}

#[test]
fn backfill_does_not_count_a_repeated_notification_as_a_request() {
    // why: S1. Backfill reads the same usages. A repeat of a cold-looking
    //      request 290 s later is a notification: the real pair is the
    //      400 s warm gap.
    let (_dir, store) = store();
    let (_home, sessions) = codex_home(Some(960));
    write_rollout(
        &sessions,
        THREAD,
        &[
            context_line(t(0), MODEL),
            token_line_total(t(10), 100_000, 0, 1_000_000),
            token_line_total(t(300), 100_000, 0, 1_000_000),
            token_line_total(t(410), 101_000, 100_000, 1_101_000),
        ],
    );
    let report = backfill(&store, &sessions).unwrap();
    assert_eq!((report.hits, report.misses), (1, 0));
    assert_eq!(read_ledger(&store).models[&format!("codex/{MODEL}")].window_s, 350);
}

// ---- the keepalive call ----

async fn codex_call(vigil: &Vigil, id: &crate::watch::WatchId) -> Value {
    let envelope = vigil.keepalive(KeepaliveRequest { watch_id: Some(id.clone()), max_s: None, orchestrator: Some(true), confirm: None, session: false }).await.unwrap();
    let mut value = serde_json::to_value(&envelope).unwrap();
    value["cache"].as_object_mut().unwrap().remove("credit_check");
    value
}

#[tokio::test(start_paused = true)]
async fn a_codex_orchestrator_learns_its_window_across_keepalive_calls() {
    // why: the wiring. First call: no state -> blocks 330 s, `calibrated`.
    //      The next request (written after the call) reuses the prompt ->
    //      the second call blocks 350 s and reports one hit. A call that a
    //      watch ends early records no wake, so it cannot count.
    let (_home, sessions) = codex_home(Some(960));
    let mut config = default_config();
    config.context.codex_thread_id = Some(THREAD.into());
    config.context.codex_sessions_dir = Some(sessions.clone());
    let env = Env::with_clock_and_config(Arc::new(TokioClock::new(spec_instant())), config);
    let probe = ScriptedCreditProbe::new(credit_state(false, CreditSource::Usage));
    let vigil = env.another_process().with_agent_env(AgentEnv { claude_session_id: None, codex: true, antigravity: false }).with_credit_probe(probe);
    let path = env.input_path("w.log");
    write_file(&path, "old\n");
    let mut request = change_request("w", &path, 3000);
    request.deadline_s = Some(7200);
    let id = vigil.create(request).await.unwrap().watch_id;
    let rollout = write_rollout(&sessions, THREAD, &[context_line(t(-10), MODEL), token_line(t(-2), 100_000, 90_000)]);

    let first = codex_call(&vigil, &id).await;
    assert_eq!(first["waited_s"], 330);
    assert_eq!(first["cache"]["source"], "calibrated");
    assert_eq!(first["cache"]["calibration"], json!({"model": MODEL, "window_s": 330, "hits": 0, "misses": 0, "paused": false, "ceiling_s": 900}));

    let after = vigil.clock.now().secs_since(spec_instant());
    append_rollout(&rollout, &[token_line(t(after + 4), 101_000, 100_000)]);
    tokio::time::advance(Duration::from_secs(5)).await;
    let second = codex_call(&vigil, &id).await;
    assert_eq!(second["waited_s"], 350);
    assert_eq!(second["cache"]["calibration"]["hits"], 1);
    assert_eq!(second["cache"]["interval_s"], 350);
    let pending = read_ledger(&vigil.store).threads[THREAD].pending.clone();
    assert_eq!(pending.map(|wake| wake.interval_s), Some(350), "the full 350 s wait is recorded");
    // `vigil calibrate show` reads the same ledger.
    assert_eq!(vigil.calibration_lines(), vec![format!("codex/{MODEL}: window 350 s, 1 hits, 0 misses")]);
    assert_eq!(vigil.calibration_report()["models"][format!("codex/{MODEL}")]["window_s"], 350);
    assert_eq!(vigil.calibration_reset(None).unwrap(), 1);
    assert_eq!(vigil.calibration_lines(), vec!["no calibrated models yet (Codex starts at 330 s)".to_string()]);
}

#[tokio::test(start_paused = true)]
async fn a_codex_call_ended_early_by_a_watch_records_no_wake() {
    let (_home, sessions) = codex_home(Some(960));
    let mut config = default_config();
    config.context.codex_thread_id = Some(THREAD.into());
    config.context.codex_sessions_dir = Some(sessions.clone());
    let env = Env::with_clock_and_config(Arc::new(TokioClock::new(spec_instant())), config);
    let probe = ScriptedCreditProbe::new(credit_state(false, CreditSource::Usage));
    let vigil = env.another_process().with_agent_env(AgentEnv { claude_session_id: None, codex: true, antigravity: false }).with_credit_probe(probe);
    let path = env.input_path("w.log");
    write_file(&path, "old\n");
    let mut request = change_request("w", &path, 30);
    request.deadline_s = Some(7200);
    let id = vigil.create(request).await.unwrap().watch_id;
    write_rollout(&sessions, THREAD, &[context_line(t(-10), MODEL), token_line(t(-2), 100_000, 90_000)]);
    write_file(&path, "new\n");
    let envelope = codex_call(&vigil, &id).await;
    assert!(envelope["waited_s"].as_u64().unwrap() < 330, "{envelope}");
    assert!(read_ledger(&vigil.store).threads.get(THREAD).is_none_or(|thread| thread.pending.is_none()));
}
