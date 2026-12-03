use super::*;
use crate::meter::ReadTap;
use serde_json::{Value, json};
use std::fs::{self, File, FileTimes};
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, UNIX_EPOCH};

const ALPHA: &str = "00000000-0000-4000-8000-000000000001";
const BETA: &str = "00000000-0000-4000-8000-000000000002";
const GAMMA: &str = "00000000-0000-4000-8000-000000000003";

fn now() -> Timestamp {
    crate::testing::at("2026-10-31T12:00:00Z")
}

fn set_modified(file: &File, at: Timestamp) {
    let modified = UNIX_EPOCH + Duration::from_secs(at.0.timestamp() as u64);
    file.set_times(FileTimes::new().set_modified(modified)).unwrap();
}

fn transcript(root: &Path, relative: &str, modified: Timestamp, records: &[Value]) -> PathBuf {
    let path = root.join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut file = File::create(&path).unwrap();
    for record in records {
        writeln!(file, "{record}").unwrap();
    }
    set_modified(&file, modified);
    path
}

fn claude_usage(id: &str, at: Timestamp, usage: Value) -> Value {
    json!({
        "type": "assistant",
        "sessionId": id,
        "timestamp": at,
        "message": {"model": "claude-sonnet-5", "usage": usage}
    })
}

fn claude_transcript(root: &Path, id: &str, modified: Timestamp, records: &[Value]) -> PathBuf {
    transcript(root, &format!("project/{id}.jsonl"), modified, records)
}

fn codex_usage(at: Timestamp, turn: u64, lifetime: u64) -> Value {
    json!({
        "type": "token_usage_record",
        "timestamp": at,
        "payload": {
            "usage": {"input_tokens": turn - 1, "total_tokens": turn},
            "thread_token_usage": {"total_tokens": lifetime}
        }
    })
}

fn burn_window(provider: Provider) -> BurnWindow {
    BurnWindow {
        provider,
        tokens_per_percent: 100,
        observed_pct_per_hour: 16.0,
    }
}

/// An open hold item younger than its P80: the session is live (UWT-10).
fn open_hold(session_id: &str) -> SessionHold<'_> {
    SessionHold { session_id, added_at: now().minus_secs(60), p80_s: Some(900), ended_at: None }
}

fn burn(id: &str, tokens_per_hour: u64, window_pct_per_hour: f64, share_of_burn: f64) -> SessionBurn {
    SessionBurn {
        session_id: id.into(),
        tokens_per_hour,
        window_pct_per_hour,
        share_of_burn,
    }
}

#[test]
fn claude_cache_tokens_rank_sessions_and_leave_background() {
    // why: spec §5 and R3 distinguish the session contribution from the observed window burn.
    // proves: CLAIM(claude-token-accounting), CLAIM(session-burn-share), CLAIM(config-rate-source)
    // catches: M-130 omit Claude cache-read or cache-creation tokens.
    // catches: M-134 rank by filename rather than descending share.
    // catches: M-135 divide by attributed burn rather than observed burn.
    // catches: M-136 report the fixed fallback as a learned rate.
    let dir = tempfile::tempdir().unwrap();
    let at = now().minus_secs(21);
    claude_transcript(dir.path(), ALPHA, now(), &[
        claude_usage(ALPHA, at, json!({"input_tokens": 43, "output_tokens": 7})),
    ]);
    claude_transcript(dir.path(), BETA, now(), &[
        claude_usage(BETA, at, json!({
            "input_tokens": 12,
            "cache_read_input_tokens": 49,
            "cache_creation_input_tokens": 32,
            "output_tokens": 7
        })),
        claude_usage(BETA, at.plus_secs(1), json!({"input_tokens": 81, "output_tokens": 19})),
    ]);

    let holds = [open_hold(ALPHA), open_hold(BETA)];
    let result = attribute_sessions(dir.path(), burn_window(Provider::Claude), &holds, now());
    let rate_source = serde_json::to_value(&result).unwrap()["rate_source"].clone();
    // 200 and 50 tokens in 15 min are 800 and 200 tokens/h. With 100
    // tokens/point, the rates are 8 and 2 points/h out of 16 observed.
    // A second window conversion changes the contributions and remainder.
    let other_window = BurnWindow {
        tokens_per_percent: 200,
        ..burn_window(Provider::Claude)
    };
    let other = attribute_sessions(dir.path(), other_window, &holds, now());
    assert_eq!(
        (
            result.sessions,
            result.background_pct_per_hour,
            rate_source,
            other.sessions,
            other.background_pct_per_hour,
        ),
        (
            vec![burn(BETA, 800, 8.0, 0.5), burn(ALPHA, 200, 2.0, 0.125)],
            6.0,
            json!("config"),
            vec![burn(BETA, 800, 4.0, 0.25), burn(ALPHA, 200, 1.0, 0.0625)],
            11.0,
        )
    );
}

#[test]
fn codex_counts_turn_usage_in_nested_rollouts() {
    // why: Codex's lifetime total would make an old session dominate a small recent turn.
    // proves: CLAIM(codex-turn-accounting)
    // catches: M-131 read thread_token_usage instead of per-response usage.
    let dir = tempfile::tempdir().unwrap();
    let at = now().minus_secs(10);
    transcript(
        dir.path(),
        &format!("2026/10/31/rollout-2026-10-31T11-59-00-{ALPHA}.jsonl"),
        now(),
        &[
            json!({
                "type": "session_meta",
                "timestamp": at.minus_secs(50),
                "payload": {"session_id": ALPHA}
            }),
            codex_usage(at, 65, 6265),
            codex_usage(at.plus_secs(1), 35, 6300),
            json!({"type": "token_usage_record", "payload": {"usage": {"total_tokens": 900}}}),
        ],
    );
    let result = attribute_sessions(dir.path(), burn_window(Provider::Codex), &[open_hold(ALPHA)], now());
    assert_eq!(result.sessions, [burn(ALPHA, 400, 4.0, 0.25)]);
}

#[test]
fn lookback_and_recent_activity_use_separate_clocks() {
    // why: a recent write can contain old records, and recent records alone do not make a quiet session live.
    // proves: CLAIM(session-lookback), CLAIM(transcript-activity), CLAIM(quiet-open-session)
    // catches: M-132 admit records before the 15-minute lookback.
    // catches: M-137 treat every file eligible for the 15-minute scan as active.
    // catches: M-139 require a fresh transcript even for an open hold younger than its P80.
    // reaches: when an inactive file contains an in-window record, then that session contributes nothing.
    let dir = tempfile::tempdir().unwrap();
    let now = now();
    let usage = |id, at, tokens| claude_usage(id, at, json!({"input_tokens": tokens}));
    claude_transcript(dir.path(), ALPHA, now.minus_secs(299), &[
        usage(ALPHA, now.minus_secs(901), 700),
        usage(ALPHA, now.minus_secs(900), 75),
        usage(ALPHA, now, 25),
        usage(ALPHA, now.plus_secs(1), 800),
    ]);
    claude_transcript(dir.path(), BETA, now.minus_secs(301), &[
        usage(BETA, now.minus_secs(320), 200),
    ]);

    claude_transcript(dir.path(), GAMMA, now.minus_secs(380), &[
        usage(GAMMA, now.minus_secs(380), 25),
    ]);
    // ALPHA and BETA hold open items past their P80 (UWT-10: only a held
    // session is live), so only their transcript recency decides.
    let past_p80 = |session_id| SessionHold { session_id, added_at: now.minus_secs(1000), p80_s: Some(600), ended_at: None };
    let holds = [
        past_p80(ALPHA),
        past_p80(BETA),
        SessionHold {
            session_id: GAMMA,
            added_at: now.minus_secs(475),
            p80_s: Some(600),
            ended_at: None,
        },
    ];

    let result = attribute_sessions(dir.path(), burn_window(Provider::Claude), &holds, now);
    assert_eq!(
        (result.sessions, result.background_pct_per_hour),
        (
            vec![burn(ALPHA, 400, 4.0, 0.25), burn(GAMMA, 100, 1.0, 0.0625)],
            11.0,
        ),
    );
}

#[test]
fn attribution_skips_stale_files_and_reads_only_the_tail() {
    // why: filtering records after reading stale or oversized transcripts still leaks the read budget.
    // proves: CLAIM(bounded-session-transcript-read)
    // catches: M-133 read the entire recent transcript.
    // catches: M-138 open a stale transcript before checking its mtime.
    // reaches: when one file is stale and another is large and recent, then the reader opens only the recent file and reaches its tail.
    let dir = tempfile::tempdir().unwrap();
    let now = now();
    let stale = claude_transcript(dir.path(), BETA, now.minus_secs(3600), &[
        claude_usage(BETA, now.minus_secs(25), json!({"input_tokens": 400})),
    ]);
    let recent = dir.path().join(format!("project/{ALPHA}.jsonl"));
    let mut file = File::create(&recent).unwrap();
    let earlier = claude_usage(ALPHA, now.minus_secs(19), json!({"input_tokens": 400}));
    writeln!(file, "{earlier}").unwrap();
    let filler = json!({"type": "user", "text": "x".repeat(128 * 1024)});
    for _ in 0..16 {
        writeln!(file, "{filler}").unwrap();
    }
    let tail = claude_usage(ALPHA, now.minus_secs(1), json!({"input_tokens": 50}));
    writeln!(file, "{tail}").unwrap();
    set_modified(&file, now);
    drop(file);

    let tap = ReadTap::on(dir.path());
    let result = attribute_sessions(dir.path(), burn_window(Provider::Claude), &[open_hold(ALPHA)], now);
    let recent_bytes = tap.of(&recent).bytes_read;
    assert_eq!(
        (
            result.sessions,
            tap.of(&stale).opens,
            (1..=512 * 1024 + 1).contains(&recent_bytes),
        ),
        (vec![burn(ALPHA, 200, 2.0, 0.125)], 0, true),
        "{recent_bytes} bytes read from the large transcript",
    );
}

#[test]
fn an_open_hold_past_its_p80_does_not_keep_a_quiet_session_live() {
    // why: R9 floor. A crashed or forgotten agent leaves its hold open; once
    //      the hold has reached its P80 and the transcript is quiet, the
    //      session must stop pinning the rate. A closed hold never counts.
    // proves: CLAIM(quiet-open-session)
    // catches: M-140 keep an open hold live regardless of its P80.
    // reaches: when a quiet transcript's only open hold is as old as its P80, then that session contributes nothing.
    let dir = tempfile::tempdir().unwrap();
    let now = now();
    let usage = |id, at| claude_usage(id, at, json!({"input_tokens": 25}));
    claude_transcript(dir.path(), ALPHA, now.minus_secs(380), &[usage(ALPHA, now.minus_secs(380))]);
    claude_transcript(dir.path(), BETA, now.minus_secs(380), &[usage(BETA, now.minus_secs(380))]);
    let holds = [
        SessionHold { session_id: ALPHA, added_at: now.minus_secs(600), p80_s: Some(600), ended_at: None },
        SessionHold { session_id: BETA, added_at: now.minus_secs(475), p80_s: Some(600), ended_at: Some(now.minus_secs(400)) },
    ];

    let result = attribute_sessions(dir.path(), burn_window(Provider::Claude), &holds, now);
    assert_eq!((result.sessions, result.background_pct_per_hour), (vec![], 16.0));
}

#[test]
fn a_closed_hold_ends_liveness_despite_a_recent_transcript() {
    // why: R3 floor. An agent that closed its hold has ended, so its burn must
    //      leave the live sum at the next poll, not five minutes later when
    //      its transcript goes quiet. With an open hold, R9's either-or
    //      still applies (UWT-10: without one, nothing makes a session live).
    // proves: CLAIM(closed-hold-ends-liveness), CLAIM(transcript-activity)
    // catches: M-159 let a recent transcript keep a session live after its only hold item closed.
    // catches: M-142 treat a closed hold item as open.
    // reaches: when three recently written sessions have a closed hold, an open hold within its P80, and an open hold past its P80, then only the closed one contributes nothing.
    let dir = tempfile::tempdir().unwrap();
    let now = now();
    for (id, tokens) in [(ALPHA, 50), (BETA, 100), (GAMMA, 25)] {
        claude_transcript(dir.path(), id, now.minus_secs(60), &[
            claude_usage(id, now.minus_secs(60), json!({"input_tokens": tokens})),
        ]);
    }
    let holds = [
        SessionHold { session_id: ALPHA, added_at: now.minus_secs(300), p80_s: Some(900), ended_at: Some(now.minus_secs(30)) },
        SessionHold { session_id: BETA, added_at: now.minus_secs(300), p80_s: Some(900), ended_at: None },
        SessionHold { session_id: GAMMA, added_at: now.minus_secs(700), p80_s: Some(600), ended_at: None },
    ];

    let result = attribute_sessions(dir.path(), burn_window(Provider::Claude), &holds, now);
    assert_eq!(
        (result.sessions, result.background_pct_per_hour),
        (vec![burn(BETA, 400, 4.0, 0.25), burn(GAMMA, 100, 1.0, 0.0625)], 11.0),
    );
}

#[path = "session_burn_holdouts.rs"]
mod session_burn_holdouts;

#[test]
fn a_recent_transcript_without_an_open_item_does_not_add_live_burn() {
    // why: UWT-10 puts unheld sessions in the background, even when they're still writing.
    // proves: CLAIM(holds-only-live-burn)
    // catches: M-209 allow transcript recency to make an unheld session live.
    // reaches: when two equally recent transcripts have the same burn, then the live sum includes only the open item.
    let dir = tempfile::tempdir().unwrap();
    let now = now();
    for id in [ALPHA, BETA] {
        let at = now.minus_secs(30);
        claude_transcript(dir.path(), id, at, &[claude_usage(id, at, json!({"input_tokens": 100}))]);
    }
    let holds = [SessionHold {
        session_id: ALPHA,
        added_at: now.minus_secs(100),
        p80_s: Some(900),
        ended_at: None,
    }];
    let result = attribute_sessions(dir.path(), burn_window(Provider::Claude), &holds, now);
    assert_eq!((result.sessions, result.background_pct_per_hour), (vec![burn(ALPHA, 400, 4.0, 0.25)], 12.0));
}
