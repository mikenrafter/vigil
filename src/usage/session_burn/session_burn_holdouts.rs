use super::*;

#[test]
fn ended_hold_cannot_extend_quiet_session_liveness() {
    // why: R9's P80 grace protects active work, while an ended item stops representing live work.
    // proves: CLAIM(quiet-open-session)
    // catches: M-142 apply P80 grace to ended holds as well as open holds.
    // reaches: when an otherwise quiet session's hold has ended, then its in-window tokens cease to be attributed.
    let dir = tempfile::tempdir().unwrap();
    let now = now();
    for (id, tokens) in [(ALPHA, 50), (BETA, 100)] {
        claude_transcript(dir.path(), id, now.minus_secs(420), &[
            claude_usage(id, now.minus_secs(421), json!({"input_tokens": tokens})),
        ]);
    }
    let holds = [
        SessionHold { session_id: ALPHA, added_at: now.minus_secs(500), p80_s: Some(900), ended_at: None },
        SessionHold { session_id: BETA, added_at: now.minus_secs(500), p80_s: Some(900), ended_at: Some(now.minus_secs(310)) },
    ];

    let result = attribute_sessions(dir.path(), burn_window(Provider::Claude), &holds, now);
    assert_eq!(
        (result.sessions, result.background_pct_per_hour),
        (vec![burn(ALPHA, 200, 2.0, 0.125)], 14.0),
    );
}

#[test]
fn appended_codex_record_counts_once_after_completion() {
    // why: JSONL is read while sessions are writing; a torn record must leave earlier usage intact.
    // proves: CLAIM(transcript-append-boundary)
    // catches: M-141 discard a rollout because the final uncompleted JSON record fails to parse.
    // reaches: when a rollout write stops midway through JSON, then earlier usage stays visible and the new record counts only after completion.
    let dir = tempfile::tempdir().unwrap();
    let now = now();
    let at = now.minus_secs(20);
    let path = transcript(dir.path(),
        &format!("2026/10/31/rollout-2026-10-31T11-58-00-{ALPHA}.jsonl"),
        at,
        &[
            json!({"type": "session_meta", "timestamp": at.minus_secs(60), "payload": {"session_id": ALPHA}}),
            codex_usage(at, 75, 10_075),
        ],
    );
    let second = codex_usage(at.plus_secs(1), 125, 10_200).to_string();
    let (prefix, suffix) = second.split_at(second.len() / 2);
    let mut writer = fs::OpenOptions::new().append(true).open(path).unwrap();
    writer.write_all(prefix.as_bytes()).unwrap();
    set_modified(&writer, now);

    let holds = [open_hold(ALPHA)];
    let read = || attribute_sessions(dir.path(), burn_window(Provider::Codex), &holds, now).sessions;
    let before = read();
    writeln!(writer, "{suffix}").unwrap();
    set_modified(&writer, now.plus_secs(1));
    let updated = attribute_sessions(dir.path(), burn_window(Provider::Codex), &holds, now.plus_secs(1)).sessions;
    let repeated = attribute_sessions(dir.path(), burn_window(Provider::Codex), &holds, now.plus_secs(1)).sessions;
    assert_eq!(
        (before, updated, repeated),
        (
            vec![burn(ALPHA, 300, 3.0, 0.1875)],
            vec![burn(ALPHA, 800, 8.0, 0.5)],
            vec![burn(ALPHA, 800, 8.0, 0.5)],
        ),
    );
}
