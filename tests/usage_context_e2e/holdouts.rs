use super::*;

#[test]
fn concurrent_keepalive_returns_deliver_one_crossing_between_them() {
    // why: two processes finishing independent watches can both see the same crossing.
    // proves: CLAIM(context-agent-delivery)
    // catches: M-226 persist crossing state per invocation or per watch, or consume it without delivery.
    // reaches: when both keepalives finish sensing after the same threshold crossing, then one envelope carries it.
    use common::{finish_within, wait_until};
    use std::process::Stdio;

    let rig = ContextRig::claude();
    rig.hold();
    let transcript = rig.claude_path();
    rig.claude_turn(&transcript, 399_000, 3, 0, 0);
    let below = rig.tick("before-crossing", "30");

    let armed = rig.sandbox.input("armed");
    let release = rig.sandbox.input("release");
    let watches = ["crossing-a", "crossing-b"];
    for id in watches {
        let ready = rig.sandbox.input(id);
        let probe = format!(
            "if [ -f '{}' ]; then touch '{}'; while [ ! -f '{}' ]; do sleep 0.05; done; echo crossed; else echo below; fi",
            armed.display(),
            ready.display(),
            release.display()
        );
        let spec = json!({
            "id": id,
            "inputs": [{"kind": "cmd", "argv": ["sh", "-c", probe], "timeout_s": 19}],
            "interval_s": 1,
            "deadline_s": 3600,
            "fire": "change"
        });
        rig.run(&["create", &spec.to_string()]);
    }

    fs::write(&armed, "").unwrap();
    let children = watches.map(|id| {
        rig.command(&["keepalive", id, "--max-s", "30"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    });
    let both_ready = wait_until(Duration::from_secs(10), || {
        watches.iter().all(|id| rig.sandbox.input(id).is_file())
    });
    rig.claude_turn(&transcript, 401_000, 1, 0, 0);
    fs::write(&release, "").unwrap();

    let envelopes = children.map(|child| {
        let output = finish_within(child, Duration::from_secs(25));
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        stdout_json(&output)
    });
    let delivered = envelopes.iter().flat_map(thresholds).collect::<Vec<_>>();
    assert_eq!(
        (
            both_ready,
            thresholds(&below),
            &envelopes[0]["status"],
            &envelopes[1]["status"],
            delivered,
        ),
        (
            true,
            vec![],
            &json!("fired"),
            &json!("fired"),
            vec![(
                "00000000-0000-4000-8000-000000000001:notice",
                Some(401_000.0)
            )],
        ),
        "{envelopes:#?}"
    );
}

#[test]
fn t3_run_uses_its_bound_provider_thread_after_the_child_switches() {
    // why: a child can move to another provider thread while a hold still refers to a specific run.
    // proves: CLAIM(context-t3-provider-resolution)
    // catches: M-271 substitute the child thread's active binding, or provider_session_id, for the run's native reference.
    // reaches: when the run and child references point to different live rollouts, then each reads its own count.
    const RUN: &str = "run:4ed47f49-5161-4d2d-bc9e-720aefa70046";
    const THREAD: &str = "thread:delegated-task:binding-switch";
    const ACTIVE: &str = "00000000-0000-4000-8000-000000000013";
    const DECOY: &str = "00000000-0000-4000-8000-000000000014";

    let rig = ContextRig::claude();
    rig.claude_turn(&rig.claude_path(), 31_000, 2, 0, 0);
    let db = rig.t3_db();
    sqlite_fixture("t3", &db, &[RUN, THREAD, CODEX, &rig.stamp(4)]);
    let mut edit = Command::new("python3");
    edit.arg("-c")
        .arg(
            r#"
import sqlite3
import sys

path, active, decoy = sys.argv[1:]
with sqlite3.connect(path) as db:
    db.execute("UPDATE orchestration_v2_projection_provider_threads SET provider_session_id = ?", (decoy,))
    db.execute("""
        INSERT INTO orchestration_v2_projection_provider_threads
        SELECT 'provider-thread:replacement', thread_id, provider, NULL, updated_at,
               json_set(payload_json, '$.nativeThreadRef.nativeId', ?)
        FROM orchestration_v2_projection_provider_threads
    """, (active,))
    db.execute("""
        UPDATE orchestration_v2_projection_threads
        SET active_provider_thread_id = 'provider-thread:replacement'
    """)
"#,
        )
        .arg(&db)
        .args([ACTIVE, DECOY]);
    let updated = output_within(edit, Duration::from_secs(10));
    assert!(
        updated.status.success(),
        "{}",
        String::from_utf8_lossy(&updated.stderr)
    );

    for (native, tokens) in [(CODEX, 511_000), (ACTIVE, 92_000), (DECOY, 677_000)] {
        let rollout = rig.codex_path();
        let filename = rollout.file_name().unwrap().to_str().unwrap();
        append_record(
            &rollout.with_file_name(filename.replace(CODEX, native)),
            json!({
                "type": "event_msg", "timestamp": rig.stamp(1),
                "payload": {"type": "token_count", "info": {
                    "model_context_window": 625_000,
                    "last_token_usage": {"total_tokens": tokens}
                }}
            }),
        );
    }

    rig.hold();
    rig.add_run("bound-run", RUN);
    let bound = rig.usage();
    let bound_return = rig.tick("bound-return", "30");
    rig.run(&["hold", "done", "work", "bound-run"]);
    rig.add_run("active-child", THREAD);
    let active = rig.usage();
    let active_return = rig.tick("active-return", "30");

    // 80% of 625k is 500k. Only the bound 511k rollout is both held and above it.
    assert_eq!(
        (
            &reading(&bound, CODEX)["context_tokens"],
            reading(&bound, ACTIVE),
            reading(&bound, DECOY),
            thresholds(&bound_return),
            &reading(&active, ACTIVE)["context_tokens"],
            reading(&active, CODEX),
            reading(&active, DECOY),
            thresholds(&active_return),
        ),
        (
            &json!(511_000),
            &Value::Null,
            &Value::Null,
            vec![(
                "00000000-0000-4000-8000-000000000002:advise",
                Some(511_000.0)
            )],
            &json!(92_000),
            &Value::Null,
            &Value::Null,
            vec![],
        ),
        "run={bound} / {bound_return}; child={active} / {active_return}"
    );
}

#[test]
fn unreadable_context_reports_the_io_error_on_both_agent_surfaces() {
    // why: a valid but inaccessible transcript must be distinguishable from zero context and an unknown format.
    // proves: CLAIM(context-unknown-diagnostic)
    // catches: M-272 swallow the open error or report it as zero or as an unrecognised format.
    // reaches: when the same transcript goes from readable to permission denied, then the row retains its identity and reports the reason.
    use std::io::ErrorKind;
    use std::os::unix::fs::PermissionsExt;

    let rig = ContextRig::claude();
    rig.hold();
    let transcript = rig.claude_path();
    rig.claude_turn(&transcript, 72_000, 1, 0, 2000);
    let readable = rig.usage();
    fs::set_permissions(&transcript, fs::Permissions::from_mode(0o000)).unwrap();
    let open_error = fs::File::open(&transcript).unwrap_err();
    assert_eq!(open_error.kind(), ErrorKind::PermissionDenied);
    let inaccessible = rig.usage();
    let envelope = rig.tick("inaccessible", "30");
    let row = reading(&inaccessible, CLAUDE);
    let id = format!("{CLAUDE}:unknown");

    let reports_error = |report: &Value| {
        let rows = context_advice(report);
        rows.len() == 1
            && rows[0].0 == id
            && rows[0].1.is_none()
            && rows[0].2.as_str().is_some_and(|message| {
                message.starts_with("context unknown (") && message.contains(&open_error.to_string())
            })
    };
    assert_eq!(
        (
            &reading(&readable, CLAUDE)["context_tokens"],
            &row["session_id"],
            &row["context_tokens"],
            &row["cache_ttl_s"],
            &row["cache_expires_in_s"],
            &row["error"],
            reports_error(&inaccessible),
            reports_error(&envelope),
        ),
        (
            &json!(72_000),
            &json!(CLAUDE),
            &Value::Null,
            &Value::Null,
            &Value::Null,
            &json!(format!("context unknown ({open_error})")),
            true,
            true,
        ),
        "{inaccessible} / {envelope}"
    );
}

#[test]
fn antigravity_claude_uses_its_harness_config_and_default() {
    // why: Claude Code and Antigravity can use the same model but apply different limits and cache clocks.
    // proves: CLAIM(context-antigravity-harness)
    // catches: M-233 key defaults or overrides on the model prefix instead of the harness.
    // reaches: when Opus crosses 100k, then it gets the fresh-agent action and a 240 s TTL, even with Claude Code configured differently.
    let rig = ContextRig::new(("ANTIGRAVITY_CONVERSATION_ID", NEON));
    let config = rig.sandbox.dir.path().join("config/vigil/context.toml");
    fs::create_dir_all(config.parent().unwrap()).unwrap();
    let claude_config = "[claude.\"claude-opus-5-5\"]\nnotice_tokens = 80000\nadvise_tokens = 90000\n";
    fs::write(&config, claude_config).unwrap();
    rig.hold();

    let threshold = |index, tokens, limit, crosses| {
        sqlite_fixture(
            "neon",
            &rig.neon_db(),
            &[index, tokens, "claude-opus-5-5"],
        );
        let result = rig.tick(&format!("agy-{index}"), "30");
        let snapshot = rig.usage();
        let advice = context_advice(&result);
        let tokens: u64 = tokens.parse().unwrap();
        let id = format!("{NEON}:advise");
        let delivered = advice
            .iter()
            .map(|(event, count, message)| {
                let names_rule = message.as_str().is_some_and(|text| {
                    text.to_ascii_lowercase().contains("start a fresh agent") && text.contains(limit)
                });
                (*event, *count, names_rule)
            })
            .collect::<Vec<_>>();
        let row = reading(&snapshot, NEON);
        assert_eq!(
            (&row["context_tokens"], &row["cache_ttl_s"], delivered),
            (
                &json!(tokens),
                &json!(240),
                if crosses {
                    vec![(id.as_str(), Some(tokens as f64), true)]
                } else {
                    vec![]
                }
            ),
            "{tokens}: {snapshot} / {result}"
        );
    };

    threshold("1", "99000", "100k", false);
    threshold("2", "101000", "100k", true);
    fs::write(
        &config,
        format!("{claude_config}\n[antigravity.\"claude-opus-5-5\"]\nadvise_tokens = 115000\n"),
    )
    .unwrap();
    threshold("3", "114000", "115k", false);
    threshold("4", "116000", "115k", true);
}
