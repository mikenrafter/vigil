use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::Vigil;
use crate::hold::HoldItemRequest;
use crate::hold_tests::{call, request_for, rig};
use crate::watch::WatchId;

const MATCHER: &str = "log:slice.jsonl?event=green-done&slice=3";
const EVENT: &str = r#"{"slice":3,"event":"green-done"}"#;

fn append(path: &Path, bytes: &str) {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap()
        .write_all(bytes.as_bytes())
        .unwrap();
}

async fn hold(vigil: &Vigil, spec: &str, label: &str) {
    let request = crate::hold::HoldRequest {
        label: Some(label.into()),
        orchestrator: Some(false),
        ..request_for(&[spec])
    };
    let created = vigil.hold(request).await;
    assert!(created.is_ok(), "admit {spec}: {created:?}");
}

fn log_path(root: &Path) -> PathBuf {
    root.join("slice.jsonl")
}

fn ended_lines(envelope: &Value) -> Vec<Value> {
    envelope["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["reason"] == "ended")
        .map(|event| json!([event["input"], event["log_line"]]))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn log_hold_starts_at_admission_and_delivers_the_full_appended_line() {
    // why: history is excluded even before the first tick. The event carries the full line.
    // catches: reading from zero at admission, baselining on the first tick, or truncating the event line.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    append(&path, &format!("{EVENT}\n"));
    hold(&vigil, MATCHER, "green").await;
    assert_eq!(call(&vigil, "h", Some(30)).await["status"], "pending");

    let line = format!(
        r#"{{"event":"green-done","slice":3,"detail":"{}"}}"#,
        "x".repeat(240)
    );
    append(&path, &format!("{line}\n"));
    let released = call(&vigil, "h", Some(30)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["green", line])]);
    let status = vigil.status(&WatchId::parse("h").unwrap()).await.unwrap();
    assert!(status.envelope.brief().contains(&line));
}

#[tokio::test(start_paused = true)]
async fn log_hold_waits_for_a_partial_line_to_end_in_a_newline() {
    // why: valid JSON alone is insufficient. The writer must finish the line.
    // catches: accepting JSON at EOF or advancing the cursor past an incomplete line.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    std::fs::write(&path, "").unwrap();
    hold(&vigil, MATCHER, "green").await;
    append(&path, EVENT);
    assert_eq!(call(&vigil, "h", Some(30)).await["status"], "pending");
    append(&path, "\n");
    assert_eq!(
        ended_lines(&call(&vigil, "h", Some(30)).await),
        [json!(["green", EVENT])]
    );
}

#[tokio::test(start_paused = true)]
async fn log_hold_skips_and_counts_malformed_lines() {
    // why: valid events can follow arbitrary text, and status reports the count before and after matching.
    // catches: stopping at invalid JSON, treating valid non-objects as invalid JSON, or recounting on idle polls.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let id = WatchId::parse("h").unwrap();
    let path = log_path(dir.path());
    hold(&vigil, MATCHER, "green").await;
    append(&path, "broken\n[]\n{\n");
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    let status = serde_json::to_value(vigil.status(&id).await.unwrap()).unwrap();
    assert_eq!(status["items"][0]["log_malformed_lines"], 2);
    append(&path, &format!("{EVENT}\n"));
    assert_eq!(
        ended_lines(&call(&vigil, "h", Some(30)).await),
        [json!(["green", EVENT])]
    );
    let status = serde_json::to_value(vigil.status(&id).await.unwrap()).unwrap();
    assert_eq!(status["items"][0]["log_malformed_lines"], 2);
}

#[tokio::test(start_paused = true)]
async fn log_hold_matches_all_fields_and_accepts_numeric_strings() {
    // why: the right event on the wrong slice and the wrong event on the right slice both leave the hold open.
    // catches: OR-ing predicates, rounding large integers into equality, or comparing only JSON numeric types.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    hold(
        &vigil,
        "log:slice.jsonl?event=green-done&slice=9007199254740993",
        "green",
    )
    .await;
    append(
        &path,
        concat!(
            "{\"event\":\"green-done\",\"slice\":9007199254740992}\n",
            "{\"event\":\"gate-ok\",\"slice\":9007199254740993}\n"
        ),
    );
    assert_eq!(call(&vigil, "h", Some(30)).await["status"], "pending");
    let line = r#"{"event":"green-done","slice":"9007199254740993"}"#;
    append(&path, &format!("{line}\n"));
    assert_eq!(
        ended_lines(&call(&vigil, "h", Some(30)).await),
        [json!(["green", line])]
    );
}

#[tokio::test(start_paused = true)]
async fn log_hold_rescans_a_shortened_log_without_firing_on_history() {
    // why: a same-inode truncation must skip a copied pre-admission match and still find a fresh event.
    // catches: resetting the cursor without remembering history or always seeking to the previous offset.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    std::fs::write(&path, format!("{EVENT}\n{}", "[]\n".repeat(200))).unwrap();
    hold(&vigil, MATCHER, "green").await;
    std::fs::write(&path, format!("{EVENT}\n")).unwrap();
    assert_eq!(call(&vigil, "h", Some(30)).await["status"], "pending");
    let line = r#"{"event":"green-done","slice":3,"fresh":true}"#;
    append(&path, &format!("{line}\n"));
    assert_eq!(
        ended_lines(&call(&vigil, "h", Some(30)).await),
        [json!(["green", line])]
    );
}

#[tokio::test(start_paused = true)]
async fn log_hold_rescans_a_replaced_log_and_preserves_the_end_across_rotation() {
    // why: a new inode can be bigger than its predecessor. Once matched, the item stays ended while other work runs.
    // catches: using size alone for rotation, firing on copied history, or reviving a matched item after deletion.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    std::fs::write(&path, format!("{EVENT}\n{}", "[]\n".repeat(200))).unwrap();
    vigil
        .hold(crate::hold::HoldRequest {
            orchestrator: Some(false),
            ..request_for(&[MATCHER, "file:done"])
        })
        .await
        .unwrap();
    let replacement = dir.path().join("replacement");
    let fresh = r#"{"event":"green-done","slice":3,"fresh":true}"#;
    std::fs::write(
        &replacement,
        format!("{EVENT}\n{fresh}\n{}", "[]\n".repeat(201)),
    )
    .unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    let first = call(&vigil, "h", Some(30)).await;
    assert_eq!(first["status"], "pending");
    assert_eq!(ended_lines(&first), [json!([MATCHER, fresh])]);

    std::fs::remove_file(path).unwrap();
    std::fs::write(dir.path().join("done"), "").unwrap();
    let released = call(&vigil, "h", Some(60)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["file:done", null])]);
}

#[tokio::test(start_paused = true)]
async fn log_hold_add_gives_each_item_its_own_cursor_on_the_same_file() {
    // why: each item ignores complete lines present at its own admission time, even before any tick.
    // catches: sharing a file cursor between items or starting hold_add at the first tick.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    hold(&vigil, MATCHER, "first").await;
    append(&path, &format!("{EVENT}\n"));
    let added = vigil
        .hold_add(
            &WatchId::parse("h").unwrap(),
            HoldItemRequest {
                work: MATCHER.into(),
                label: Some("second".into()),
                ..HoldItemRequest::default()
            },
        )
        .await;
    assert!(added.is_ok(), "{added:?}");
    let first = call(&vigil, "h", Some(30)).await;
    assert_eq!(first["status"], "pending");
    assert_eq!(ended_lines(&first), [json!(["first", EVENT])]);

    append(&path, &format!("{EVENT}\n"));
    let restarted = env.another_process_in(dir.path());
    let released = call(&restarted, "h", Some(60)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["second", EVENT])]);
}

#[tokio::test(start_paused = true)]
async fn log_hold_reads_the_first_line_when_a_missing_file_appears() {
    // why: a missing log starts empty, so a matching first line is a new event.
    // catches: treating absence as a create failure or using the first existing file as a late baseline.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    hold(&vigil, MATCHER, "green").await;
    append(&log_path(dir.path()), &format!("{EVENT}\n"));
    let released = call(&vigil, "h", Some(30)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["green", EVENT])]);
}

#[tokio::test(start_paused = true)]
async fn log_hold_detects_a_rewrite_that_regrows_past_its_cursor() {
    // why: a writer can truncate and regrow a file between ticks without changing its inode.
    // catches: detecting rewrites only by inode or a reduction in the last observed size.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    std::fs::write(&path, format!("{EVENT}\n{}", "[]\n".repeat(200))).unwrap();
    hold(&vigil, MATCHER, "green").await;
    let fresh = r#"{"event":"green-done","slice":3,"rewritten":true}"#;
    std::fs::write(&path, format!("{EVENT}\n{fresh}\n{}", "[]\n".repeat(201))).unwrap();
    let released = call(&vigil, "h", Some(30)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["green", fresh])]);
}
