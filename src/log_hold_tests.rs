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
    // why: history is excluded even before the first tick, and a line appended between admission and
    //      the first tick is news. The event carries the full line.
    // catches: reading from zero at admission, baselining on the first tick (the line appended before
    //      tick 1 would be swallowed), or truncating the event line.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    append(&path, &format!("{EVENT}\n"));
    hold(&vigil, MATCHER, "green").await;

    let line = format!(
        r#"{{"event":"green-done","slice":3,"detail":"{}"}}"#,
        "x".repeat(240)
    );
    append(&path, &format!("{line}\n"));
    let released = call(&vigil, "h", Some(30)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["green", line])]);
    let status = vigil.status(&WatchId::parse("h").unwrap()).await.unwrap();
    assert_eq!(
        status.envelope.brief().lines().next().unwrap(),
        format!(
            "act: h: item ended: green: {line}; h: hold released: 1 item ended (green) \u{b7} notes: none \u{b7} status: Fired \u{b7} waited: 0s \u{b7} next: act on events"
        )
    );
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

fn history() -> String {
    format!("{EVENT}\n{}", "[]\n".repeat(5))
}

const OTHER: &str = "{\"event\":\"other\"}\n";

#[tokio::test(start_paused = true)]
async fn log_hold_fires_when_a_deleted_log_is_recreated_with_the_same_line() {
    // why: a fresh run deletes the log and writes the same minimal line. The admission baseline belonged
    //      to the deleted file, so it must not swallow the new file's line.
    // catches: keeping the baseline after NotFound (the recreated first line is skipped as history).
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    append(&path, &format!("{EVENT}\n"));
    hold(&vigil, MATCHER, "green").await;
    std::fs::remove_file(&path).unwrap();
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    append(&path, &format!("{EVENT}\n"));
    let released = call(&vigil, "h", Some(60)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["green", EVENT])]);
}

#[tokio::test(start_paused = true)]
async fn log_hold_fires_when_a_truncated_log_is_rewritten_with_the_same_line_inside_one_tick() {
    // why: a fresh run truncates the same inode and writes the same line before any tick sees the
    //      empty file. The file is shorter than the baseline prefix, so the baseline does not apply.
    // catches: replaying a shorter file against the old baseline (the same line is skipped as history).
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    std::fs::write(&path, format!("{EVENT}\n{OTHER}")).unwrap();
    hold(&vigil, MATCHER, "green").await;
    std::fs::write(&path, format!("{EVENT}\n")).unwrap();
    let released = call(&vigil, "h", Some(60)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["green", EVENT])]);
}

#[tokio::test(start_paused = true)]
async fn log_hold_fires_when_a_log_is_atomically_replaced_with_the_same_line() {
    // why: a writer swaps in a new file through rename. A new inode is a new file even when its bytes copy
    //      the old history, so the baseline is dropped.
    // catches: applying the admission baseline to a different inode (the byte-identical copy is skipped).
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    std::fs::write(&path, format!("{EVENT}\n{OTHER}")).unwrap();
    hold(&vigil, MATCHER, "green").await;
    let replacement = dir.path().join("replacement");
    std::fs::write(&replacement, format!("{EVENT}\n{OTHER}")).unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    let released = call(&vigil, "h", Some(60)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["green", EVENT])]);
}

#[tokio::test(start_paused = true)]
async fn log_hold_keeps_the_baseline_while_the_admission_prefix_is_intact() {
    // why: the cursor moved past the baseline, then the file was rewritten in place with the same history.
    //      The history line is not news. Positive control for the next test.
    // catches: dropping the baseline whenever the cursor's prefix hash mismatches (the history line fires).
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    std::fs::write(&path, history()).unwrap();
    hold(&vigil, MATCHER, "green").await;
    append(&path, &"[]\n".repeat(3));
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    std::fs::write(&path, format!("{}{}", history(), OTHER.repeat(3))).unwrap();
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    append(&path, &format!("{EVENT}\n"));
    assert_eq!(
        ended_lines(&call(&vigil, "h", Some(60)).await),
        [json!(["green", EVENT])]
    );
}

#[tokio::test(start_paused = true)]
async fn log_hold_counts_identical_lines_so_a_second_copy_after_the_baseline_copy_fires() {
    // why: the baseline holds one copy of the line. A second byte-identical copy written after the intact
    //      admission prefix is news, even when it arrives in the same rescan as the history.
    // catches: storing baseline matches as a set (both copies are skipped and the hold never ends).
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    std::fs::write(&path, history()).unwrap();
    hold(&vigil, MATCHER, "green").await;
    append(&path, &"[]\n".repeat(3));
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    std::fs::write(
        &path,
        format!("{}{}{EVENT}\n", history(), OTHER.repeat(3)),
    )
    .unwrap();
    let released = call(&vigil, "h", Some(60)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["green", EVENT])]);
}

#[tokio::test(start_paused = true)]
async fn log_hold_rescans_a_replaced_log_and_preserves_the_end_across_rotation() {
    // why: a new inode can be bigger than its predecessor and is read from its start. Once matched, the item
    //      stays ended while other work runs.
    // catches: using size alone for rotation (the fresh first line is missed), or reviving a matched item
    //      after deletion.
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
    std::fs::write(&replacement, format!("{fresh}\n{}", "[]\n".repeat(201))).unwrap();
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
    // why: each item ignores complete lines present at its own admission time, and takes a line
    //      appended after its admission even before any tick.
    // catches: sharing a file cursor between items, or starting hold_add's cursor at the first tick (the
    //      line appended between hold_add and tick 1 would be swallowed).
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
    let later = r#"{"slice":3,"event":"green-done","after":"second admission"}"#;
    append(&path, &format!("{later}\n"));
    let restarted = env.another_process_in(dir.path());
    let first = call(&restarted, "h", Some(30)).await;
    assert_eq!(first["status"], "fired");
    assert_eq!(
        ended_lines(&first),
        [json!(["first", EVENT]), json!(["second", later])]
    );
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
    std::fs::write(&path, format!("{fresh}\n{}", "[]\n".repeat(201))).unwrap();
    let released = call(&vigil, "h", Some(30)).await;
    assert_eq!(released["status"], "fired");
    assert_eq!(ended_lines(&released), [json!(["green", fresh])]);
}

#[tokio::test(start_paused = true)]
async fn log_hold_delivers_a_crlf_line_without_its_carriage_return() {
    // why: a Windows-style writer ends lines with CRLF. The event carries the JSON line only.
    // catches: leaving the trailing \r in log_line (brief() would then print a literal \r).
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    hold(&vigil, MATCHER, "green").await;
    append(&log_path(dir.path()), &format!("{EVENT}\r\n"));
    let released = call(&vigil, "h", Some(60)).await;
    assert_eq!(ended_lines(&released), [json!(["green", EVENT])]);
}

#[tokio::test(start_paused = true)]
async fn log_hold_matches_only_strict_decimal_text() {
    // why: a numeric string matches only when it is a decimal number (digits, optional fraction, optional
    //      exponent). "3.", "+3" and ".5" are not numbers; "03" and "5e-1" are.
    // catches: accepting a trailing dot, a leading plus or a missing integer part as a number.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    hold(&vigil, "log:slice.jsonl?step=3&half=0.5", "green").await;
    append(
        &path,
        concat!(
            "{\"step\":\"3.\",\"half\":\"0.5\"}\n",
            "{\"step\":\"+3\",\"half\":\"0.5\"}\n",
            "{\"step\":\"3\",\"half\":\".5\"}\n",
            "{\"step\":\"3\",\"half\":\"0.\"}\n",
        ),
    );
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    let line = r#"{"step":"03","half":"5e-1"}"#;
    append(&path, &format!("{line}\n"));
    assert_eq!(
        ended_lines(&call(&vigil, "h", Some(60)).await),
        [json!(["green", line])]
    );
}

#[tokio::test(start_paused = true)]
async fn log_hold_expected_value_that_is_not_a_number_matches_only_the_same_string() {
    // why: the expected side follows the same grammar. "3." is not the number 3, so only the string "3." matches.
    // catches: parsing the expected "3." as 3 (the number 3 would end the hold).
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    hold(&vigil, "log:slice.jsonl?step=3.", "green").await;
    append(&path, "{\"step\":3}\n");
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    let line = r#"{"step":"3."}"#;
    append(&path, &format!("{line}\n"));
    assert_eq!(
        ended_lines(&call(&vigil, "h", Some(60)).await),
        [json!(["green", line])]
    );
}

#[tokio::test(start_paused = true)]
async fn log_hold_does_not_count_malformed_lines_present_at_admission() {
    // why: history is not news, so its malformed lines are not counted. Lines after admission are.
    // catches: counting malformed lines during the admission scan.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let id = WatchId::parse("h").unwrap();
    let path = log_path(dir.path());
    append(&path, "broken\n");
    hold(&vigil, MATCHER, "green").await;
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    let status = serde_json::to_value(vigil.status(&id).await.unwrap()).unwrap();
    assert_eq!(status["items"][0]["log_malformed_lines"], 0);
    append(&path, "oops\n");
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    let status = serde_json::to_value(vigil.status(&id).await.unwrap()).unwrap();
    assert_eq!(status["items"][0]["log_malformed_lines"], 1);
}

#[tokio::test(start_paused = true)]
async fn log_hold_status_keeps_the_malformed_count_after_the_ended_item_is_retired() {
    // why: admitting another item retires the ended item's input; status must still report its count.
    // catches: dropping log_malformed_lines when compact_history retires the input.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let id = WatchId::parse("h").unwrap();
    let path = log_path(dir.path());
    vigil
        .hold(crate::hold::HoldRequest {
            orchestrator: Some(false),
            ..request_for(&[MATCHER, "file:never"])
        })
        .await
        .unwrap();
    append(&path, "broken\n");
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    append(&path, &format!("{EVENT}\n"));
    let first = call(&vigil, "h", Some(60)).await;
    assert_eq!(ended_lines(&first), [json!([MATCHER, EVENT])]);
    let added = vigil
        .hold_add(
            &id,
            HoldItemRequest {
                work: format!("file:{}", dir.path().join("later").display()),
                label: Some("later".into()),
                ..HoldItemRequest::default()
            },
        )
        .await;
    assert!(added.is_ok(), "{added:?}");
    let status = serde_json::to_value(vigil.status(&id).await.unwrap()).unwrap();
    assert_eq!(status["items"][0]["state"], "ended");
    assert_eq!(status["items"][0]["log_malformed_lines"], 1);
}

#[tokio::test(start_paused = true)]
async fn log_hold_takes_a_line_that_was_incomplete_at_admission_once_its_newline_arrives() {
    // why: only complete lines are history; the unfinished tail belongs to the writer's next event.
    // catches: placing the admission cursor at EOF (the completed tail is skipped) or firing on the unfinished tail.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let vigil = env.another_process_in(dir.path());
    let path = log_path(dir.path());
    append(&path, &format!("{EVENT}\n{EVENT}"));
    hold(&vigil, MATCHER, "green").await;
    assert_eq!(call(&vigil, "h", Some(60)).await["status"], "pending");
    append(&path, "\n");
    assert_eq!(
        ended_lines(&call(&vigil, "h", Some(60)).await),
        [json!(["green", EVENT])]
    );
}

#[tokio::test(start_paused = true)]
async fn log_specs_that_cannot_be_watched_are_refused_and_leave_no_hold_behind() {
    // why: a bad spec or an unreadable path must fail at admission, on hold and on hold_add, and write nothing.
    // catches: admitting a log item without a usable query, or creating the hold before the baseline read fails.
    let env = rig();
    let dir = tempfile::tempdir().unwrap();
    let id = WatchId::parse("h").unwrap();
    let vigil = env.another_process_in(dir.path());
    let directory = format!("log:{}?event=done", dir.path().display());
    for spec in [
        "log:slice.jsonl",
        "log:slice.jsonl?",
        "log:slice.jsonl?event",
        "log:slice.jsonl?=done",
        "log:?event=done",
        directory.as_str(),
    ] {
        let created = vigil
            .hold(crate::hold::HoldRequest {
                orchestrator: Some(false),
                ..request_for(&[spec])
            })
            .await;
        assert!(created.is_err(), "{spec} was admitted");
        assert!(vigil.status(&id).await.is_err(), "{spec} left a hold behind");
    }
    hold(&vigil, MATCHER, "green").await;
    for spec in ["log:slice.jsonl", directory.as_str()] {
        let added = vigil
            .hold_add(
                &id,
                HoldItemRequest {
                    work: spec.into(),
                    label: Some("bad".into()),
                    ..HoldItemRequest::default()
                },
            )
            .await;
        assert!(added.is_err(), "hold_add admitted {spec}");
        let status = serde_json::to_value(vigil.status(&id).await.unwrap()).unwrap();
        assert_eq!(status["items"].as_array().unwrap().len(), 1, "{spec}");
    }
}
