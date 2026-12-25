//! End-to-end suite for `vigil board` through the real binary: the text, JSON
//! and HTML forms, the read-only guarantee against the whole sandbox (including
//! the prune every other command runs), and the page's escaping. Real
//! processes and real time (one item uses `--expect-s 1` and waits 2 s), so
//! only inequalities are asserted on times.

mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use common::*;
use serde_json::Value;

fn ok(sandbox: &Sandbox, args: &[&str]) -> std::process::Output {
    let output = sandbox.run(args);
    assert!(output.status.success(), "vigil {args:?} failed: {}", String::from_utf8_lossy(&output.stderr));
    output
}

/// h1: `a` (file input never present, expect 1 s, work) and a `none` item
/// `delegate`; waits until `a` is overdue.
fn two_item_hold(sandbox: &Sandbox, id: &str) {
    let marker = sandbox.input("never-present.marker");
    ok(sandbox, &["hold", "--id", id, "--for", &format!("file:{}", marker.display()), "--label", "a", "--expect-s", "1", "--cap", "work"]);
    ok(sandbox, &["hold", "add", "--no-estimate", "fixture: estimate outside this test", id, "--for", "none", "--label", "delegate", "--expect-s", "3600"]);
    std::thread::sleep(Duration::from_millis(2200));
}

fn everything(sandbox: &Sandbox) -> BTreeMap<PathBuf, Vec<u8>> {
    list_files(sandbox.dir.path()).into_iter().collect()
}

fn embedded(page: &str) -> Value {
    let open = "<script id=\"vigil-board\" type=\"application/json\">";
    let start = page.find(open).expect("data block") + open.len();
    let end = page[start..].find("</script>").unwrap() + start;
    serde_json::from_str(&page[start..end]).expect("the block is JSON")
}

#[test]
fn the_json_form_lists_holds_items_and_the_overdue_one() {
    // why: the agent-facing contract through the binary: `board --json` is one
    //      JSON object with the hold, its two items, the work cap counted (1 of
    //      the default 1) and `a` overdue by at least 1 s (expect 1 s, 2.2 s waited).
    // proves: CLAIM(board-snapshot)
    // catches: a board that is not wired to the CLI, items missing, overdue not computed.
    let sandbox = Sandbox::new();
    two_item_hold(&sandbox, "h1");
    let board = stdout_json(&ok(&sandbox, &["board", "--json"]));
    let hold = &board["holds"][0];
    assert_eq!((hold["id"].as_str(), hold["kind"].as_str(), hold["owner"].as_str()), (Some("h1"), Some("hold"), Some("orchestrator")));
    let labels: Vec<&str> = hold["items"].as_array().unwrap().iter().map(|item| item["label"].as_str().unwrap()).collect();
    assert_eq!(labels, ["a", "delegate"]);
    assert_eq!(hold["items"][0]["for_kind"], "file");
    assert_eq!(hold["items"][1]["for_kind"], "none");
    assert!(hold["items"][0]["overdue_by_s"].as_u64().unwrap() >= 1, "{board}");
    assert!(hold["items"][1].get("overdue_by_s").is_none());
    assert_eq!((board["caps"]["work"].clone(), board["caps"]["work_limit"].clone()), (1.into(), 1.into()));
}

#[test]
fn the_html_embeds_exactly_what_json_prints_in_the_same_run() {
    // why: the owner's rule, through the binary: one run with `--json --html PATH`
    //      prints the snapshot and writes the page from that same snapshot; the
    //      block parses to the printed value. The page is the only file written.
    // proves: CLAIM(board-json-parity)
    // catches: the page reading the state a second time (a different generated_at),
    //          extra files next to the page.
    let sandbox = Sandbox::new();
    two_item_hold(&sandbox, "h1");
    let before = everything(&sandbox);
    let target = sandbox.dir.path().join("out/board.html");
    let output = ok(&sandbox, &["board", "--json", "--html", target.to_str().unwrap()]);
    let printed = stdout_json(&output);
    let page = std::fs::read_to_string(&target).unwrap();
    assert_eq!(embedded(&page), printed);
    let expected = BTreeMap::from([(target.clone(), page.clone().into_bytes())]);
    assert_eq!(snapshot_diff(&before, &everything(&sandbox), &expected), Vec::<String>::new(), "only the page was written");
    assert!(page.starts_with("<!doctype html>") && page.contains("<h1>vigil · "), "{}", &page[..80.min(page.len())]);
}

#[test]
fn a_board_changes_nothing_and_does_not_prune() {
    // why: CLAIM(board-readonly): every other command first prunes watches finished
    //      over 7 days ago; the board must not. A cancelled hold aged to 2020 is the
    //      probe: three board runs (text, JSON, HTML) leave every byte of the sandbox
    //      as it was (HTML aside); the control, `vigil list`, deletes the old watch.
    // proves: CLAIM(board-readonly)
    // catches: the shared prune-on-every-run reaching `board`; a tick or a save.
    let sandbox = Sandbox::new();
    two_item_hold(&sandbox, "h1");
    ok(&sandbox, &["hold", "--id", "old", "--for", "none", "--label", "x"]);
    ok(&sandbox, &["cancel", "old"]);
    let old_file = sandbox.state_root().join("watches/old.json");
    let text = std::fs::read_to_string(&old_file).unwrap();
    let mut watch: Value = serde_json::from_str(&text).unwrap();
    watch["finished_at"] = "2020-01-01T00:00:00Z".into();
    std::fs::write(&old_file, serde_json::to_vec_pretty(&watch).unwrap()).unwrap();
    let before = everything(&sandbox);
    ok(&sandbox, &["board"]);
    ok(&sandbox, &["board", "--json"]);
    let target = sandbox.dir.path().join("board.html");
    ok(&sandbox, &["board", "--html", target.to_str().unwrap()]);
    let page = std::fs::read(&target).unwrap();
    assert_eq!(snapshot_diff(&before, &everything(&sandbox), &BTreeMap::from([(target, page)])), Vec::<String>::new());
    assert!(old_file.exists(), "the old finished watch is still there");
    ok(&sandbox, &["list"]);
    assert!(!old_file.exists(), "control: another command prunes it, so the probe can see a prune");
}

#[test]
fn the_text_form_is_short_and_names_the_overdue_item() {
    // why: plain text is the default: headline, counts, caps, the hold and its items.
    // proves: CLAIM(board-text)
    // catches: a dump of JSON as the default; overdue missing from the counts line.
    let sandbox = Sandbox::new();
    two_item_hold(&sandbox, "h1");
    let output = ok(&sandbox, &["board"]);
    let text = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines[0].starts_with("vigil · ") && lines[0].contains(" UTC)"), "{}", lines[0]);
    assert_eq!(lines[1], "holds: 1 live, 2 items running, 1 overdue");
    assert_eq!(lines[2], "caps: work 1/1, review 0/1");
    assert!(lines[3].starts_with("h1  orchestrator  "), "{}", lines[3]);
    assert!(lines[4].starts_with("  a  live  ") && lines[4].contains("over by"), "{}", lines[4]);
    assert!(lines[5].starts_with("  delegate  live  "), "{}", lines[5]);
    assert!(lines.len() <= 8, "short: {text}");
}

#[test]
fn a_hostile_label_stays_inert_in_the_page_and_round_trips() {
    // why: CLAIM(board-escape), CLAIM(board-json-escape) through the binary: a label
    //      of `</script><!--<script>` must not end the data block or open a script.
    // proves: CLAIM(board-escape), CLAIM(board-json-escape)
    // catches: markup built by concatenation without the escape.
    let sandbox = Sandbox::new();
    let hostile = "</script><!--<script>";
    ok(&sandbox, &["hold", "--id", "h", "--for", "none", "--label", hostile]);
    let target = sandbox.dir.path().join("board.html");
    let printed = stdout_json(&ok(&sandbox, &["board", "--json", "--html", target.to_str().unwrap()]));
    let page = std::fs::read_to_string(&target).unwrap();
    assert_eq!(printed["holds"][0]["items"][0]["label"], hostile);
    assert_eq!(embedded(&page), printed);
    assert_eq!((page.matches("<script").count(), page.matches("</script>").count(), page.matches("<!--").count()), (1, 1, 0));
}

#[test]
fn an_unwritable_html_path_is_a_usage_error_and_changes_nothing() {
    // why: `--html` writes only its path; when that cannot be written the command
    //      says so and fails, and the state is untouched.
    // proves: CLAIM(board-readonly)
    // catches: a swallowed write error, a fallback location.
    let sandbox = Sandbox::new();
    two_item_hold(&sandbox, "h1");
    let before = everything(&sandbox);
    let output = sandbox.run(&["board", "--html", "/dev/null/board.html"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("cannot write --html /dev/null/board.html"), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(snapshot_diff(&before, &everything(&sandbox), &BTreeMap::new()), Vec::<String>::new());
}

#[test]
fn a_board_over_an_absent_root_is_empty_and_creates_nothing() {
    // why: `--root` at a directory that does not exist is an empty board, not a new tree.
    // proves: CLAIM(board-readonly)
    // catches: creating the state root on read.
    let sandbox = Sandbox::new();
    let root: &Path = &sandbox.dir.path().join("elsewhere");
    let board = stdout_json(&ok(&sandbox, &["--root", root.to_str().unwrap(), "board", "--json"]));
    assert_eq!(board["holds"], Value::Array(vec![]));
    assert!(!root.exists(), "no directory was created");
}
