//! Tests for `vigil board` (`board.rs`, `board_html.rs`): the snapshot, its
//! read-only guarantee, the page and its escaping, and the rail geometry.
//! Cross-cutting like `hold_items_tests.rs`, whose rig they reuse: holds are
//! built through the real front doors on paused tokio time, so every time in
//! an expectation is the arithmetic on the fixture's clock, written out.
//!
//! Fixture clock: T0 = `spec_instant()` = 2026-10-29T14:03:11Z (Denver is on
//! MDT, UTC-6, until 2026-11-01).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use crate::advisory_eval::{Advice, AdviceKind};
use crate::board::{Board, BoardAdvice, BoardCaps, BoardHold, BoardItem};
use crate::board_html::{self, headline, reset_label, timeline, Lane};
use crate::cap::{CapClass, CapSource, CapStatus};
use crate::hold::{HoldItemRequest, HoldRequest};
use crate::hold_tests::{call, rig, watch_file};
use crate::reminder::{ReminderKind, ReminderNotice};
use crate::testing::*;
use crate::watch::WatchId;

fn wid(id: &str) -> WatchId {
    WatchId::parse(id).unwrap()
}

/// Every file under `root` with its bytes; empty when the directory is absent.
fn tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(dir: &Path, into: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, into);
            } else {
                into.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    let mut files = BTreeMap::new();
    walk(root, &mut files);
    files
}

/// Two live holds at T0+900 (14:18:11Z):
/// - `h1` made at T0 with `a` (qex, expect 600 s, work), and `b` (none, ended
///   by `hold done` at T0+120); `delegate` (none, expect 3600, review, p50/p80
///   1800/3000) added at T0+300.
/// - `h2` made at T0+300 with `d` (qex, no estimate).
async fn fixture() -> crate::testing::Env {
    let env = rig();
    env.reader.set_text("qex:a", "running");
    env.reader.set_text("qex:d", "running");
    env.vigil
        .hold(HoldRequest { id: Some("h1".into()), work: vec!["qex:a".into()], label: Some("a".into()), expect_s: Some(600), cap: Some(CapClass::Work), ..Default::default() })
        .await
        .unwrap();
    env.vigil.hold_add(&wid("h1"), HoldItemRequest { work: "none".into(), label: Some("b".into()), ..Default::default() }).await.unwrap();
    tokio::time::advance(Duration::from_secs(120)).await;
    env.vigil.hold_done(&wid("h1"), "b").await.unwrap();
    tokio::time::advance(Duration::from_secs(180)).await;
    let meta = BTreeMap::from([("p50".to_string(), "1800".to_string()), ("p80".to_string(), "3000".to_string())]);
    env.vigil
        .hold_add(&wid("h1"), HoldItemRequest { work: "none".into(), label: Some("delegate".into()), expect_s: Some(3600), cap: Some(CapClass::Review), meta })
        .await
        .unwrap();
    env.vigil.hold(HoldRequest { id: Some("h2".into()), work: vec!["qex:d".into()], label: Some("d".into()), cap: Some(CapClass::Work), ..Default::default() }).await.unwrap();
    tokio::time::advance(Duration::from_secs(600)).await;
    env
}

#[tokio::test(start_paused = true)]
async fn the_board_lists_every_live_hold_with_its_items_and_caps() {
    // why: the snapshot is the contract an agent reads. Expected values are the
    //      arithmetic on the fixture clock (T0 = 14:03:11Z, now = T0+900 =
    //      14:18:11Z): h1 age 900; `a` added T0, elapsed 900 against expect 600,
    //      overdue by 300; `b` ended at T0+120 = 14:05:11Z, elapsed 120;
    //      `delegate` added T0+300 = 14:08:11Z, elapsed 600 (< 3600, not
    //      overdue); h2 made at T0+300, age 600. A hold lives 604800 s, so
    //      h1's deadline is T0 + 7 d = 2026-11-05T14:03:11Z, h2's
    //      2026-11-05T14:08:11Z. Caps: h1 has one live work and one live
    //      review run, limits 1/1; h2 has none; the board shows the maximum.
    // proves: CLAIM(board-snapshot)
    // catches: ending-time maths off by an item, overdue counted for an ended
    //          item or below its estimate, caps summed instead of per-hold max,
    //          an ended item missing from its hold.
    let env = fixture().await;
    let board = env.vigil.board().await;
    assert_eq!(
        serde_json::to_value(&board).unwrap(),
        json!({
            "generated_at": "2026-10-29T14:18:11Z",
            "holds": [
                {
                    "id": "h1", "kind": "hold", "owner": "orchestrator",
                    "created_at": "2026-10-29T14:03:11Z", "age_s": 900, "deadline_at": "2026-11-05T14:03:11Z",
                    "items": [
                        {"label": "a", "for_kind": "qex", "target": "a", "state": "live", "added_at": "2026-10-29T14:03:11Z",
                         "elapsed_s": 900, "expect_s": 600, "overdue_by_s": 300, "cap": "work"},
                        {"label": "b", "for_kind": "none", "state": "ended", "added_at": "2026-10-29T14:03:11Z",
                         "ended_at": "2026-10-29T14:05:11Z", "elapsed_s": 120, "end_reading": "done"},
                        {"label": "delegate", "for_kind": "none", "state": "live", "added_at": "2026-10-29T14:08:11Z",
                         "elapsed_s": 600, "expect_s": 3600, "cap": "review", "meta": {"p50": "1800", "p80": "3000"}}
                    ],
                    "cap": {"work": 1, "work_limit": 1, "review": 1, "review_limit": 1}
                },
                {
                    "id": "h2", "kind": "hold", "owner": "orchestrator",
                    "created_at": "2026-10-29T14:08:11Z", "age_s": 600, "deadline_at": "2026-11-05T14:08:11Z",
                    "items": [
                        {"label": "d", "for_kind": "qex", "target": "d", "state": "live", "added_at": "2026-10-29T14:08:11Z", "elapsed_s": 600, "cap": "work"}
                    ],
                    "cap": {"work": 1, "work_limit": 1, "review": 0, "review_limit": 1}
                }
            ],
            "caps": {"work": 1, "work_limit": 1, "review": 1, "review_limit": 1, "source": "default"},
            "advice": []
        })
    );
}

#[tokio::test(start_paused = true)]
async fn a_board_changes_nothing_in_the_state_root() {
    // why: CLAIM(board-readonly): the board must never tick, prune, deliver or
    //      mark anything. Compared by bytes over the whole state root, twice.
    //      Positive control in the same test: one keepalive (a tick) DOES
    //      change the root, so the comparison can see a write.
    // proves: CLAIM(board-readonly)
    // catches: a board that ticks the holds, saves a watch back, or writes a
    //          cache or lock file into the root.
    let env = fixture().await;
    // review S4: a pending notice, so "delivers no notice" has something to deliver.
    env.vigil.notice_add(crate::notice::NoticeRequest { id: "board-ro".into(), message: "hello".into(), ..Default::default() }).unwrap();
    let before = tree(&env.root());
    assert!(!before.is_empty(), "the fixture wrote state");
    let first = env.vigil.board().await;
    let second = env.another_process().board().await;
    assert_eq!(first, second, "two reads of unchanged state agree");
    assert_eq!(tree(&env.root()), before, "the root is byte-identical after two boards");
    call(&env.vigil, "h2", Some(30)).await;
    assert_ne!(tree(&env.root()), before, "control: a keepalive tick writes the root");
}

#[tokio::test(start_paused = true)]
async fn a_board_of_an_absent_state_root_is_empty_and_creates_nothing() {
    // why: a first run (or a mistyped --root) must not create the state tree.
    // proves: CLAIM(board-readonly)
    // catches: a board that creates the root, the watches directory or a lock.
    let env = rig();
    let board = env.vigil.board().await;
    assert_eq!(board.holds, Vec::<BoardHold>::new());
    assert!(!env.root().exists(), "nothing was created at {}", env.root().display());
}

#[tokio::test(start_paused = true)]
async fn finished_and_expired_watches_are_not_on_the_board() {
    // why: the board is the live state. A cancelled hold, a released hold and
    //      a hold past its deadline (never saved as expired, V16) are not live.
    // proves: CLAIM(board-snapshot)
    // catches: listing by file presence, or by `status` without the in-memory expiry.
    let env = rig();
    env.reader.set_text("qex:a", "running");
    env.reader.set_text("qex:b", "completed");
    let hold = |id: &str, work: &str, deadline_s: Option<u64>| HoldRequest { id: Some(id.into()), work: vec![work.into()], label: Some(id.into()), deadline_s, ..Default::default() };
    env.vigil.hold(hold("live", "qex:a", None)).await.unwrap();
    env.vigil.hold(hold("gone", "qex:a", None)).await.unwrap();
    env.vigil.cancel(&wid("gone")).await.unwrap();
    env.vigil.hold(hold("late", "qex:a", Some(60))).await.unwrap();
    tokio::time::advance(Duration::from_secs(61)).await;
    let ids: Vec<String> = env.vigil.board().await.holds.into_iter().map(|hold| hold.id).collect();
    assert_eq!(ids, ["live"], "cancelled and past-deadline holds are not live");
    assert_eq!(watch_file(&env.vigil, "late").status, crate::WatchStatus::Pending, "control: the late hold is still stored as pending");
}

#[tokio::test(start_paused = true)]
async fn a_watch_without_items_lists_its_inputs() {
    // why: "every live hold/watch": a change watch has no items; the board names
    //      its kind and inputs, owned by the agent (not an orchestrator).
    // proves: CLAIM(board-snapshot)
    // catches: dropping non-hold watches, or labelling every watch an orchestrator's.
    let env = rig();
    let path = env.input_path("w.log");
    write_file(&path, "old\n");
    env.vigil.create(change_request("w", &path, 20)).await.unwrap();
    let board = env.vigil.board().await;
    assert_eq!(board.holds.len(), 1);
    let watch = &board.holds[0];
    assert_eq!((watch.id.as_str(), watch.kind.as_str(), watch.owner.as_str()), ("w", "change", "agent"));
    assert_eq!(watch.inputs, [format!("file:{}", path.display())]);
    assert!(watch.items.is_empty() && watch.cap.is_none());
}

fn extract_data(page: &str) -> String {
    let open = format!("<script id=\"{}\" type=\"application/json\">", board_html::DATA_ID);
    let start = page.find(&open).expect("the page has the data block") + open.len();
    let end = page[start..].find("</script>").expect("the data block closes") + start;
    page[start..end].to_string()
}

#[tokio::test(start_paused = true)]
async fn the_page_embeds_exactly_the_json() {
    // why: the owner's rule: the embedded JSON is what `--json` prints. The
    //      page's block parses to the same value as the serialized snapshot,
    //      and back into the same Board; the data block is the only script.
    // proves: CLAIM(board-json-parity)
    // catches: a page built from a different view of the state; a second script.
    let env = fixture().await;
    let board = env.vigil.board().await;
    let page = board_html::render(&board);
    let embedded = extract_data(&page);
    assert_eq!(serde_json::from_str::<Value>(&embedded).unwrap(), serde_json::to_value(&board).unwrap());
    assert_eq!(serde_json::from_str::<Board>(&embedded).unwrap(), board);
    assert_eq!(page.matches("<script").count(), 1, "no script but the data block");
    assert!(!page.contains("http://") && !page.contains("https://"), "no network reference");
}

#[tokio::test(start_paused = true)]
async fn a_hostile_label_is_escaped_in_the_markup_and_round_trips_in_the_json() {
    // why: CLAIM(board-escape), CLAIM(board-json-escape): a label is untrusted.
    //      `</script><!--<script>` would end the data block, then open a
    //      double-escaped script state. In markup it is entity-escaped; in the
    //      block `</` becomes `<\/` and `<!--` becomes `<!--`, both valid
    //      JSON that parses back to the label. The page contains no `<!--` at all.
    // proves: CLAIM(board-escape), CLAIM(board-json-escape)
    // catches: unescaped label in a heading or attribute; JSON embedded with
    //          only serde_json's defaults.
    let hostile = "</script><!--<script>\"'&";
    let env = rig();
    env.reader.set_text("qex:a", "running");
    env.vigil.hold(HoldRequest { id: Some("h".into()), work: vec!["qex:a".into()], label: Some(hostile.into()), ..Default::default() }).await.unwrap();
    let board = env.vigil.board().await;
    let page = board_html::render(&board);
    let embedded = extract_data(&page);
    assert_eq!(serde_json::from_str::<Board>(&embedded).unwrap().holds[0].items[0].label, hostile);
    assert_eq!(page.matches("<script").count(), 1, "the label opened no script");
    assert_eq!(page.matches("</script>").count(), 1, "the label closed no script");
    assert!(!page.contains("<!--"), "no comment opener anywhere in the page");
    assert!(page.contains("&lt;/script&gt;&lt;!--&lt;script&gt;&quot;&#x27;&amp;"), "the label is entity-escaped in the markup");
}

fn hostile_board() -> Board {
    let text = "<img src=x onerror=alert(1)>";
    let at = spec_instant();
    Board {
        generated_at: at,
        holds: vec![],
        caps: BoardCaps { work: 0, work_limit: 1, review: 0, review_limit: 1, until: None, source: CapSource::Default, error: Some(format!("cap {text}")) },
        advice: vec![
            BoardAdvice {
                entry: Advice { id: format!("id{text}"), kind: AdviceKind::Advice, message: format!("msg {text}"), checked_at: at, value: Some(5.0), resets_at: None, resets_error: Some(format!("why {text}")), window: Some(format!("win {text}")), unit: Some("%".into()) },
                triggered: Some(true),
                percent: true,
            },
            BoardAdvice { entry: Advice::unavailable("down", &format!("reason {text}"), at), triggered: None, percent: false },
        ],
        reminders: vec![ReminderNotice { id: format!("r{text}"), kind: ReminderKind::Due, message: format!("remind {text}"), checked_at: at, value: None, period: format!("p{text}") }],
        reminders_error: Some(format!("remind err {text}")),
        holds_error: None,
    }
}

#[test]
fn every_text_field_of_the_snapshot_is_escaped_in_the_page() {
    // why: CLAIM(board-escape): advice ids and messages, reset reasons, reminder
    //      ids, messages and periods, and the cap error are all state text.
    //      Each carries `<img ...>`; none may reach the markup raw.
    // proves: CLAIM(board-escape)
    // catches: one field forgotten in the escape (the likeliest bug: a new card).
    let page = board_html::render(&hostile_board());
    assert!(!page.contains("<img"), "a raw tag reached the page");
    // nine places: budget id, triggered message, reset reason, cap error (header note),
    // unavailable entry, reminder id, message and period, reminders error
    assert_eq!(page.matches("&lt;img src=x onerror=alert(1)&gt;").count(), 9);
    assert_eq!(page.matches("<script").count(), 1);
}

#[test]
fn headlines_and_resets_are_in_mountain_time_with_utc_beside() {
    // why: the owner reads America/Denver first, UTC in parentheses. 2026-11-21
    //      06:52Z is 23:52 MST (UTC-7) the evening before; 2026-07-01 18:30Z is
    //      12:30 MDT (UTC-6): the zone is Denver's, not the host's.
    //      Resets show the day only when they are 24 h or more away, the
    //      weekday inside 7 days, else the date. 2026-11-21 is a Saturday.
    //      now 06:52Z: +2h18m = 09:10Z = 02:10 MST; Tue 24 Nov 22:00Z = 15:00
    //      MST; boat's period end 2026-12-11T05:35:10Z = Dec 10 22:35 MST.
    //      Boundaries at +86399 s / +86400 s and +604799 s / +604800 s.
    // proves: CLAIM(board-time)
    // catches: host-zone formatting, UTC shown first, a day boundary off by one.
    assert_eq!(headline(at("2026-11-21T06:52:00Z")), "vigil · 23:52 MST (06:52 UTC)");
    assert_eq!(headline(at("2026-07-01T18:30:00Z")), "vigil · 12:30 MDT (18:30 UTC)");
    let now = at("2026-11-21T06:52:00Z");
    assert_eq!(reset_label(at("2026-11-21T09:10:00Z"), now), "resets 02:10 MST");
    assert_eq!(reset_label(at("2026-11-24T22:00:00Z"), now), "resets Tue 15:00 MST");
    assert_eq!(reset_label(at("2026-12-11T05:35:10Z"), now), "resets Dec 10 22:35 MST");
    assert_eq!(reset_label(at("2026-11-22T06:51:59Z"), now), "resets 23:51 MST");
    assert_eq!(reset_label(at("2026-11-22T06:52:00Z"), now), "resets Sat 23:52 MST");
    assert_eq!(reset_label(at("2026-11-28T06:51:59Z"), now), "resets Fri 23:51 MST");
    assert_eq!(reset_label(at("2026-11-28T06:52:00Z"), now), "resets Nov 27 23:52 MST");
    // review S5: a reset already past must not read as a time later tonight.
    assert_eq!(reset_label(at("2026-11-21T06:00:00Z"), now), "resets soon");
}

fn item(label: &str, added: u64, ended: Option<u64>, expect_s: Option<u64>, meta: &[(&str, &str)]) -> BoardItem {
    let origin = at("2026-11-21T06:00:00Z");
    BoardItem {
        label: label.into(),
        for_kind: "none".into(),
        target: None,
        state: if ended.is_some() { "ended" } else { "live" }.into(),
        added_at: origin.plus_secs(added),
        ended_at: ended.map(|secs| origin.plus_secs(secs)),
        elapsed_s: 0,
        expect_s,
        overdue_by_s: None,
        cap: None,
        meta: meta.iter().map(|(key, value)| (key.to_string(), value.to_string())).collect(),
        end_reading: None,
    }
}

fn hold_of(age_s: u64, items: Vec<BoardItem>) -> BoardHold {
    // `elapsed_s` and `overdue_by_s` are what `Vigil::board` computed; recompute
    // them here the same hand-checked way: elapsed = end (or age) - added.
    let items = items
        .into_iter()
        .map(|mut item| {
            let origin = at("2026-11-21T06:00:00Z");
            let start = item.added_at.secs_since(origin) as u64;
            let end = item.ended_at.map_or(age_s, |ended| ended.secs_since(origin) as u64);
            item.elapsed_s = end - start;
            item.overdue_by_s = item.expect_s.filter(|expect| item.ended_at.is_none() && item.elapsed_s > *expect).map(|expect| item.elapsed_s - expect);
            item
        })
        .collect();
    BoardHold { id: "h".into(), kind: "hold".into(), owner: "orchestrator".into(), created_at: at("2026-11-21T06:00:00Z"), age_s, deadline_at: at("2026-11-28T06:00:00Z"), inputs: vec![], items, cap: None }
}

fn lane<'a>(line: &'a crate::board_html::Timeline, label: &str) -> &'a Lane {
    line.lanes.iter().find(|lane| lane.label == label).unwrap_or_else(|| panic!("no lane {label}"))
}

#[test]
fn an_overdue_items_bar_runs_past_its_expected_tick_in_the_warning_colour() {
    // why: the owner's picture: the scale covers the larger of elapsed and
    //      expected, so an overdue item visibly runs past its tick. One item
    //      added at 0, expect 600 s, age 900 s: the scale is 900, the bar is
    //      900/900 = 100% tall from the top, the expected tick sits at
    //      600/900 = 66.67%, now is the bottom (100%). No ghost: the expected
    //      end is behind. Geometry, not pixels.
    // proves: CLAIM(board-geometry)
    // catches: a scale of the expected time alone (bar clipped at the tick), the
    //          tick at the bar's end, no warning colour for overdue.
    let line = timeline(&hold_of(900, vec![item("a", 0, None, Some(600), &[])]));
    assert_eq!(line.scale_s, 900);
    assert_eq!(line.now_pct, 100.0);
    let bar = lane(&line, "a");
    assert_eq!((bar.top_pct, bar.height_pct), (0.0, 100.0));
    assert_eq!(bar.expected_mark_pct, Some(66.67));
    assert!(bar.height_pct + bar.top_pct > bar.expected_mark_pct.unwrap(), "the bar ends below the tick");
    assert!(bar.overdue && bar.ghost.is_none());
    assert_eq!(bar.colour, "var(--warn)");
}

#[test]
fn a_live_item_inside_its_estimate_gets_a_ghost_to_the_expected_end() {
    // why: one item added at 0, expect 3600, age 900: scale 3600; solid bar
    //      900/3600 = 25% from the top; dashed ghost from 25% for the
    //      remaining 75%; no tick (not overdue); ticks at 0, 50% (30m) and 100% (60m).
    // proves: CLAIM(board-geometry)
    // catches: ghost drawn from the item start, ghost missing, wrong tick labels.
    let line = timeline(&hold_of(900, vec![item("a", 0, None, Some(3600), &[])]));
    assert_eq!(line.scale_s, 3600);
    let bar = lane(&line, "a");
    assert_eq!((bar.top_pct, bar.height_pct), (0.0, 25.0));
    assert_eq!(bar.ghost, Some((25.0, 75.0)));
    assert_eq!(bar.expected_mark_pct, None);
    assert!(!bar.overdue);
    assert_eq!(bar.colour, "var(--t1)");
    assert_eq!(line.now_pct, 25.0);
    assert_eq!(line.ticks, vec![
        board_html::Tick { top_pct: 0.0, label: "0".into() },
        board_html::Tick { top_pct: 50.0, label: "30m".into() },
        board_html::Tick { top_pct: 100.0, label: "60m".into() },
    ]);
}

#[test]
fn p80_in_meta_sets_the_expected_end_over_expect_s() {
    // why: the mock-up's dashed part is "P80 when the estimate gave one". Item
    //      added at 0, expect 600, p80 1200 s (meta, whole seconds), age 300:
    //      scale 1200; bar 300/1200 = 25%; ghost 25% .. 100% (to 1200), not to 600.
    //      A p80 that is not a whole number of seconds is ignored (expect_s rules).
    // proves: CLAIM(board-geometry)
    // catches: ghost to expect_s although p80 is set; a crash on `p80=soon`.
    let line = timeline(&hold_of(300, vec![item("a", 0, None, Some(600), &[("p50", "900"), ("p80", "1200")])]));
    assert_eq!(line.scale_s, 1200);
    assert_eq!(lane(&line, "a").ghost, Some((25.0, 75.0)));
    let ignored = timeline(&hold_of(300, vec![item("a", 0, None, Some(600), &[("p80", "soon")])]));
    assert_eq!(ignored.scale_s, 600);
    assert_eq!(lane(&ignored, "a").ghost, Some((50.0, 50.0)));
}

#[test]
fn ended_and_late_items_place_their_bars_from_added_to_ended() {
    // why: age 900. `b` added at 0, ended at 120: 120/900 = 13.33%, no ghost, never
    //      overdue even though 120 > its expect 60 (it ended). `c` added at 300, live,
    //      no estimate: top 300/900 = 33.33%, height 600/900 = 66.67%, no ghost.
    //      Lanes are in item order with distinct left offsets (2.2, 2.6, 1.8 rem).
    // proves: CLAIM(board-geometry)
    // catches: ended bars drawn to now, late items drawn from the top, lanes overlapping.
    let line = timeline(&hold_of(900, vec![item("b", 0, Some(120), Some(60), &[]), item("c", 300, None, None, &[]), item("d", 0, None, None, &[])]));
    assert_eq!(line.scale_s, 900);
    let b = lane(&line, "b");
    assert_eq!((b.top_pct, b.height_pct, b.ghost, b.overdue), (0.0, 13.33, None, false));
    let c = lane(&line, "c");
    assert_eq!((c.top_pct, c.height_pct, c.ghost), (33.33, 66.67, None));
    assert_eq!(line.lanes.iter().map(|lane| lane.left_rem).collect::<Vec<_>>(), [2.2, 2.6, 1.8]);
}

#[tokio::test(start_paused = true)]
async fn the_page_draws_cards_rails_and_bars_from_the_geometry() {
    // why: the page's markup is the mock-up's: a card per hold with a rail and an
    //      item card per item whose left border colour is its bar's colour. In
    //      the fixture `a` is overdue: its bar and card use the warning colour,
    //      and its bar's top/height are the timeline's numbers. The fixture's
    //      scale is the largest expected end: `delegate` added at 300 with p80
    //      3000 ends at 3300, so `a` (900 s) is 900/3300 = 27.27% tall and its
    //      tick 600/3300 = 18.18%.
    // proves: CLAIM(board-page)
    // catches: a card whose colour differs from its bar, geometry computed twice
    //          with different inputs, an overdue item without its badge.
    let env = fixture().await;
    let board = env.vigil.board().await;
    let page = board_html::render(&board);
    assert!(page.contains("class=\"item\" style=\"--c:var(--warn)\""), "the overdue card has the warning border");
    assert!(page.contains("top:0%;height:27.27%"), "a's bar");
    assert!(page.contains("class=\"mark\" style=\"left:2.2rem;top:18.18%"), "a's expected tick");
    assert!(page.contains("over by 5 min"), "the overdue badge");
    assert!(page.contains("class=\"timeline\""));
    assert!(page.contains("padding-block:.75rem 6rem"), "room above T3's mobile navigation");
    assert!(page.contains("<h1>vigil · 08:18 MDT (14:18 UTC)</h1>"));
    let css = &page[page.find("<style>").unwrap()..page.find("</style>").unwrap()];
    assert!(!css.contains("html{") && !css.contains("html {"), "no rule on html");
    let body_rule = &css[css.find("body{").unwrap()..];
    let body_rule = &body_rule[..body_rule.find('}').unwrap()];
    assert!(!body_rule.contains("background") && !body_rule.contains("padding"), "{body_rule}");
}

#[test]
fn budgets_show_a_bar_the_value_and_the_reset_and_mark_low_ones() {
    // why: CLAIM(board-page): a percent budget draws a bar (74% fill), a
    //      triggered one in the warning class; the reset reads in Mountain time;
    //      a bad reset says why instead of hiding; unavailable advice is listed.
    //      generated 2026-11-21T06:52:00Z; claude resets 09:10Z = 02:10 MST.
    // proves: CLAIM(board-page)
    // catches: low budgets in the normal colour; reset missing; a hidden reset error.
    let now = at("2026-11-21T06:52:00Z");
    let entry = |id: &str, value: f64, resets_at: Option<&str>, resets_error: Option<&str>, message: &str| Advice {
        id: id.into(), kind: AdviceKind::Advice, message: message.into(), checked_at: now, value: Some(value),
        resets_at: resets_at.map(at), resets_error: resets_error.map(String::from), window: None, unit: if value > 100.0 { Some("h".into()) } else { Some("%".into()) },
    };
    let board = Board {
        generated_at: now,
        holds: vec![],
        caps: BoardCaps { work: 0, work_limit: 1, review: 0, review_limit: 1, until: None, source: CapSource::Default, error: None },
        advice: vec![
            BoardAdvice { entry: entry("claude-5h", 74.0, Some("2026-11-21T09:10:00Z"), None, "fine"), triggered: Some(false), percent: true },
            BoardAdvice { entry: entry("claude-weekly", 9.0, Some("2026-11-24T22:00:00Z"), None, "Claude weekly low"), triggered: Some(true), percent: true },
            BoardAdvice { entry: entry("boat-hours", 1671.0, None, Some("resets_at is \"soon\", not an RFC 3339 time"), "plenty"), triggered: Some(false), percent: false },
            BoardAdvice {
                entry: Advice { window: Some("daily window".into()), unit: Some("starts".into()), ..entry("boat-starts", 14.0, None, None, "Boat has 14 launches left today (reserve 50)") },
                triggered: Some(true),
                percent: false,
            },
            BoardAdvice { entry: Advice::unavailable("codex", "probe exited with 7", now), triggered: None, percent: false },
        ],
        reminders: vec![],
        reminders_error: None,
        holds_error: None,
    };
    let page = board_html::render(&board);
    assert!(page.contains("<span class=\"fill\" style=\"width:74%\"></span>"), "74% bar, normal colour");
    assert!(page.contains("<span class=\"fill low\" style=\"width:9%\"></span>"), "9% bar, warning colour");
    assert!(page.contains(">resets 02:10 MST<") && page.contains(">resets Tue 15:00 MST<"));
    assert!(page.contains(">74%<") && page.contains(">9%<"), "a percent shows as percent");
    assert!(page.contains(">1671 h<"), "a value shows its unit");
    assert!(page.contains(">14 starts<") && page.contains(">daily window<"), "a budget with no reset shows its window text, not an invented time");
    assert!(page.contains("Boat has 14 launches left today (reserve 50)"), "the starts warning is listed");
    assert!(page.contains("reset unknown: resets_at is &quot;soon&quot;, not an RFC 3339 time"), "a bad reset says why");
    assert!(page.contains("Claude weekly low"), "a triggered message is listed");
    assert!(page.contains("advisory codex unavailable: probe exited with 7"), "an unavailable entry is listed");
    assert!(!page.contains("<li>fine</li>"), "an untriggered message is not a warning");
}

#[tokio::test(start_paused = true)]
async fn the_text_form_is_short_and_says_what_is_overdue() {
    // why: plain text is the default: a headline, the counts, the caps, then
    //      each hold with its items. Fixture: 3 live items (a, delegate, d), 1
    //      overdue (a, by 300 s = 5 min); durations in minutes (900 s = 15 min,
    //      120 s = 2 min, 600 s = 10 min, 3600 s = 60).
    // proves: CLAIM(board-text)
    // catches: a verbose dump; overdue not named; counts including the ended item.
    let env = fixture().await;
    let text = board_html::render_text(&env.vigil.board().await);
    assert_eq!(
        text,
        "vigil · 08:18 MDT (14:18 UTC)\n\
         holds: 2 live, 3 items running, 1 overdue\n\
         caps: work 1/1, review 1/1\n\
         h1  orchestrator  15 min live\n\
         \x20 a  live  15 min of 10  over by 5 min\n\
         \x20 b  ended  2 min\n\
         \x20 delegate  live  10 min of 60\n\
         h2  orchestrator  10 min live\n\
         \x20 d  live  10 min\n"
    );
}

fn advisories_rig(content: &str) -> (crate::testing::Env, tempfile::TempDir) {
    let config_dir = tempfile::tempdir().unwrap();
    let file = config_dir.path().join("vigil/advisories.toml");
    write_file(&file, content);
    let mut config = default_config();
    config.advisories_file = Some(file);
    let env = Env::with_clock_and_config(Arc::new(TokioClock::new(spec_instant())), config);
    (env, config_dir)
}

#[tokio::test(start_paused = true)]
async fn the_board_carries_the_advice_report_entries() {
    // why: CLAIM(board-advice): the board uses `vigil advice`'s path and cache.
    //      `mem` reads free 15 (< floor 20): triggered, message "Low: 15 (< 20)",
    //      and its `ends` text 2026-11-22T09:00:00.000Z becomes resets_at
    //      2026-11-22T09:00:00Z. `use` is 30 of 120 scaled by 100 = 25: a percent.
    //      Entries equal the report's, in file order; a second board, and
    //      `advice` after it, run no new probe (cache_s 600).
    // proves: CLAIM(board-advice)
    // catches: a private evaluation that probes again, entries reordered or
    //          rebuilt without resets, triggered/percent taken from the wrong place.
    let (env, _dir) = advisories_rig(
        r#"
[advisories.mem]
probe = { kind = "cmd", argv = ["probe-cmd"] }
extract = { name = "free", json = "free", resets = "ends" }
condition = "free < floor"
message_when_true = "Low: {free} (< {floor})"
message_when_false = "Plenty: {free} (>= {floor})"
[advisories.mem.params]
floor = 20
[advisories.use]
probe = { kind = "cmd", argv = ["probe-cmd"] }
extract = { name = "pct", json = "used", of = "total", scale = 100 }
condition = "pct > 90"
message_when_true = "Full {pct}"
message_when_false = "Used {pct}"
[advisories.ratio]
probe = { kind = "cmd", argv = ["probe-cmd"] }
extract = { name = "share", json = "used", of = "total" }
condition = "share > 0.9"
message_when_true = "Full {share}"
message_when_false = "Used {share}"
"#,
    );
    env.reader.set_text("cmd:probe-cmd", "exit=0\n{\"free\": 15, \"ends\": \"2026-11-22T09:00:00.000Z\", \"used\": 30, \"total\": 120}");
    let board = env.vigil.board().await;
    assert_eq!(board.advice.len(), 3);
    let mem = &board.advice[0];
    assert_eq!(
        (mem.entry.id.as_str(), mem.entry.message.as_str(), mem.entry.value, mem.entry.resets_at, mem.triggered, mem.percent),
        ("mem", "Low: 15 (< 20)", Some(15.0), Some(at("2026-11-22T09:00:00Z")), Some(true), false)
    );
    let usage = &board.advice[1];
    assert_eq!((usage.entry.id.as_str(), usage.entry.value, usage.triggered, usage.percent), ("use", Some(25.0), Some(false), true));
    // review S1: `of` without `scale` yields a ratio (0.25), never a percent bar of 0.25%.
    let ratio = &board.advice[2];
    assert_eq!((ratio.entry.id.as_str(), ratio.entry.value, ratio.percent), ("ratio", Some(0.25), false));
    let report = env.vigil.advice_report().await.unwrap();
    for (index, shown) in board.advice.iter().enumerate() {
        assert_eq!(serde_json::to_value(&shown.entry).unwrap(), report["advice"][index], "entry {index} is the advice report's");
    }
    env.vigil.board().await;
    assert_eq!(env.reader.started_count("cmd:probe-cmd"), 3, "one probe per advisory, then cached (3 advisories, 1 run each)");
}

#[tokio::test(start_paused = true)]
async fn due_reminders_are_listed_and_not_consumed() {
    // why: CLAIM(board-readonly): a reminder due in this directory's scope is shown;
    //      the board must not claim its event, mark it done or write its state.
    //      Bytes of the whole state root and the reminders file are unchanged by
    //      two boards; `remind done` afterwards (the control) does write.
    // proves: CLAIM(board-readonly)
    // catches: routing through `reminder_events`, which claims the period.
    let mut env = Env::with_clock_and_config(Arc::new(TokioClock::new(at("2026-11-11T16:00:00Z"))), default_config());
    env.config.reminders_file = Some(env.dir.path().join("reminders.toml"));
    let cwd = env.dir.path().join("project");
    std::fs::create_dir_all(&cwd).unwrap();
    env.vigil = env.another_process_in(&cwd).with_credit_probe(ScriptedCreditProbe::new(credit_unknown(crate::credit::CreditSource::Transcripts)));
    env.vigil
        .remind_add("release", json!({"scope": [cwd], "days": ["mon","tue","wed","thu","fri","sat","sun"], "window": null, "message": "Fork release due", "period": "week", "tz": "America/Denver"}))
        .unwrap();
    let state_before = tree(&env.root());
    let file_before = std::fs::read(env.config.reminders_file.as_ref().unwrap()).unwrap();
    let board = env.vigil.board().await;
    env.vigil.board().await;
    assert_eq!(board.reminders.len(), 1);
    assert_eq!((board.reminders[0].id.as_str(), board.reminders[0].kind.clone(), board.reminders[0].message.as_str()), ("release", ReminderKind::Due, "Fork release due"));
    assert_eq!(tree(&env.root()), state_before, "no reminder state written");
    assert_eq!(std::fs::read(env.config.reminders_file.as_ref().unwrap()).unwrap(), file_before);
    env.vigil.remind_done("release").unwrap();
    assert_ne!(tree(&env.root()), state_before, "control: `remind done` writes the state");
}

#[test]
fn capped_states_report_each_class_apart() {
    // why: CapStatus is per hold; BoardCaps keeps the largest of each class, so
    //      one hold at 1 work, another at 1 work and 1 review show work 1 (not 2)
    //      and review 1. A pure construction check of the documented rule.
    // proves: CLAIM(board-snapshot)
    // catches: summing instead of maximum.
    let a = CapStatus { work: 1, work_limit: 1, review: 0, review_limit: 1 };
    let b = CapStatus { work: 1, work_limit: 1, review: 1, review_limit: 1 };
    let caps = crate::board::caps_of(&[Some(a), Some(b), None], &crate::cap::CapLimits::default(), None);
    assert_eq!((caps.work, caps.review, caps.work_limit, caps.review_limit), (1, 1, 1, 1));
}
