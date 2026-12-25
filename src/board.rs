//! `vigil board`: every live hold and watch, its items, the cap counters, the
//! advice and the reminders due, as one snapshot (`Board`). `board_html.rs`
//! draws the snapshot as a page; `vigil board --json` prints it.
//!
//! Reason it exists: an agent or the operator needs the state of the tools in
//! one place, without running `status` per hold and `advice` beside it. A
//! person reads the page, an agent reads the same snapshot as JSON inside it.
//!
//! Invariants:
//! - CLAIM(board-readonly): building a snapshot changes nothing in the state
//!   root that `vigil advice` would not (no tick, no prune, no delivery, no
//!   claimed reminder event, no notice marked) [board_tests::a_board_changes_nothing_in_the_state_root;
//!   tests/board_e2e.rs].
//! - CLAIM(board-advice): the advice and reminder entries come from
//!   `Vigil::advice_report`, the path and caches of `vigil advice`
//!   [board_tests::the_board_carries_the_advice_report_entries].
//!
//! Mating parts: [`Board`] is the wire form (`--json`) and the data block of
//! the page; `board_html::json_block` is the only way it enters the page
//! (parity: `board_tests::the_page_embeds_exactly_the_json`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::advisory_store::{AdvisorySet, Entry};
use crate::advisory_eval::{Advice, AdviceKind};
use crate::cap::{CapClass, CapLimits, CapSource, CapStatus};
use crate::clock::Timestamp;
use crate::engine::{expired_if_overdue, Vigil};
use crate::items::HoldItem;
use crate::reminder::ReminderNotice;
use crate::watch::{FireRule, Input, WatchFile, WatchStatus};

/// An item stored with `meta` keys `p50` / `p80` carries the estimate's
/// percentiles in whole seconds; the page draws the dashed ghost to `p80`.
pub const META_P80: &str = "p80";

/// One snapshot of the live state, read at `generated_at`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Board {
    pub generated_at: Timestamp,
    /// Pending watches (holds and others), in id order.
    pub holds: Vec<BoardHold>,
    pub caps: BoardCaps,
    /// `vigil advice` entries, in file order; empty when advisories are off.
    pub advice: Vec<BoardAdvice>,
    /// The reminders that are due or unavailable in this directory's scope.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reminders: Vec<ReminderNotice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reminders_error: Option<String>,
    /// Set when the watches directory could not be read; `holds` is then empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holds_error: Option<String>,
}

/// A live watch. `kind` is `hold` for a hold made by `vigil hold`; the others
/// (`change`, `condition`, `judge`) have no items and list their `inputs`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoardHold {
    pub id: String,
    pub kind: String,
    /// `orchestrator` when its keepalive calls are the main session's, else `agent`.
    pub owner: String,
    pub created_at: Timestamp,
    pub age_s: u64,
    pub deadline_at: Timestamp,
    /// Input labels of a watch without items.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<BoardItem>,
    /// Live classed runs of this hold against the limits; only for a hold with items.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap: Option<CapStatus>,
}

/// One unit of work of a hold.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoardItem {
    pub label: String,
    /// `qex`, `pid`, `file`, `until`, `idle`, or `none` (nothing senses it now:
    /// a `--for none` item, or a sensed item whose input was retired once it ended).
    pub for_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// `live` or `ended`.
    pub state: String,
    pub added_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<Timestamp>,
    /// Seconds from `added_at` to `ended_at`, or to `generated_at` while live.
    pub elapsed_s: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_s: Option<u64>,
    /// How far a live item is past `expect_s`, in seconds; absent when it is not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overdue_by_s: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap: Option<CapClass>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub meta: BTreeMap<String, String>,
    /// What the item read when it ended (`completed`, `done`, ...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_reading: Option<String>,
}

/// The effective limits and the most live classed runs in any one hold (the
/// cap admits per hold, so a sum over holds would say nothing about it).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoardCaps {
    pub work: usize,
    pub work_limit: usize,
    pub review: usize,
    pub review_limit: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<Timestamp>,
    pub source: CapSource,
    /// Set when `cap.json` could not be read; the limits are then the defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// An advice entry plus what the page needs to draw it as a budget.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoardAdvice {
    #[serde(flatten)]
    pub entry: Advice,
    /// Whether the advisory's condition holds at `value` (its warning message is
    /// showing); absent for an unavailable entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub triggered: Option<bool>,
    /// `value` is a percent (the extraction divides two numbers or scales by 100):
    /// the page draws a bar for it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub percent: bool,
}

impl Vigil {
    /// Read the live state once. Read-only (CLAIM(board-readonly)): the
    /// store is listed without pruning, expiry is judged in memory, and the
    /// advice and reminders come from the same report as `vigil advice`.
    pub async fn board(&self) -> Board {
        let now = self.clock.now();
        let (limits, caps_error) = match self.cap_limits() {
            Ok(limits) => (limits, None),
            Err(error) => (CapLimits::default(), Some(error.to_string())),
        };
        let (watches, holds_error) = match self.store.list() {
            Ok(watches) => (watches, None),
            Err(error) => (Vec::new(), Some(error.to_string())),
        };
        let holds: Vec<BoardHold> = watches
            .into_iter()
            .map(|watch| expired_if_overdue(watch, now))
            .filter(|watch| watch.status == WatchStatus::Pending)
            .map(|watch| board_hold(&watch, now, &limits))
            .collect();
        let per_hold: Vec<Option<CapStatus>> = holds.iter().map(|hold| hold.cap.clone()).collect();
        let caps = caps_of(&per_hold, &limits, caps_error);
        // CLAIM(board-advice) ↳ one report, the one `vigil advice` prints
        let report = self.advice_report().await.unwrap_or_else(|_| serde_json::json!({}));
        let entries: Vec<Advice> = serde_json::from_value(report["advice"].clone()).unwrap_or_default();
        let advisories = self.advisory_store().ok().and_then(|store| store.load().ok());
        let advice = entries.into_iter().map(|entry| board_advice(entry, advisories.as_ref())).collect();
        let reminders: Vec<ReminderNotice> = serde_json::from_value(report["reminders"].clone()).unwrap_or_default();
        let reminders_error = report["reminders_error"].as_str().map(str::to_string);
        Board { generated_at: now, holds, caps, advice, reminders, reminders_error, holds_error }
    }
}

fn board_advice(entry: Advice, advisories: Option<&AdvisorySet>) -> BoardAdvice {
    let advisory = advisories.and_then(|set| {
        set.entries.iter().find_map(|candidate| match candidate {
            Entry::Ready(advisory) if advisory.id().as_str() == entry.id => Some(advisory),
            _ => None,
        })
    });
    let triggered = match (advisory, entry.kind, entry.value) {
        (Some(advisory), AdviceKind::Advice, Some(value)) => Some(advisory.judge(value).condition_true),
        _ => None,
    };
    let percent = entry.kind == AdviceKind::Advice
        && advisory.is_some_and(|advisory| {
            let extract = &advisory.spec().extract;
            extract.unit.as_deref() == Some("%") || extract.scale == Some(100.0)
        });
    BoardAdvice { entry, triggered, percent }
}

pub(crate) fn board_hold(watch: &WatchFile, now: Timestamp, limits: &CapLimits) -> BoardHold {
    let items: &[HoldItem] = watch.items.as_deref().unwrap_or_default();
    BoardHold {
        id: watch.spec.id.to_string(),
        kind: match watch.spec.fire {
            FireRule::Hold => "hold",
            FireRule::Change => "change",
            FireRule::Condition => "condition",
            FireRule::Judge { .. } => "judge",
        }
        .to_string(),
        owner: if watch.spec.orchestrator { "orchestrator" } else { "agent" }.to_string(),
        created_at: watch.created_at,
        age_s: seconds_between(watch.created_at, now),
        deadline_at: watch.deadline_at,
        inputs: if watch.items.is_none() { watch.spec.inputs.iter().map(Input::label).collect() } else { Vec::new() },
        items: items.iter().map(|item| board_item(watch, item, now)).collect(),
        cap: watch.items.as_ref().map(|items| limits.status(items)),
    }
}

fn board_item(watch: &WatchFile, item: &HoldItem, now: Timestamp) -> BoardItem {
    let (for_kind, target) = match item.input {
        None => ("none".to_string(), None),
        Some(index) => match watch.spec.inputs.get(index) {
            Some(input) => kind_and_target(input),
            None => ("unknown".to_string(), None),
        },
    };
    let elapsed_s = seconds_between(item.added_at, item.ended_at.unwrap_or(now));
    let overdue_by_s = item.expect_s.filter(|expect| item.ended_at.is_none() && elapsed_s > *expect).map(|expect| elapsed_s - expect);
    BoardItem {
        label: item.label.clone(),
        for_kind,
        target,
        state: if item.ended_at.is_some() { "ended" } else { "live" }.to_string(),
        added_at: item.added_at,
        ended_at: item.ended_at,
        elapsed_s,
        expect_s: item.expect_s,
        overdue_by_s,
        cap: item.cap,
        meta: item.meta.clone(),
        end_reading: item.end_reading.clone(),
    }
}

/// The `--for` kind and target an input stands for (`Work::into_input`'s inverse).
fn kind_and_target(input: &Input) -> (String, Option<String>) {
    match input {
        Input::Qex { job } => ("qex".into(), Some(job.clone())),
        Input::Process { pid, .. } => ("pid".into(), Some(pid.to_string())),
        Input::PathExists { path } => ("file".into(), Some(path.display().to_string())),
        Input::Until { at } => ("until".into(), serde_json::to_value(at).ok().and_then(|text| text.as_str().map(str::to_string))),
        Input::QexIdle { dir } => ("idle".into(), Some(dir.display().to_string())),
        other => match other.label().split_once(':') {
            Some((kind, target)) => (kind.to_string(), Some(target.to_string())),
            None => (other.label(), None),
        },
    }
}

/// Whole seconds from `earlier` to `later`; a clock that moved back reads as 0.
fn seconds_between(earlier: Timestamp, later: Timestamp) -> u64 {
    later.secs_since(earlier).max(0) as u64
}

/// The caps block: the largest live count of each class in any one hold, beside the limits.
pub fn caps_of(per_hold: &[Option<CapStatus>], limits: &CapLimits, error: Option<String>) -> BoardCaps {
    let most = |count: fn(&CapStatus) -> usize| per_hold.iter().flatten().map(count).max().unwrap_or(0);
    BoardCaps {
        work: most(|status| status.work),
        work_limit: limits.work.get(),
        review: most(|status| status.review),
        review_limit: limits.review.get(),
        until: limits.until,
        source: limits.source,
        error,
    }
}

/// Check CLI dispatch metadata before a hold item can be added.
pub fn validate_estimate(meta: &mut BTreeMap<String, String>, no_estimate: Option<&str>) -> Result<(), String> {
    if let Some(reason) = no_estimate {
        if reason.trim().is_empty() {
            return Err("--no-estimate needs a nonempty reason".into());
        }
        if meta.contains_key("p50") || meta.contains_key("p80") {
            return Err("choose agentpace estimate metadata or --no-estimate, not both".into());
        }
        meta.insert("no_estimate".into(), reason.trim().into());
        return Ok(());
    }
    let seconds = |key: &str| meta.get(key).and_then(|value| value.parse::<u64>().ok()).filter(|value| *value > 0);
    match (seconds("p50"), seconds("p80")) {
        (Some(p50), Some(p80)) if p80 >= p50 => Ok(()),
        _ => Err("hold add requires agentpace P50/P80 metadata: use agentpace estimate-run --vigil-meta, or --no-estimate <reason>".into()),
    }
}

#[cfg(test)]
mod estimate_admission_tests {
    use super::*;
    #[test]
    fn missing_or_invalid_estimates_are_refused() {
        for values in [vec![], vec![("p50", "0"), ("p80", "2")], vec![("p50", "3"), ("p80", "2")]] {
            let mut meta = values.into_iter().map(|(k,v)| (k.into(),v.into())).collect();
            assert!(validate_estimate(&mut meta, None).unwrap_err().contains("agentpace estimate-run"));
        }
    }
    #[test]
    fn estimates_and_explicit_absence_are_distinct() {
        let mut meta = BTreeMap::new();
        assert!(validate_estimate(&mut meta, Some(" ")).is_err());
        validate_estimate(&mut meta, Some("no reference history")).unwrap();
        assert_eq!(meta["no_estimate"], "no reference history");
        let mut meta = [("p50".into(), "2".into()), ("p80".into(), "3".into())].into_iter().collect();
        assert!(validate_estimate(&mut meta, None).is_ok());
        assert!(validate_estimate(&mut meta, Some("reason")).is_err());
    }
}
