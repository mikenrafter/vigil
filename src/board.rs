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

use crate::advisory_eval::Advice;
use crate::cap::{CapClass, CapSource, CapStatus};
use crate::clock::Timestamp;
use crate::engine::Vigil;
use crate::reminder::ReminderNotice;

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
        unimplemented!("board snapshot")
    }
}

/// The caps block: the largest live count of each class in any one hold, beside the limits.
pub fn caps_of(per_hold: &[Option<CapStatus>], limits: &crate::cap::CapLimits, error: Option<String>) -> BoardCaps {
    let _ = (per_hold, limits, error);
    unimplemented!("caps")
}
