//! The board as one self-contained page (`vigil board --html PATH`) and as
//! short text. Contract (copied from agentpace's `state_html`, see
//! mstack `legible-cores`, "Cores show their state as HTML"): inline CSS, no
//! network, no script but the data block, and that block holds exactly what
//! `--json` prints; theme variables with fallbacks; `html` and `body` carry no
//! background and no side padding.
//!
//! Mating part: [`json_block`] is the one place data enters the `<script>`
//! element (CLAIM(board-json-escape)); [`esc`] is the one place state text
//! enters markup (CLAIM(board-escape)).

use serde::Serialize;

use crate::board::{Board, BoardHold};
use crate::clock::Timestamp;

/// Id of the data block.
pub const DATA_ID: &str = "vigil-board";

/// One tick on a hold's rail.
#[derive(Debug, Clone, PartialEq)]
pub struct Tick {
    pub top_pct: f64,
    pub label: String,
}

/// One item's bar on the rail, in percent of the rail's length (time runs down).
#[derive(Debug, Clone, PartialEq)]
pub struct Lane {
    pub label: String,
    pub top_pct: f64,
    pub height_pct: f64,
    /// Dashed ghost from now to the expected end, when that is still ahead: `(top, height)`.
    pub ghost: Option<(f64, f64)>,
    /// Where the expected end falls, for a live item that has passed it.
    pub expected_mark_pct: Option<f64>,
    pub overdue: bool,
    pub left_rem: f64,
    pub colour: String,
}

/// A hold's rail: `scale_s` is the larger of the hold's age and every
/// item's expected end, so an overdue item visibly runs past its tick.
#[derive(Debug, Clone, PartialEq)]
pub struct Timeline {
    pub scale_s: u64,
    pub ticks: Vec<Tick>,
    pub now_pct: f64,
    pub lanes: Vec<Lane>,
}

/// JSON that is safe inside a `<script>` element and parses back to `value`.
pub fn json_block<T: Serialize>(value: &T) -> String {
    let _ = value;
    unimplemented!("json block")
}

/// Text for an element or a quoted attribute.
pub fn esc(text: &str) -> String {
    let _ = text;
    unimplemented!("escape")
}

/// `vigil · 23:52 MST (06:52 UTC)`.
pub fn headline(at: Timestamp) -> String {
    let _ = at;
    unimplemented!("headline")
}

/// `resets 02:10 MST`, `resets Tue 15:00 MST`, `resets Dec 10 22:35 MST`:
/// Mountain time, with the day shown only when it is not within a day of `now`.
pub fn reset_label(resets_at: Timestamp, now: Timestamp) -> String {
    let _ = (resets_at, now);
    unimplemented!("reset label")
}

pub fn timeline(hold: &BoardHold) -> Timeline {
    let _ = hold;
    unimplemented!("timeline")
}

pub fn render(board: &Board) -> String {
    let _ = board;
    unimplemented!("page")
}

pub fn render_text(board: &Board) -> String {
    let _ = board;
    unimplemented!("text")
}

/// Write the page to `target` and nowhere else.
pub fn write(target: &std::path::Path, text: &str) -> Result<(), String> {
    let _ = (target, text);
    unimplemented!("write")
}
