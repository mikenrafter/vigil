//! The board as one self-contained page (`vigil board --html PATH`) and as
//! short text. Contract (copied from agentpace's `state_html`, see
//! mstack `legible-cores`, "Cores show their state as HTML"): inline CSS, no
//! network, no script but the data block, and that block holds exactly what
//! `--json` prints; theme variables with fallbacks; `html` and `body` carry no
//! background and no side padding.
//!
//! The rail geometry is computed here ([`timeline`]) in percent and the
//! markup only places it, so tests assert on numbers, not pixels.
//!
//! Mating part: [`json_block`] is the one place data enters the `<script>`
//! element (CLAIM(board-json-escape)); [`esc`] is the one place state text
//! enters markup (CLAIM(board-escape)).

use chrono::{DateTime, Utc};
use chrono_tz::{America::Denver, Tz};
use serde::Serialize;

use crate::advisory::format_number;
use crate::advisory_eval::AdviceKind;
use crate::board::{Board, BoardAdvice, BoardHold, BoardItem, META_P80};
use crate::clock::Timestamp;
use crate::reminder::ReminderKind;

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

/// A hold's rail: `scale_s` is the larger of the hold's age and every live
/// item's expected end, so an overdue item visibly runs past its tick.
#[derive(Debug, Clone, PartialEq)]
pub struct Timeline {
    pub scale_s: u64,
    pub ticks: Vec<Tick>,
    pub now_pct: f64,
    pub lanes: Vec<Lane>,
}

/// Lane offsets from the rail's left edge, cycled (the rail is 3.25 rem wide;
/// the tick labels take the first 1.8 rem).
const LANE_LEFT_REM: [f64; 3] = [2.2, 2.6, 1.8];
const CHART_COLOURS: usize = 4;

/// JSON that is safe inside a `<script>` element and parses back to `value`.
/// `</` would end the element early; `<!--` followed by `<script` would put a
/// browser's script parser in the double-escaped state, where the real end tag
/// no longer ends it. Every `<` becomes `\u003c`, which covers both and is a
/// plain JSON escape (so the block parses to the same value).
pub fn json_block<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value).expect("a snapshot serializes").replace('<', "\\u003c")
}

/// Text for an element or a quoted attribute.
pub fn esc(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#x27;"),
            other => escaped.push(other),
        }
    }
    escaped
}

fn denver(at: Timestamp) -> DateTime<Tz> {
    at.0.with_timezone(&Denver)
}

fn utc_of(at: Timestamp) -> DateTime<Utc> {
    at.0
}

/// `vigil · 23:52 MST (06:52 UTC)`.
pub fn headline(at: Timestamp) -> String {
    format!("vigil · {} ({} UTC)", denver(at).format("%H:%M %Z"), utc_of(at).format("%H:%M"))
}

/// `resets 02:10 MST`, `resets Tue 15:00 MST`, `resets Dec 10 22:35 MST`:
/// Mountain time, with the weekday once the reset is a day or more away and
/// the date once it is a week or more away (a reset already past reads as soon).
pub fn reset_label(resets_at: Timestamp, now: Timestamp) -> String {
    let ahead = resets_at.secs_since(now);
    if ahead <= 0 {
        return "resets soon".to_string();
    }
    let local = denver(resets_at);
    let shown = if ahead < 86_400 {
        local.format("%H:%M %Z")
    } else if ahead < 604_800 {
        local.format("%a %H:%M %Z")
    } else {
        local.format("%b %-d %H:%M %Z")
    };
    format!("resets {shown}")
}

// ---- durations ------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Unit {
    Seconds,
    Minutes,
    Hours,
}

fn unit_for(seconds: u64) -> Unit {
    if seconds < 90 {
        Unit::Seconds
    } else if seconds < 5_400 {
        Unit::Minutes
    } else {
        Unit::Hours
    }
}

fn suffix(unit: Unit) -> &'static str {
    match unit {
        Unit::Seconds => "s",
        Unit::Minutes => "min",
        Unit::Hours => "h",
    }
}

fn number_in(seconds: u64, unit: Unit) -> String {
    match unit {
        Unit::Seconds => seconds.to_string(),
        Unit::Minutes => ((seconds as f64) / 60.0).round().to_string(),
        Unit::Hours => format!("{:.1}", seconds as f64 / 3600.0).trim_end_matches(".0").to_string(),
    }
}

/// `15 min`, `45 s`, `1.5 h`.
fn duration(seconds: u64) -> String {
    let unit = unit_for(seconds);
    format!("{} {}", number_in(seconds, unit), suffix(unit))
}

/// `15 min of 10` when both are minutes, else both in full.
fn elapsed_of(elapsed: u64, expected: u64) -> String {
    let (own, theirs) = (unit_for(elapsed), unit_for(expected));
    if own == theirs {
        format!("{} {} of {}", number_in(elapsed, own), suffix(own), number_in(expected, theirs))
    } else {
        format!("{} of {}", duration(elapsed), duration(expected))
    }
}

/// Tick labels on a narrow rail: `35m`, `2.4h`.
fn compact(seconds: u64) -> String {
    if seconds == 0 {
        "0".to_string()
    } else if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 5_400 {
        format!("{:.0}m", seconds as f64 / 60.0)
    } else {
        format!("{:.1}h", seconds as f64 / 3600.0)
    }
}

// ---- geometry -------------------------------------------------------------

fn round2(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

/// The expected length of an item: `meta.p80` when it is whole seconds, else `expect_s`.
fn expected_len(item: &BoardItem) -> Option<u64> {
    item.meta.get(META_P80).and_then(|text| text.trim().parse::<u64>().ok()).or(item.expect_s)
}

pub fn timeline(hold: &BoardHold) -> Timeline {
    let offset = |at: Timestamp| at.secs_since(hold.created_at).max(0) as u64;
    struct Span {
        start: u64,
        end: u64,
        expected_end: Option<u64>,
    }
    let spans: Vec<Span> = hold
        .items
        .iter()
        .map(|item| {
            let start = offset(item.added_at);
            let end = item.ended_at.map_or(hold.age_s, offset).max(start);
            let expected_end = expected_len(item).map(|len| start.saturating_add(len));
            Span { start, end, expected_end }
        })
        .collect();
    let live_expected = hold.items.iter().zip(&spans).filter(|(item, _)| item.ended_at.is_none()).filter_map(|(_, span)| span.expected_end);
    let scale_s = [hold.age_s].into_iter().chain(spans.iter().map(|span| span.end)).chain(live_expected).max().unwrap_or(1).max(1);
    let pct = |seconds: u64| round2(seconds as f64 / scale_s as f64 * 100.0);
    let lanes = hold
        .items
        .iter()
        .zip(&spans)
        .enumerate()
        .map(|(index, (item, span))| {
            let overdue = item.overdue_by_s.is_some();
            let live = item.ended_at.is_none();
            let ghost = match span.expected_end {
                Some(expected_end) if live && !overdue && expected_end > span.end => Some((pct(span.end), pct(expected_end - span.end))),
                _ => None,
            };
            Lane {
                label: item.label.clone(),
                top_pct: pct(span.start),
                height_pct: pct(span.end - span.start),
                ghost,
                // The tick marks where `expect_s` ran out: overdue is defined against it (not against p80).
                expected_mark_pct: if overdue { item.expect_s.map(|expect| pct(span.start.saturating_add(expect))) } else { None },
                overdue,
                left_rem: LANE_LEFT_REM[index % LANE_LEFT_REM.len()],
                colour: if overdue { "var(--warn)".to_string() } else { format!("var(--t{})", index % CHART_COLOURS + 1) },
            }
        })
        .collect();
    Timeline {
        scale_s,
        ticks: vec![Tick { top_pct: 0.0, label: compact(0) }, Tick { top_pct: 50.0, label: compact(scale_s / 2) }, Tick { top_pct: 100.0, label: compact(scale_s) }],
        now_pct: pct(hold.age_s),
        lanes,
    }
}

// ---- the page -------------------------------------------------------------

const CSS: &str = r#":root{--s-card:var(--card,#fff);--s-border:var(--border,#d9d9de);--s-text:var(--foreground,#18181b);--s-muted:var(--muted-foreground,#62626b);--s-radius:var(--radius,10px);
--t1:var(--chart-1,#2563eb);--t2:var(--chart-2,#0d9488);--t3:var(--chart-3,#7c3aed);--t4:var(--chart-4,#d97706);--warn:var(--destructive,#dc2626);--ok:var(--chart-2,#0d9488)}
@media(prefers-color-scheme:dark){:root{--s-card:var(--card,#1c1c21);--s-border:var(--border,#34343c);--s-text:var(--foreground,#f4f4f5);--s-muted:var(--muted-foreground,#a1a1aa);
--t1:var(--chart-1,#60a5fa);--t2:var(--chart-2,#2dd4bf);--t3:var(--chart-3,#a78bfa);--t4:var(--chart-4,#fbbf24);--warn:var(--destructive,#f87171);--ok:var(--chart-2,#2dd4bf)}}
body{margin:0;font-family:var(--font-sans,system-ui,sans-serif);color:var(--s-text);line-height:1.45;font-size:14.5px}
main{display:grid;gap:.75rem;padding-block:.75rem 6rem} /* bottom room above T3 mobile navigation */
.reset{color:var(--s-muted);font-size:.8rem;white-space:nowrap}.reset.warn{color:var(--warn);white-space:normal}
@media(max-width:520px){.budget{grid-template-columns:1fr auto auto;gap:.2rem .6rem}.budget .track{grid-column:1/-1;grid-row:2;margin-bottom:.35rem}}
.card{background:var(--s-card);border:1px solid var(--s-border);border-radius:var(--s-radius);padding:1rem;min-width:0;overflow-wrap:anywhere}
h1{font-size:1.1rem;margin:0}h2{font-size:.95rem;margin:0 0 .5rem}h3{font-size:.95rem;margin:0}p{margin:0}
.muted{color:var(--s-muted);font-size:.85rem}
.figures{display:flex;flex-wrap:wrap;gap:.5rem 1.75rem;margin:.6rem 0 .4rem}.figure{display:grid}.figure span{color:var(--s-muted);font-size:.8rem}
.figure strong{font-size:clamp(1.6rem,8vw,2.6rem);line-height:1.1;font-variant-numeric:tabular-nums}.figure.lead strong{color:var(--t1)}
.badge{border:1px solid var(--s-border);border-radius:999px;padding:.05rem .55rem;font-size:.78rem;color:var(--s-muted);white-space:nowrap}
.badge.warn{border-color:var(--warn);color:var(--warn)}.badge.ok{border-color:var(--ok);color:var(--ok)}
.head{display:flex;flex-wrap:wrap;gap:.35rem .6rem;align-items:baseline;justify-content:space-between}
.budgets{display:grid;gap:.5rem}
.budget{display:grid;grid-template-columns:minmax(9rem,auto) 1fr 4.5rem minmax(7.5rem,auto);gap:.6rem;align-items:center;font-size:.86rem}
.track{position:relative;height:8px;border-radius:4px;background:color-mix(in srgb,var(--s-border) 60%,transparent)}
.fill{position:absolute;inset:0 auto 0 0;border-radius:4px;background:var(--ok)}.fill.low{background:var(--warn)}
.advice{margin:.6rem 0 0;padding-left:1.1rem;font-size:.86rem}
.timeline{display:grid;grid-template-columns:3.25rem 1fr;gap:.75rem;margin-top:.75rem}
.rail{position:relative;border-right:1px dashed var(--s-border)}
.rail .tick{position:absolute;left:0;font-size:.7rem;color:var(--s-muted);transform:translateY(-50%)}
.rail .bar{position:absolute;width:4px;min-height:2px;border-radius:2px}
.rail .ghost{position:absolute;width:4px;min-height:2px;border-radius:2px;opacity:.4;background-image:repeating-linear-gradient(180deg,currentColor 0 4px,transparent 4px 7px)}
.rail .mark{position:absolute;width:12px;margin-left:-4px;border-top:2px solid currentColor}
.rail .now{position:absolute;left:0;right:0;border-top:1px solid var(--warn)}
.items{display:grid;gap:.6rem;min-width:0}
.item{border:1px solid var(--s-border);border-left:4px solid var(--c);border-radius:var(--s-radius);padding:.75rem}
.item.ended{opacity:.75}
.facts{display:grid;grid-template-columns:auto 1fr;gap:.15rem .9rem;margin:.5rem 0 0;font-size:.88rem}.facts dt{color:var(--s-muted)}.facts dd{margin:0;font-variant-numeric:tabular-nums}
"#;

fn pct_text(value: f64) -> String {
    format!("{value}")
}

fn badge(text: &str, class: &str) -> String {
    let class = if class.is_empty() { "badge".to_string() } else { format!("badge {class}") };
    format!("<span class=\"{class}\">{}</span>", esc(text))
}

fn plural(count: usize, one: &str, many: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { many })
}

fn header_card(board: &Board) -> String {
    let holds = board.holds.iter().filter(|hold| hold.kind == "hold").count();
    let others = board.holds.len() - holds;
    let running = board.holds.iter().flat_map(|hold| &hold.items).filter(|item| item.state == "live").count();
    let overdue = board.holds.iter().flat_map(|hold| &hold.items).filter(|item| item.overdue_by_s.is_some()).count();
    let due = board.reminders.iter().filter(|notice| notice.kind == ReminderKind::Due).count();
    let mut notes = Vec::new();
    if overdue > 0 {
        notes.push(format!("{} past its expected time.", plural(overdue, "item", "items")));
    }
    if due > 0 {
        notes.push(format!("{} due.", plural(due, "reminder", "reminders")));
    }
    if others > 0 {
        notes.push(format!("{} besides holds.", plural(others, "watch", "watches")));
    }
    if let Some(error) = &board.caps.error {
        notes.push(format!("Cap file unreadable, defaults shown: {error}"));
    }
    if let Some(error) = &board.holds_error {
        notes.push(format!("Watches unreadable: {error}"));
    }
    if notes.is_empty() {
        notes.push("Nothing is overdue.".to_string());
    }
    let figure = |class: &str, label: &str, value: String| format!("<div class=\"figure{class}\"><span>{}</span><strong>{}</strong></div>", esc(label), esc(&value));
    format!(
        "<section class=\"card\"><h1>{}</h1>\n<div class=\"figures\">{}{}{}{}</div>\n<p class=\"muted\">{}</p></section>",
        esc(&headline(board.generated_at)),
        figure(" lead", "Live holds", holds.to_string()),
        figure("", "Items running", running.to_string()),
        figure("", "Work cap", format!("{}/{}", board.caps.work, board.caps.work_limit)),
        figure("", "Review cap", format!("{}/{}", board.caps.review, board.caps.review_limit)),
        esc(&notes.join(" ")),
    )
}

fn value_text(advice: &BoardAdvice) -> String {
    let Some(value) = advice.entry.value else { return String::new() };
    let number = format_number(value);
    if advice.percent || advice.entry.unit.as_deref() == Some("%") {
        format!("{number}%")
    } else if let Some(unit) = &advice.entry.unit {
        format!("{number} {unit}")
    } else {
        number
    }
}

fn budget_row(advice: &BoardAdvice, now: Timestamp) -> String {
    let low = advice.triggered == Some(true);
    let bar = match (advice.percent, advice.entry.value) {
        (true, Some(value)) => format!("<span class=\"track\"><span class=\"fill{}\" style=\"width:{}%\"></span></span>", if low { " low" } else { "" }, format_number(value.clamp(0.0, 100.0))),
        _ => "<span></span>".to_string(),
    };
    let reset = if let Some(error) = &advice.entry.resets_error {
        format!("<span class=\"reset warn\">reset unknown: {}</span>", esc(error))
    } else if let Some(at) = advice.entry.resets_at {
        format!("<span class=\"reset\">{}</span>", esc(&reset_label(at, now)))
    } else if let Some(window) = &advice.entry.window {
        format!("<span class=\"reset\">{}</span>", esc(window))
    } else {
        "<span></span>".to_string()
    };
    format!("<div class=\"budget\"><span>{}</span>{bar}<span>{}</span>{reset}</div>", esc(&advice.entry.id), esc(&value_text(advice)))
}

fn budgets_card(board: &Board) -> Option<String> {
    if board.advice.is_empty() {
        return None;
    }
    let rows: String = board.advice.iter().filter(|advice| advice.entry.kind == AdviceKind::Advice && advice.entry.value.is_some()).map(|advice| budget_row(advice, board.generated_at)).collect();
    let warnings: String = board
        .advice
        .iter()
        .filter(|advice| advice.triggered == Some(true) || advice.entry.kind == AdviceKind::Unavailable)
        .map(|advice| format!("<li>{}</li>", esc(&advice.entry.message)))
        .collect();
    let rows = if rows.is_empty() { String::new() } else { format!("<div class=\"budgets\">{rows}</div>") };
    let warnings = if warnings.is_empty() { String::new() } else { format!("<ul class=\"advice\">{warnings}</ul>") };
    Some(format!("<section class=\"card\"><h2>Budgets</h2>{rows}{warnings}</section>"))
}

fn ends_by(hold: &BoardHold, item: &BoardItem) -> String {
    let target = item.target.as_deref().unwrap_or("");
    match item.for_kind.as_str() {
        "none" => format!("<code>vigil hold done</code> ({})", esc(&hold.id)),
        "qex" => format!("qex job {} ends", esc(target)),
        "pid" => format!("process {} exits", esc(target)),
        "file" => format!("file exists: {}", esc(target)),
        "until" => format!("time reaches {}", esc(target)),
        "idle" => format!("qex idle in {}", esc(target)),
        other => esc(other),
    }
}

fn kind_badge(item: &BoardItem) -> String {
    let what = match item.for_kind.as_str() {
        "none" => "delegated".to_string(),
        "pid" => format!("pid {}", item.target.as_deref().unwrap_or("")),
        "qex" => format!("qex {}", item.target.as_deref().unwrap_or("")),
        other => other.to_string(),
    };
    match item.cap {
        Some(class) => format!("{} · {what}", serde_json::to_value(class).ok().and_then(|text| text.as_str().map(str::to_string)).unwrap_or_default()),
        None => what,
    }
}

fn percentiles(item: &BoardItem) -> String {
    let seconds = |key: &str| item.meta.get(key).and_then(|text| text.trim().parse::<u64>().ok());
    let shown: Vec<String> = [("P50", seconds("p50")), ("P80", seconds("p80"))].into_iter().filter_map(|(name, value)| value.map(|value| (name, value))).map(|(name, value)| format!("{name} {}", number_in(value, unit_for(value)))).collect();
    if shown.is_empty() { String::new() } else { format!(" ({})", shown.join(", ")) }
}

fn item_card(hold: &BoardHold, item: &BoardItem, lane: &Lane) -> String {
    let mut badges = badge(&kind_badge(item), "");
    if let Some(over) = item.overdue_by_s {
        badges.push_str(&badge(&format!("over by {}", duration(over)), "warn"));
    }
    let elapsed = match item.expect_s {
        Some(expect) => elapsed_of(item.elapsed_s, expect),
        None => duration(item.elapsed_s),
    };
    let mut facts = format!("<dt>Elapsed</dt><dd>{}{}</dd>", esc(&elapsed), esc(&percentiles(item)));
    if item.state == "ended" {
        facts.push_str(&format!("<dt>Ended</dt><dd>{}</dd>", esc(item.end_reading.as_deref().unwrap_or("done"))));
    } else {
        facts.push_str(&format!("<dt>Ends by</dt><dd>{}</dd>", ends_by(hold, item)));
    }
    for (key, value) in item.meta.iter().filter(|(key, _)| !matches!(key.as_str(), "p50" | "p80")) {
        facts.push_str(&format!("<dt>{}</dt><dd>{}</dd>", esc(key), esc(value)));
    }
    let class = if item.state == "ended" { "item ended" } else { "item" };
    format!("<article class=\"{class}\" style=\"--c:{}\"><div class=\"head\"><h3>{}</h3><span>{badges}</span></div>\n<dl class=\"facts\">{facts}</dl></article>", lane.colour, esc(&item.label))
}

fn rail(line: &Timeline) -> String {
    let mut markup = String::new();
    for tick in &line.ticks {
        markup.push_str(&format!("<span class=\"tick\" style=\"top:{}%\">{}</span>", pct_text(tick.top_pct), esc(&tick.label)));
    }
    for lane in &line.lanes {
        markup.push_str(&format!("\n<span class=\"bar\" style=\"left:{}rem;top:{}%;height:{}%;background:{}\"></span>", pct_text(lane.left_rem), pct_text(lane.top_pct), pct_text(lane.height_pct), lane.colour));
        if let Some((top, height)) = lane.ghost {
            markup.push_str(&format!("<span class=\"ghost\" style=\"left:{}rem;top:{}%;height:{}%;color:{}\"></span>", pct_text(lane.left_rem), pct_text(top), pct_text(height), lane.colour));
        }
        if let Some(mark) = lane.expected_mark_pct {
            markup.push_str(&format!("<span class=\"mark\" style=\"left:{}rem;top:{}%;color:{}\"></span>", pct_text(lane.left_rem), pct_text(mark), lane.colour));
        }
    }
    markup.push_str(&format!("\n<span class=\"now\" style=\"top:{}%\"></span>", pct_text(line.now_pct)));
    markup
}

fn hold_card(hold: &BoardHold) -> String {
    let title = if hold.kind == "hold" { format!("Hold {}", hold.id) } else { format!("Watch {}", hold.id) };
    let kind = if hold.kind == "hold" { String::new() } else { format!("{} · ", hold.kind) };
    let head = format!("<div class=\"head\"><h2>{}</h2>{}</div>", esc(&title), badge(&format!("{kind}{} · {} live", hold.owner, duration(hold.age_s)), ""));
    if hold.kind != "hold" {
        let inputs: String = hold.inputs.iter().map(|label| format!("<li>{}</li>", esc(label))).collect();
        return format!("<section class=\"card\">{head}<ul class=\"advice\">{inputs}</ul></section>");
    }
    if hold.items.is_empty() {
        return format!("<section class=\"card\">{head}<p class=\"muted\">No items: a bare hold, live until cancelled.</p></section>");
    }
    let line = timeline(hold);
    let cards: String = hold.items.iter().zip(&line.lanes).map(|(item, lane)| item_card(hold, item, lane)).collect::<Vec<_>>().join("\n ");
    format!(
        "<section class=\"card\">{head}\n<p class=\"muted\">Time runs down. Solid: elapsed. Dashed: rest of the expected time (P80 when the estimate gave one). Tick: where an overdue item should have ended. Red line: now.</p>\n<div class=\"timeline\">\n <div class=\"rail\">{}</div>\n <div class=\"items\">\n {cards}\n </div></div></section>",
        rail(&line)
    )
}

fn reminders_card(board: &Board) -> Option<String> {
    if board.reminders.is_empty() && board.reminders_error.is_none() {
        return None;
    }
    let mut rows = String::new();
    for (index, notice) in board.reminders.iter().enumerate() {
        let spacing = if index == 0 { "" } else { " style=\"margin-top:.6rem\"" };
        let class = if notice.kind == ReminderKind::Due { "" } else { "warn" };
        let label = if notice.kind == ReminderKind::Due { notice.period.clone() } else { "unavailable".to_string() };
        rows.push_str(&format!("<div class=\"head\"{spacing}><span>{}</span>{}</div><p class=\"muted\">{}</p>", esc(&notice.id), badge(&label, class), esc(&notice.message)));
    }
    if let Some(error) = &board.reminders_error {
        rows.push_str(&format!("<p class=\"muted\">{}</p>", esc(error)));
    }
    Some(format!("<section class=\"card\"><h2>Reminders due</h2>{rows}</section>"))
}

pub fn render(board: &Board) -> String {
    let mut cards = vec![header_card(board)];
    cards.extend(budgets_card(board));
    cards.extend(board.holds.iter().map(hold_card));
    cards.extend(reminders_card(board));
    format!(
        "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\n<title>vigil board</title>\n<style>\n{CSS}</style></head><body><main>\n{}\n</main>\n<script id=\"{DATA_ID}\" type=\"application/json\">{}</script>\n</body></html>\n",
        cards.join("\n\n"),
        json_block(board)
    )
}

// ---- text -----------------------------------------------------------------

pub fn render_text(board: &Board) -> String {
    let running = board.holds.iter().flat_map(|hold| &hold.items).filter(|item| item.state == "live").count();
    let overdue = board.holds.iter().flat_map(|hold| &hold.items).filter(|item| item.overdue_by_s.is_some()).count();
    let mut text = format!(
        "{}\nholds: {} live, {running} items running, {overdue} overdue\ncaps: work {}/{}, review {}/{}\n",
        headline(board.generated_at),
        board.holds.len(),
        board.caps.work,
        board.caps.work_limit,
        board.caps.review,
        board.caps.review_limit
    );
    for hold in &board.holds {
        text.push_str(&format!("{}  {}  {} live\n", hold.id, hold.owner, duration(hold.age_s)));
        for item in &hold.items {
            let elapsed = match item.expect_s {
                Some(expect) => elapsed_of(item.elapsed_s, expect),
                None => duration(item.elapsed_s),
            };
            let over = item.overdue_by_s.map(|seconds| format!("  over by {}", duration(seconds))).unwrap_or_default();
            text.push_str(&format!("  {}  {}  {elapsed}{over}\n", item.label, item.state));
        }
        for label in &hold.inputs {
            text.push_str(&format!("  {label}\n"));
        }
    }
    for advice in &board.advice {
        if advice.triggered == Some(true) || advice.entry.kind == AdviceKind::Unavailable {
            text.push_str(&format!("advice: {}: {}\n", advice.entry.id, advice.entry.message));
        }
    }
    for notice in &board.reminders {
        text.push_str(&format!("reminder: {}: {}\n", notice.id, notice.message));
    }
    for error in board.reminders_error.iter().chain(&board.holds_error).chain(&board.caps.error) {
        text.push_str(&format!("{error}\n"));
    }
    text
}

/// Write the page to `target` and nowhere else.
pub fn write(target: &std::path::Path, text: &str) -> Result<(), String> {
    let written = (|| {
        if let Some(parent) = target.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(target, text)
    })();
    written.map_err(|error| format!("cannot write --html {}: {error}", target.display()))
}
