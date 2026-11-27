//! The envelope returned to the agent on every `keepalive` return.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::cache::CacheNote;
use crate::clock::Timestamp;
use crate::error::{FailureKind, WriteFailure};
use crate::watch::{Event, JudgeStatus, WatchId, WatchStatus};

/// Appended to a digest that was cut to `VIGIL_DIGEST_MAX_BYTES`.
pub const DIGEST_CUT_MARKER: &str = "[digest cut]";

/// V20: exactly three wire values. The agent loops only on the first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Next {
    /// `pending`.
    #[serde(rename = "call keepalive again")]
    CallKeepaliveAgain,
    /// `fired`.
    #[serde(rename = "act on events")]
    ActOnEvents,
    /// `expired` or `cancelled`.
    #[serde(rename = "watch ended; create a new watch if still needed")]
    WatchEnded,
}

/// X1: a covered watch other than the primary that finished in this return,
/// so an expired or cancelled secondary watch is visible even though it adds
/// no events. Its events are in `Envelope::events`; its digest is not
/// repeated.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OtherWatch {
    pub watch_id: WatchId,
    pub status: WatchStatus,
    /// `event_id`s of this watch's terminal events (empty for expired and
    /// cancelled).
    pub event_ids: Vec<String>,
}

/// A write that did not happen (docs/specs/disk-full.md DF2): what this call's
/// answer could not persist. The envelope itself is still complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistFailure {
    pub kind: FailureKind,
    /// The OS text, e.g. `No space left on device (os error 28)`.
    pub error: String,
    /// The file that could not be written.
    pub path: PathBuf,
    /// S4: the first attempt's OS text when a retry was made and failed too
    /// (`error` is then the retry's). Present even when both texts match.
    pub first_error: Option<String>,
}

impl From<WriteFailure<'_>> for PersistFailure {
    fn from(failure: WriteFailure<'_>) -> PersistFailure {
        PersistFailure {
            kind: failure.kind,
            error: failure.os_error.to_string(),
            path: failure.path.to_path_buf(),
            first_error: failure.first_error.map(str::to_string),
        }
    }
}

/// The envelope's `persist` field (DF2, DF3a, DF4). Absent when the save went
/// through without the reserve, so the wire format of a healthy call is
/// unchanged.
///
/// Wire shapes (the `ok`/`kind` pair is what an agent branches on):
///
/// * `{"ok": true, "used_reserve": true, "kind": "disk_full"}` - the save worked
///   on the reserve's space; the disk is full.
/// * `{"ok": false, "kind": "disk_full" | "io", "error", "path"}` plus
///   `"first_error"` when a retry failed too and `"redelivery": true` when
///   something is at risk - the save failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "PersistWire", try_from = "PersistWire")]
pub enum PersistNote {
    /// DF4: the reserve was spent and the retry saved the tick.
    ReserveSpent,
    /// DF1/DF2: the tick is answered but not saved.
    NotSaved {
        failure: PersistFailure,
        /// DF3a: the envelope has events, or a terminal status (fired, expired,
        /// cancelled) that was not saved, so the same result may come again.
        redelivery: bool,
    },
}

/// The wire form of [`PersistNote`]: one flat object, converted at the edge so
/// the Rust type cannot hold a state the wire cannot express (an `ok: true`
/// with an `error`).
#[derive(Serialize, Deserialize)]
struct PersistWire {
    ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    used_reserve: Option<bool>,
    kind: FailureKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    redelivery: Option<bool>,
}

impl From<PersistNote> for PersistWire {
    fn from(note: PersistNote) -> PersistWire {
        match note {
            PersistNote::ReserveSpent => PersistWire {
                ok: true,
                used_reserve: Some(true),
                kind: FailureKind::DiskFull,
                error: None,
                path: None,
                first_error: None,
                redelivery: None,
            },
            PersistNote::NotSaved { failure, redelivery } => PersistWire {
                ok: false,
                used_reserve: None,
                kind: failure.kind,
                error: Some(failure.error),
                path: Some(failure.path),
                first_error: failure.first_error,
                redelivery: redelivery.then_some(true),
            },
        }
    }
}

impl TryFrom<PersistWire> for PersistNote {
    type Error = String;

    fn try_from(wire: PersistWire) -> Result<PersistNote, String> {
        if wire.ok {
            return match (wire.used_reserve, wire.kind) {
                (Some(true), FailureKind::DiskFull) => Ok(PersistNote::ReserveSpent),
                _ => Err("persist.ok = true must say used_reserve = true and kind = disk_full".to_string()),
            };
        }
        let (Some(error), Some(path)) = (wire.error, wire.path) else {
            return Err("persist.ok = false needs `error` and `path`".to_string());
        };
        Ok(PersistNote::NotSaved {
            failure: PersistFailure { kind: wire.kind, error, path, first_error: wire.first_error },
            redelivery: wire.redelivery.unwrap_or(false),
        })
    }
}

/// S5 / DF2a: a covered watch other than the one the envelope describes whose
/// save failed in this call. Exactly these four keys on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecondaryFailure {
    pub watch_id: WatchId,
    pub kind: FailureKind,
    pub error: String,
    pub path: PathBuf,
}

/// A same-session call shown as information only to an orchestrator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Peer {
    pub watch_id: WatchId,
    pub kind: crate::peers::PeerKind,
    pub mode: crate::peers::PeerMode,
    pub expect_s: Option<u64>,
    pub waited_s: u64,
    pub inputs: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    /// V8: the watch every watch field below describes.
    pub watch_id: WatchId,
    pub status: WatchStatus,
    pub now: Timestamp,
    pub tick: u64,
    pub session_ticks: u64,
    pub elapsed_s: u64,
    pub deadline_in_s: u64,
    /// Seconds actually waited; only on blocking returns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waited_s: Option<u64>,
    /// The clamped ceiling used (D9); only on blocking returns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_s: Option<u64>,
    pub events: Vec<Event>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub peers: Vec<Peer>,
    pub digest: String,
    pub judge_status: JudgeStatus,
    pub next: Next,
    /// X1: only on a no-id return where other covered watches finished too;
    /// absent from the wire otherwise (a quiet envelope stays small).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub others: Vec<OtherWatch>,
    /// DF2, DF4: how this call's save went, when it did not simply work. Absent
    /// from the wire on a healthy call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persist: Option<PersistNote>,
    /// S5: every other covered watch whose save failed in this call; absent
    /// when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub persist_failures: Vec<SecondaryFailure>,
    /// AI3: how the call window was chosen. Only blocking returns (a
    /// keepalive); absent from status and cancel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<CacheNote>,
    /// AI4: how long this call waited and how long the watch has lived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clock: Option<ClockNote>,
    /// Advisories (SPEC "Advisories"): what the operator's rules say to do
    /// now. Only on blocking returns, and only when advisories are on; an empty
    /// list means "on, nothing configured".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advice: Option<Vec<crate::advisory_eval::Advice>>,
    /// Present only when the caller is in a configured reminder scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reminders: Option<Vec<crate::reminder::ReminderNotice>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reminders_error: Option<String>,
    /// One-time notices (SPEC "Notices") newly delivered to this agent session
    /// by this return; absent when there are none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notices: Vec<crate::notice::DeliveredNotice>,
    /// Present when `notices` were keyed to one process run, not to an agent session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notices_note: Option<String>,
    /// Why notices could not be checked (an unreadable state directory).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notices_error: Option<String>,
    /// W46-K4: absent unless the hold contains classed items.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap: Option<crate::cap::CapStatus>,
    /// W46 S3: why `cap` is absent from a hold with classed items (cap.json
    /// cannot be read); names `vigil cap reset`. Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap_error: Option<String>,
}

impl Envelope {
    /// Compact presentation of the same return. Operator instructions remain
    /// intact; whitespace is flattened so probe text cannot create extra lines.
    pub fn brief(&self) -> String {
        fn line(text: &str) -> String { text.split_whitespace().collect::<Vec<_>>().join(" ") }
        fn joined(parts: Vec<String>) -> String { if parts.is_empty() { "none".into() } else { parts.join("; ") } }
        let mut actions = Vec::new();
        let mut notes = Vec::new();
        for event in &self.events {
            let text = if let Some(crate::watch::EventDetail::Attention { log_line: Some(log_line), .. }) = &event.detail {
                format!("{}: item ended: {}: {}", event.watch_id, line(&event.input), log_line.replace('\r', "\\r"))
            } else {
                format!("{}: {}", event.watch_id, line(&event.summary))
            };
            let text = if event.redelivered { format!("{text} [redelivered]") } else { text };
            if event.is_note() { notes.push(text); } else { actions.push(text); }
        }
        let next = match self.next {
            Next::CallKeepaliveAgain => "call keepalive again",
            Next::ActOnEvents => "act on events",
            Next::WatchEnded => "watch ended; create a new watch if still needed",
        };
        let mut hud = Vec::new();
        let advice = match &self.advice {
            None => "off".into(),
            Some(entries) => joined(entries.iter().map(|entry| {
                let value = entry.value.map(|v| format!(" {v}")).unwrap_or_default();
                format!("{}{value}: {}", line(&entry.id), line(&entry.message))
            }).collect()),
        };
        hud.push(format!("advice: {advice}"));
        for reminder in self.reminders.iter().flatten() {
            hud.push(format!("reminder: {}", line(&serde_json::to_string(reminder).unwrap_or_default())));
        }
        if let Some(error) = &self.reminders_error { hud.push(format!("reminders error: {}", line(error))); }
        for notice in &self.notices { hud.push(format!("notice {}: {}", line(&notice.id), line(&notice.message))); }
        if let Some(note) = &self.notices_note { hud.push(format!("notices: {}", line(note))); }
        if let Some(error) = &self.notices_error { hud.push(format!("notices error: {}", line(error))); }
        if let Some(note) = &self.persist { hud.push(format!("persist: {}", serde_json::to_string(note).unwrap_or_default())); }
        for failure in &self.persist_failures { hud.push(format!("persist: {}: {}", failure.watch_id, line(&failure.error))); }
        if let Some(error) = &self.cap_error { hud.push(format!("cap: {}", line(error))); }
        if let Some(cap) = &self.cap { hud.push(format!("cap: {}", serde_json::to_string(cap).unwrap_or_default())); }
        for other in &self.others { hud.push(format!("{}: {:?}", other.watch_id, other.status)); }
        if let Some(cache) = &self.cache { hud.push(format!("cache: {:?} {}s", cache.ttl, cache.interval_s)); }
        format!("act: {} · notes: {} · status: {:?} · waited: {}s · next: {next}\n{}",
            joined(actions), joined(notes), self.status, self.waited_s.unwrap_or(0), hud.join(" · "))
    }
}

/// The envelope's `clock` (AI4). `since_last_call_s` is always present on the
/// wire, `null` on the first call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockNote {
    /// Seconds this call waited.
    pub waited_s: u64,
    /// Seconds since the watch was created (A13: equals `elapsed_s`).
    pub watch_age_s: u64,
    /// Seconds since the previous envelope this watch returned; `None` on the
    /// first call.
    pub since_last_call_s: Option<u64>,
    /// One plain line for the agent, see [`clock_summary`].
    pub summary: String,
}

impl ClockNote {
    pub fn new(waited_s: u64, watch_age_s: u64, since_last_call_s: Option<u64>) -> ClockNote {
        ClockNote { waited_s, watch_age_s, since_last_call_s, summary: clock_summary(waited_s, watch_age_s, since_last_call_s) }
    }
}

impl Envelope {
    /// Did the save behind this envelope fail (`persist.ok = false`)?
    pub fn save_failed(&self) -> bool {
        matches!(self.persist, Some(PersistNote::NotSaved { .. }))
    }
}

/// AI4 (A14): the one-line `clock.summary`, e.g.
/// `waited 55m 0s this call; watching for 2h 10m; last call 55m ago`.
/// `waited` and `watching for` use `Ns` / `Mm Ss` / `Hh Mm`; `last call` uses
/// the same tiers with the seconds dropped from a minute up, and says
/// `first call` when `since_last_call_s` is `None`.
pub fn clock_summary(waited_s: u64, watch_age_s: u64, since_last_call_s: Option<u64>) -> String {
    let last = match since_last_call_s {
        None => "first call".to_string(),
        Some(seconds) if seconds < 60 => format!("last call {seconds}s ago"),
        Some(seconds) if seconds < 3600 => format!("last call {}m ago", seconds / 60),
        Some(seconds) => format!("last call {}h {}m ago", seconds / 3600, seconds % 3600 / 60),
    };
    format!("waited {} this call; watching for {}; {last}", format_span(waited_s), format_span(watch_age_s))
}

/// `45s` under a minute, `4m 30s` under an hour, `2h 10m` from an hour (A14).
pub fn format_span(seconds: u64) -> String {
    match seconds {
        0..=59 => format!("{seconds}s"),
        60..=3599 => format!("{}m {}s", seconds / 60, seconds % 60),
        _ => format!("{}h {}m", seconds / 3600, seconds % 3600 / 60),
    }
}

/// Cut `digest` so the WHOLE result, `DIGEST_CUT_MARKER` included, is at most
/// `max_bytes` (V27, S27). A digest that already fits is returned untouched
/// and unmarked. Otherwise keep the newest end on a UTF-8 boundary and append
/// the marker (R6). When `max_bytes` is smaller than the marker there is no
/// room to say so: the result still obeys the bound (see `.red-report.md`).
pub fn cut_digest(digest: &str, max_bytes: usize) -> String {
    if digest.len() <= max_bytes {
        return digest.to_string();
    }
    if max_bytes < DIGEST_CUT_MARKER.len() {
        // No room to say so; the bound still holds (ASCII, so any prefix is valid).
        return DIGEST_CUT_MARKER[..max_bytes].to_string();
    }
    // Content, a newline separator, then the marker, all inside max_bytes.
    let room = max_bytes - DIGEST_CUT_MARKER.len();
    if room < 2 {
        return DIGEST_CUT_MARKER.to_string();
    }
    let mut start = digest.len() - (room - 1);
    while !digest.is_char_boundary(start) {
        start += 1;
    }
    format!("{}\n{DIGEST_CUT_MARKER}", &digest[start..])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{spec_instant, wid};
    use serde_json::json;

    fn quiet(max_s: Option<u64>) -> Envelope {
        Envelope {
            watch_id: wid(&"w".repeat(64)),
            status: WatchStatus::Pending,
            now: spec_instant(),
            tick: 99_999,
            session_ticks: 99_999,
            elapsed_s: 604_800,
            deadline_in_s: 604_800,
            waited_s: max_s,
            max_s,
            events: vec![],
            peers: vec![],
            digest: String::new(),
            judge_status: JudgeStatus::Skipped,
            next: Next::CallKeepaliveAgain,
            others: vec![],
            persist: None,
            persist_failures: vec![],
            cache: None,
            clock: None,
            advice: None,
            reminders: None,
            reminders_error: None,
            notices: Vec::new(),
            notices_note: None,
            notices_error: None,
            cap: None,
            cap_error: None,
        }
    }

    #[test]
    fn the_clock_summary_reproduces_the_spec_example_and_the_tier_boundaries() {
        // why: AI4 gives one example line: `waited 55m 0s this call; watching
        //      for 2h 10m; last call 55m ago`. Inputs that make it: waited
        //      3300 s = 55m 0s; age 7800 s = 2h 10m; since 3300 s = 55m (A14:
        //      seconds dropped for "last call"). More goldens, each worked by
        //      hand (A14 tiers: <60 s `Ns`; <3600 s `Mm Ss`; else `Hh Mm`):
        //        270 s            -> 4m 30s     (the default window)
        //        45 s             -> 45s
        //        59 / 60 s        -> 59s / 1m 0s
        //        3599 / 3600 s    -> 59m 59s / 1h 0m
        //        since 3 s        -> 3s ago ; 59 -> 59s ago ; 60 -> 1m ago ; 119 -> 1m ago
        //        since 3660 s     -> 1h 1m ago
        //        since None       -> first call
        //      One line only: no newline in any of them.
        // proves: CLAIM(AI4)
        assert_eq!(clock_summary(3300, 7800, Some(3300)), "waited 55m 0s this call; watching for 2h 10m; last call 55m ago");
        assert_eq!(clock_summary(270, 270, None), "waited 4m 30s this call; watching for 4m 30s; first call");
        assert_eq!(clock_summary(45, 45, Some(3)), "waited 45s this call; watching for 45s; last call 3s ago");
        assert_eq!(clock_summary(59, 60, Some(59)), "waited 59s this call; watching for 1m 0s; last call 59s ago");
        assert_eq!(clock_summary(60, 3599, Some(60)), "waited 1m 0s this call; watching for 59m 59s; last call 1m ago");
        assert_eq!(clock_summary(3599, 3600, Some(119)), "waited 59m 59s this call; watching for 1h 0m; last call 1m ago");
        assert_eq!(clock_summary(3600, 3600, Some(3660)), "waited 1h 0m this call; watching for 1h 0m; last call 1h 1m ago");
        for line in [clock_summary(3300, 7800, Some(3300)), clock_summary(0, 0, None)] {
            assert!(!line.contains('\n'), "{line:?}");
        }
    }

    #[test]
    fn digest_under_the_limit_is_returned_untouched() {
        // why: SPEC "Envelope": only an over-limit digest is cut, and only a
        //      cut digest says so. A digest of exactly the limit fits (V27:
        //      the bound is inclusive); one byte more does not.
        // proves: CLAIM(digest-cut)
        assert_eq!(cut_digest("short digest", 8192), "short digest");
        assert!(!cut_digest("short digest", 8192).contains(DIGEST_CUT_MARKER));
        let exact = "x".repeat(40);
        assert_eq!(cut_digest(&exact, 40), exact, "len == limit is not cut");
        let over = "x".repeat(41);
        let cut = cut_digest(&over, 40);
        assert!(cut.ends_with(DIGEST_CUT_MARKER) && cut.len() <= 40, "{cut:?}");
    }

    #[test]
    fn digest_over_the_limit_is_cut_keeps_the_tail_and_the_whole_result_obeys_the_limit() {
        // why: SPEC "Envelope" + V27 (S27): digest "Bounded by
        //      VIGIL_DIGEST_MAX_BYTES ... If cut, say so", and the bound
        //      INCLUDES the `[digest cut]` marker (the old rule allowed
        //      max + marker + 1). Limit 20, marker 12 bytes -> at most 8 bytes
        //      (7 with a newline separator) of content: the end "xxx-tail"
        //      (or "xx-tail") must survive, the head must not.
        // proves: CLAIM(digest-cut)
        let digest = format!("head-{}-tail", "x".repeat(100));
        let cut = cut_digest(&digest, 20);
        assert!(cut.ends_with(DIGEST_CUT_MARKER), "{cut:?}");
        assert!(cut.contains("-tail"), "{cut:?}");
        assert!(!cut.contains("head-"));
        assert!(cut.len() <= 20, "{} bytes: {cut:?}", cut.len());
    }

    #[test]
    fn digest_bound_holds_for_every_tiny_limit() {
        // why: V27 (S27): "including tiny limits". For limits 0..=40 over a
        //      multi-byte digest the result NEVER exceeds the limit. From the
        //      marker's own length (12) up it ends with the marker; with room
        //      for a separator plus one char (14) it also keeps the final
        //      char. Below 12 there is no room for the marker, only the
        //      bound is promised (flagged in .red-report.md).
        // proves: CLAIM(digest-cut)
        let digest = format!("{}END", "é".repeat(60));
        for limit in 0..=40usize {
            let cut = cut_digest(&digest, limit);
            assert!(cut.len() <= limit, "limit {limit}: {} bytes {cut:?}", cut.len());
            if limit >= DIGEST_CUT_MARKER.len() {
                assert!(cut.ends_with(DIGEST_CUT_MARKER), "limit {limit}: {cut:?}");
            }
            if limit >= DIGEST_CUT_MARKER.len() + 4 {
                assert!(cut.contains("END"), "limit {limit}: newest content must survive: {cut:?}");
            }
        }
        assert_eq!(cut_digest(&digest, 0), "");
    }

    #[test]
    fn digest_cut_respects_utf8_boundaries() {
        // why: the cut must never split a multi-byte char. 50 x "é" (2 bytes)
        //      with max 25 and a 12-byte marker leaves 13 bytes (12 if a
        //      1-byte separator is used) -> the largest even count is 12
        //      bytes = 6 chars either way.
        let cut = cut_digest(&"é".repeat(50), 25);
        assert!(cut.len() <= 25, "{} bytes", cut.len());
        let kept = cut.replace(DIGEST_CUT_MARKER, "");
        let kept = kept.trim();
        assert!(kept.chars().all(|c| c == 'é'));
        assert_eq!(kept.len(), 12);
    }

    #[test]
    fn pending_envelope_has_exactly_the_spec_fields_and_wire_strings() {
        // why: parity with SPEC "Envelope" + V8 (watch_id) + V26 (max_s,
        //      waited_s): field names, `now` format, judge_status strings, and
        //      that waited_s/max_s appear on blocking returns only.
        // proves: CLAIM(envelope-format)
        let value = serde_json::to_value(quiet(Some(270))).unwrap();
        let mut keys: Vec<&str> = value.as_object().unwrap().keys().map(|k| k.as_str()).collect();
        keys.sort();
        assert_eq!(
            keys,
            vec!["deadline_in_s", "digest", "elapsed_s", "events", "judge_status", "max_s", "next", "now",
                 "session_ticks", "status", "tick", "waited_s", "watch_id"]
        );
        assert_eq!(value["watch_id"], "w".repeat(64));
        assert_eq!(value["now"], "2026-10-29T14:03:11Z");
        assert_eq!(value["status"], "pending");
        assert_eq!(value["judge_status"], "skipped");
        assert_eq!(value["events"], json!([]));
        let quiet_non_blocking = serde_json::to_value(quiet(None)).unwrap();
        assert!(quiet_non_blocking.get("waited_s").is_none() && quiet_non_blocking.get("max_s").is_none());
    }

    #[test]
    fn next_has_exactly_the_three_wire_strings() {
        // why: V20 (S20): three exact wire values, asserted as literals (not
        //      "differs from pending"). The expired/cancelled text is the
        //      terminal instruction the agent loop stops on.
        // proves: CLAIM(next-strings)
        assert_eq!(serde_json::to_value(Next::CallKeepaliveAgain).unwrap(), "call keepalive again");
        assert_eq!(serde_json::to_value(Next::ActOnEvents).unwrap(), "act on events");
        assert_eq!(
            serde_json::to_value(Next::WatchEnded).unwrap(),
            "watch ended; create a new watch if still needed"
        );
        for literal in ["call keepalive again", "act on events", "watch ended; create a new watch if still needed"] {
            let parsed: Next = serde_json::from_value(json!(literal)).unwrap();
            assert_eq!(serde_json::to_value(parsed).unwrap(), literal, "round trip of {literal:?}");
        }
        assert!(serde_json::from_value::<Next>(json!("call keepalive")).is_err());
    }

    #[test]
    fn a_quiet_pending_envelope_is_small() {
        // why: SPEC "Envelope": a quiet hour costs "a few hundred tokens per
        //      tick". Derivation: worst case with a 64-byte watch_id and
        //      5-6 digit counters serializes to 310 bytes (computed by
        //      serializing the struct below in a scratch script); bound 400
        //      fails if a digest or event sneaks in.
        // proves: CLAIM(quiet-envelope-small)
        let text = serde_json::to_string(&quiet(Some(270))).unwrap();
        assert!(text.len() < 400, "{} bytes: {text}", text.len());
    }

    #[test]
    fn others_has_exactly_the_x1_wire_shape_and_is_absent_when_empty() {
        // why: X1: `others: [{watch_id, status, event_ids}]`, literal field
        //      names and the lowercase status strings, parsed from a literal
        //      (not derived from the serializer) so a rename on either side
        //      fails. It must also be ABSENT from the wire when empty, or every
        //      quiet envelope grows (see the size test below and the exact-keys
        //      test above, which does not list it).
        // proves: CLAIM(envelope-others)
        let literal = json!({"watch_id": "d-exp", "status": "expired", "event_ids": []});
        let parsed: OtherWatch = serde_json::from_value(literal.clone()).unwrap();
        assert_eq!((parsed.watch_id.as_str(), parsed.status, parsed.event_ids.len()), ("d-exp", WatchStatus::Expired, 0));
        assert_eq!(serde_json::to_value(&parsed).unwrap(), literal);
        let fired: OtherWatch = serde_json::from_value(json!({"watch_id": "b", "status": "fired", "event_ids": ["b:3:0", "b:3:1"]})).unwrap();
        assert_eq!(fired.event_ids, vec!["b:3:0".to_string(), "b:3:1".to_string()]);

        let mut envelope = quiet(Some(270));
        assert!(serde_json::to_value(&envelope).unwrap().get("others").is_none());
        envelope.others = vec![parsed.clone(), fired];
        let wire = serde_json::to_value(&envelope).unwrap();
        assert_eq!(wire["others"][0], literal);
        assert_eq!(wire["others"].as_array().unwrap().len(), 2);
        let back: Envelope = serde_json::from_value(wire).unwrap();
        assert_eq!(back, envelope);
        let without: Envelope = serde_json::from_value(serde_json::to_value(quiet(None)).unwrap()).unwrap();
        assert!(without.others.is_empty(), "a missing `others` reads as empty");
    }
}
