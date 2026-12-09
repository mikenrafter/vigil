//! Estimates for one provider, account, and usage window.
//!
//! A port of usagewindow's uw-policy `segment_blocks`, `burn_rate_pct_per_hour`
//! and `projected_exhaustion_with_lookback` at pin 4d46bb27. That pin's answers
//! on five recorded provider series are frozen in
//! `tests/fixtures/usage_estimates.json`; the fixture is the parity oracle.
//! The one deliberate change is the pace: the greater of the short-lookback
//! rate and the whole-instance rate (see CLAIM(faster-rate)).
//!
//! Pure: no I/O and no clock. The caller keeps the samples and picks the
//! lookback by window policy.

use crate::clock::Timestamp;
use std::time::Duration;

/// One provider-reported observation of a window.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct WindowSample {
    pub(crate) at: Timestamp,
    pub(crate) used_pct: f32,
    pub(crate) resets_at: Option<Timestamp>,
}

/// The state of a window at its latest observation. `remaining_pct` and
/// `resets_at` are always present; `burn_pct_per_hour` and `exhausts_at` are
/// `None` when the samples cannot support a forecast.
#[derive(Debug, PartialEq, serde::Deserialize)]
pub(crate) struct WindowEstimate {
    pub(crate) remaining_pct: f32,
    pub(crate) resets_at: Option<Timestamp>,
    pub(crate) burn_pct_per_hour: Option<f32>,
    pub(crate) exhausts_at: Option<Timestamp>,
}

/// Estimates the window from `samples`, given in any order, using the
/// chronologically latest reset instance. `lookback` is the short-rate span.
///
/// Returns `None` only for an empty `samples`. A single observation, or the
/// first observation after a reset, gives the current fields with no pace and
/// no exhaustion. Exhaustion is `None` too when the pace is not positive or
/// the forecast falls at or after the instance's reset.
pub(crate) fn estimate(samples: &[WindowSample], lookback: Duration) -> Option<WindowEstimate> {
    let instance = latest_instance(samples);
    let (first, last) = (*instance.first()?, *instance.last()?);
    let short = burn_rate(&instance, lookback);
    let whole = burn_rate(&instance, last.at.duration_since(first.at));
    // CLAIM(faster-rate): the pace is the greater of the short-lookback and
    // whole-instance rates, whichever is known, so a recent slowdown does not
    // hide a fast instance and a recent burst is not averaged away. On a tie
    // the short rate is kept, which gives the same forecast
    // [spec-draft §4 "max(short-run pace, whole-window pace)";
    // the_faster_rate_sets_exhaustion_in_either_direction].
    // ↳ CLAIM(faster-rate)
    // tq-mutant M-103 wrong-fallback assumes=A-03 killed-by=the_faster_rate_sets_exhaustion_in_either_direction
    // | let burn_pct_per_hour = short.or(whole);
    let burn_pct_per_hour = if whole > short { whole } else { short };
    Some(WindowEstimate {
        remaining_pct: 100.0 - last.used_pct,
        resets_at: last.resets_at,
        burn_pct_per_hour,
        exhausts_at: burn_pct_per_hour.and_then(|rate| exhaustion(&instance, rate)),
    })
}

/// CLAIM(reset-tolerance): two observations belong to one window instance when
/// both lack a reset, or their resets differ by at most two minutes, inclusive.
/// Providers jitter the reported reset between polls (by about a second in the
/// Claude capture) [uw-policy `same_window_instance`, `ROLLOVER_TOLERANCE`;
/// the_first_sample_after_a_reset_has_no_forecast,
/// recorded_provider_series_match_the_pinned_policy_answers;
/// the_reset_tolerance_includes_exactly_two_minutes].
fn same_instance(a: Option<Timestamp>, b: Option<Timestamp>) -> bool {
    // tq-mutant M-105 boundary assumes=A-05 killed-by=the_reset_tolerance_includes_exactly_two_minutes
    // | let tolerance = chrono::Duration::seconds(119);
    let tolerance = chrono::Duration::seconds(120);
    // tq-mutant M-102 constant-result assumes=A-02 replaces=5 killed-by=the_first_sample_after_a_reset_has_no_forecast
    // | let _ = (a, b, tolerance);
    // | true
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => (a.0 - b.0).abs() <= tolerance,
        _ => false,
    }
}

/// The observations of the latest instance, oldest first. An instance starts
/// at an observation whose reset is not the same instance as the current
/// instance's first reset, so it is compared with the instance start and not
/// the previous observation: jitter cannot chain across a real reset.
fn latest_instance(samples: &[WindowSample]) -> Vec<WindowSample> {
    let mut ordered = samples.to_vec();
    ordered.sort_by_key(|sample| sample.at);
    let mut instance: Vec<WindowSample> = Vec::new();
    for sample in ordered {
        // ↳ CLAIM(reset-tolerance)
        if instance
            .first()
            .is_some_and(|start| !same_instance(start.resets_at, sample.resets_at))
        {
            instance.clear();
        }
        instance.push(sample);
    }
    instance
}

/// Percentage points used per hour from the latest observation at or before
/// `lookback` ago to the latest observation. `None` when no observation is
/// that old, or the pair fails CLAIM(two-observations).
fn burn_rate(instance: &[WindowSample], lookback: Duration) -> Option<f32> {
    let last = *instance.last()?;
    let cutoff = chrono::Duration::from_std(lookback)
        .ok()
        .and_then(|span| last.at.0.checked_sub_signed(span))?;
    // tq-mutant M-101 wrong-fallback assumes=A-01 replaces=1 killed-by=a_single_sample_leaves_the_forecast_unknown
    // | let anchor = instance.iter().rev().find(|sample| sample.at.0 <= cutoff).copied()
    // |     .unwrap_or(WindowSample { at: Timestamp(cutoff), used_pct: 0.0, resets_at: last.resets_at });
    let anchor = *instance.iter().rev().find(|sample| sample.at.0 <= cutoff)?;
    // CLAIM(two-observations): a rate needs two observations at least one
    // whole second apart whose resets are the same instance. A level alone is
    // not a rate, and observations within an instance can still sit up to four
    // minutes of reset apart [uw-policy `pct_delta_between`;
    // a_single_sample_leaves_the_forecast_unknown].
    let elapsed_secs = last.at.secs_since(anchor.at);
    // ↳ CLAIM(two-observations)
    if elapsed_secs <= 0 || !same_instance(anchor.resets_at, last.resets_at) {
        return None;
    }
    // CLAIM(elapsed-interval): the divisor is the observed interval in whole
    // seconds, truncated as uw-policy does, not the nominal lookback; polls
    // rarely land exactly one lookback apart [uw-policy `pct_delta_between`;
    // recorded_provider_series_match_the_pinned_policy_answers].
    // ↳ CLAIM(elapsed-interval)
    // tq-mutant M-104 wrong-constant assumes=A-04 killed-by=recorded_provider_series_match_the_pinned_policy_answers
    // | let hours = lookback.as_secs_f32() / 3600.0;
    let hours = elapsed_secs as f32 / 3600.0;
    Some((last.used_pct - anchor.used_pct) / hours)
}

/// When the instance runs out at `rate`, measured from the latest observation
/// and rounded up to a whole second.
fn exhaustion(instance: &[WindowSample], rate: f32) -> Option<Timestamp> {
    if rate <= 0.0 || !rate.is_finite() {
        return None;
    }
    let (first, last) = (instance.first()?, instance.last()?);
    let secs = ((100.0 - last.used_pct) / rate * 3600.0).ceil() as i64;
    // A forecast beyond the representable range is no forecast; uw-policy
    // panics there.
    let projected = chrono::Duration::try_seconds(secs)
        .and_then(|span| last.at.0.checked_add_signed(span))
        .map(Timestamp)?;
    // CLAIM(before-reset): a forecast at or after the instance's reset is
    // dropped, because the window refills first. The instance's reset is its
    // first observation's [uw-policy `projected_exhaustion_with_lookback`
    // filters on the block reset; exhaustion_must_precede_the_reset].
    // ↳ CLAIM(before-reset)
    match first.resets_at {
        // tq-mutant M-106 boundary assumes=A-06 killed-by=exhaustion_must_precede_the_reset,adjusted_exhaustion_must_strictly_precede_reset
        // | Some(reset) if projected > reset => None,
        Some(reset) if projected >= reset => None,
        _ => Some(projected),
    }
}

#[cfg(test)]
mod tests;

pub(crate) mod polling;
pub(crate) mod live;
pub(crate) mod report;
pub(crate) mod context;
pub(crate) mod session_burn;

mod burst;
mod forecast;
