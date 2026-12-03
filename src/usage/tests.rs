use super::*;
use crate::testing::spec_instant;
use serde::Deserialize;

const LOOKBACK: Duration = Duration::from_secs(30 * 60);

fn sample(minutes: u64, used_pct: f32, reset_minutes: u64) -> WindowSample {
    WindowSample {
        at: spec_instant().plus_secs(minutes * 60),
        used_pct,
        resets_at: Some(spec_instant().plus_secs(reset_minutes * 60)),
    }
}

fn expected(
    last: WindowSample,
    remaining_pct: f32,
    pace: Option<f32>,
    exhaustion_minutes: Option<u64>,
) -> Option<WindowEstimate> {
    Some(WindowEstimate {
        remaining_pct,
        resets_at: last.resets_at,
        burn_pct_per_hour: pace,
        exhausts_at: exhaustion_minutes.map(|minutes| spec_instant().plus_secs(minutes * 60)),
    })
}

#[test]
fn a_single_sample_leaves_the_forecast_unknown() {
    // why: the current 60% used is a level and cannot give an hourly rate by itself.
    // proves: CLAIM(two-observations)
    // catches: M-101 infer a first-point rate from a synthetic zero-usage anchor.
    // reaches: when the window has one observation, then the pace and exhaustion are absent.
    let last = sample(60, 60.0, 300);
    let earlier = sample(30, 50.0, 300);
    assert_eq!(
        (
            estimate(&[last], LOOKBACK),
            estimate(&[earlier, last], LOOKBACK),
        ),
        (
            expected(last, 40.0, None, None),
            expected(last, 40.0, Some(20.0), Some(180)),
        ),
    );
}

#[test]
fn the_first_sample_after_a_reset_has_no_forecast() {
    // why: the reset timestamp identifies a new instance even when used percentage rises.
    // proves: CLAIM(reset-tolerance)
    // catches: M-102 retain the preceding instance's points when the reset moves.
    // reaches: when reset moves across instances, then the newest singleton has no pace or exhaustion.
    let earlier = sample(30, 50.0, 61);
    let same_window = sample(60, 60.0, 61);
    let new_window = sample(60, 60.0, 360);
    let before_change = sample(0, 10.0, 61);
    // Same-instance control is observed just before expiry. Its forecast lands after expiry.
    assert_eq!(
        (
            estimate(&[earlier, new_window, before_change], LOOKBACK),
            estimate(&[earlier, same_window, before_change], LOOKBACK),
        ),
        (
            expected(new_window, 40.0, None, None),
            expected(same_window, 40.0, Some(50.0), None),
        ),
    );
}

#[test]
fn the_faster_rate_sets_exhaustion_in_either_direction() {
    // why: recent acceleration and recent slowdown need opposite picks to forecast conservatively.
    // proves: CLAIM(faster-rate)
    // catches: M-103 prefer the short lookback whenever it has an anchor.
    for (middle_pct, hourly_pace, exhausts_minute) in [(60.0, 40.0, 90), (75.0, 20.0, 120)] {
        // Both series consume 20 points in an hour. Their last halves consume 20 and 5.
        let last = sample(60, 80.0, 300);
        let points = [sample(0, 60.0, 300), sample(30, middle_pct, 300), last];
        assert_eq!(
            estimate(&points, LOOKBACK),
            expected(last, 20.0, Some(hourly_pace), Some(exhausts_minute)),
            "middle sample is {middle_pct}% used",
        );
    }
}

#[derive(Debug, Deserialize)]
struct Capture {
    name: String,
    lookback_minutes: u64,
    samples: Vec<WindowSample>,
    vigil_expected: WindowEstimate,
}

#[test]
fn recorded_provider_series_match_the_pinned_policy_answers() {
    // why: a finite history and real observation intervals exercise rounding beyond hand-picked hours.
    // proves: CLAIM(elapsed-interval)
    // catches: M-104 substitute the nominal lookback duration for the elapsed observation time.
    let captures: Vec<Capture> =
        serde_json::from_str(include_str!("../../tests/fixtures/usage_estimates.json")).unwrap();
    assert_eq!(captures.len(), 5, "Claude, Codex and Gemini capture count");
    for Capture {
        name,
        lookback_minutes,
        samples,
        vigil_expected,
    } in captures
    {
        let lookback = Duration::from_secs(lookback_minutes * 60);
        assert_eq!(estimate(&samples, lookback), Some(vigil_expected), "{name}");
    }
}

mod usage_holdouts;
