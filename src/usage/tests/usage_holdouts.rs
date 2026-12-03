use super::*;

#[test]
fn the_reset_tolerance_includes_exactly_two_minutes() {
    // why: rounded provider timestamps can straddle the inclusive tolerance.
    // proves: CLAIM(reset-tolerance)
    // catches: M-105 reduce the inclusive reset tolerance by one second.
    // reaches: when resets are exactly two minutes apart, then both points contribute to the pace.
    let first = sample(0, 30.0, 240);
    let at_boundary = sample(30, 65.0, 242);
    let mut beyond = at_boundary;
    beyond.resets_at = beyond.resets_at.map(|at| at.plus_secs(1));
    assert_eq!(
        (estimate(&[first, at_boundary], LOOKBACK), estimate(&[first, beyond], LOOKBACK)),
        (expected(at_boundary, 35.0, Some(70.0), Some(60)), expected(beyond, 35.0, None, None)),
    );
}

#[test]
fn exhaustion_must_precede_the_reset() {
    // why: an exhaustion timestamp at reset gives no time in an exhausted instance.
    // proves: CLAIM(before-reset)
    // catches: M-106 allow projections on the reset instant.
    // reaches: when the positive pace projects exhaustion at the reset, then exhaustion is absent.
    let first = sample(0, 60.0, 60);
    let equal = sample(30, 80.0, 60);
    let mut later_reset = equal;
    later_reset.resets_at = later_reset.resets_at.map(|at| at.plus_secs(1));
    let mut first_later_reset = first;
    first_later_reset.resets_at = later_reset.resets_at;
    assert_eq!(
        (estimate(&[first, equal], LOOKBACK), estimate(&[first_later_reset, later_reset], LOOKBACK)),
        (expected(equal, 20.0, Some(40.0), None), expected(later_reset, 20.0, Some(40.0), Some(60))),
    );
}
