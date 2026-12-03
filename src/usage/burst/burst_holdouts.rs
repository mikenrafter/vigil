use super::*;

#[test]
fn over_attribution_cannot_consume_live_burn() {
    // why: transcript conversion can overstate observed spend; negative background must never cancel live burn.
    // proves: CLAIM(background-nonnegative)
    // catches: M-161 permit a negative background residual.
    // reaches: when attributed spend rises by more than the provider reports, then the forecast retains the full live rate.
    let samples = [sample(900, 91.0, 3.0), sample(0, 94.0, 8.0)];
    let result = estimate_burst(&samples, QUARTER_HOUR, &[6.0], None, None).unwrap();
    // Account 12/h minus attributed 20/h is clamped to zero before adding 6/h live.
    assert_eq!(
        (result.background_pct_per_hour, result.window.burn_pct_per_hour, result.window.exhausts_at),
        (Some(0.0), Some(6.0), Some(now().plus_secs(3_600))),
    );
}

#[test]
fn adjusted_exhaustion_must_strictly_precede_reset() {
    // why: the projected exhaustion from adjusted burn inherits the exact reset cutoff.
    // proves: CLAIM(burst-reset-cutoff)
    // catches: M-106 allow adjusted exhaustion at the reset boundary.
    // reaches: when the adjusted point forecast meets reset, then only a reset one second later permits showing it.
    for (reset_delay, projected) in [(1_800, None), (1_801, Some(now().plus_secs(1_800)))] {
        let mut samples = [sample(900, 92.0, 4.0), sample(0, 96.0, 7.0)];
        for sample in &mut samples {
            sample.window.resets_at = Some(now().plus_secs(reset_delay));
        }
        let result = estimate_burst(&samples, QUARTER_HOUR, &[4.0], None, None).unwrap();
        // (4 - 3) points in 15 minutes is 4/h background. With 4/h live,
        // 4 points remaining exhaust in exactly 30 minutes.
        assert_eq!(
            (result.window.burn_pct_per_hour, result.window.exhausts_at),
            (Some(8.0), projected),
        );
    }
}
