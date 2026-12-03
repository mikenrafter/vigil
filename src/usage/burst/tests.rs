use super::*;

const POLL: Duration = Duration::from_secs(240);
const QUARTER_HOUR: Duration = Duration::from_secs(900);

fn now() -> Timestamp {
    crate::testing::at("2026-10-31T12:00:00Z")
}

fn sample(seconds_ago: u64, account_used_pct: f32, attributed_used_pct: f32) -> BurstSample {
    BurstSample {
        window: WindowSample {
            at: now().minus_secs(seconds_ago),
            used_pct: account_used_pct,
            resets_at: Some(now().plus_secs(7_200)),
        },
        attributed_used_pct,
    }
}

fn rate_is(actual: Option<f32>, expected: f32) -> bool {
    // Two rounding steps in the observed percent delta per hour.
    actual.is_some_and(|actual| (actual - expected).abs() <= 2.0 * f32::EPSILON * expected.abs())
}

#[test]
fn ended_sessions_leave_the_forecast_within_one_poll() {
    // why: R3 drops each ended agent within a poll, even while its prior spend
    // is visible in the account's history.
    // proves: CLAIM(live-burst-rate)
    // proves: CLAIM(background-excludes-attributed-spend)
    // catches: M-150 use the historical attributed rate for the live contribution.
    // catches: M-151 subtract only the currently live sum when fitting background.
    // reaches: when slice 3 removes a session from the live rates, then only still-live rates contribute to the forecast.
    let samples = [
        sample(720, 72.0, 4.0),
        sample(480, 76.0, 8.0),
        sample(240, 79.0, 11.0),
        sample(0, 79.0, 11.0),
    ];
    let during = estimate_burst(&samples[..2], POLL, &[30.0, 15.0], None, None).unwrap();
    assert_eq!(
        (during.background_pct_per_hour, during.window.burn_pct_per_hour),
        (Some(0.0), Some(45.0)),
    );

    let after_one = estimate_burst(
        &samples[..3],
        POLL,
        &[15.0],
        Some(PriorBackground {
            at: samples[1].window.at,
            pct_per_hour: during.background_pct_per_hour.unwrap(),
        }),
        None,
    )
    .unwrap();
    assert_eq!(
        (after_one.background_pct_per_hour, after_one.window.burn_pct_per_hour),
        (Some(0.0), Some(15.0)),
    );

    let after_both = estimate_burst(
        &samples,
        POLL,
        &[],
        Some(PriorBackground {
            at: samples[2].window.at,
            pct_per_hour: after_one.background_pct_per_hour.unwrap(),
        }),
        None,
    )
    .unwrap();
    // The account still rose 7 points on the whole span, all attributed.
    assert_eq!(
        (
            after_both.background_pct_per_hour,
            after_both.window.burn_pct_per_hour,
            after_both.window.exhausts_at,
        ),
        (Some(0.0), Some(0.0), None),
    );
}

#[test]
fn an_unattributed_jump_is_fitted_on_the_next_poll() {
    // why: R5 requires new external usage to move the forecast immediately.
    // proves: CLAIM(background-refit)
    // catches: M-152 blend the rising residual with the previous background.
    // reaches: when the account delta doubles and the attributed delta is unchanged, then the new residual is used in full.
    let samples = [
        sample(480, 86.0, 3.0),
        sample(240, 87.5, 3.5),
        sample(0, 90.5, 4.0),
    ];
    let before = estimate_burst(&samples[..2], POLL, &[7.5], None, None).unwrap();
    assert!(rate_is(before.background_pct_per_hour, 15.0));
    let after = estimate_burst(
        &samples,
        POLL,
        &[7.5],
        Some(PriorBackground {
            at: samples[1].window.at,
            pct_per_hour: before.background_pct_per_hour.unwrap(),
        }),
        None,
    )
    .unwrap();

    // 2.5 points in the last four minutes is 37.5/h; the whole span gives 26.25/h.
    assert!(rate_is(after.background_pct_per_hour, 37.5));
    assert!(rate_is(after.window.burn_pct_per_hour, 45.0));
}

#[test]
fn exhaustion_uses_the_faster_background_span_plus_live_burn() {
    // why: preserve the estimator's conservative pace selection for unattributed spend.
    // proves: CLAIM(burst-window-exhaustion)
    // catches: M-153 always choose the short residual.
    // catches: M-154 always choose the whole residual.
    // catches: M-155 project from the raw account rate instead of the adjusted sum.
    // reaches: when the two spans disagree, then the faster residual plus live burn sets exhaustion.
    for (first_used, middle_used, middle_attributed) in [(84.0, 89.5, 5.5), (80.0, 88.0, 3.0)] {
        let samples = [
            sample(3_600, first_used, 2.0),
            sample(900, middle_used, middle_attributed),
            sample(0, 92.0, 6.0),
        ];
        let result = estimate_burst(&samples, QUARTER_HOUR, &[1.0, 3.0], None, None).unwrap();

        // Short/whole residuals are 8/4 and 4/8. Raw short wins both times
        // (10 vs. 8/h and 16 vs. 12/h). With 4/h live, 8 points at 12/h
        // exhaust in 40 minutes.
        assert_eq!(result.background_pct_per_hour, Some(8.0));
        assert_eq!(result.window.burn_pct_per_hour, Some(12.0));
        assert_eq!(result.window.exhausts_at, Some(now().plus_secs(2_400)));
    }
}

#[test]
fn decay_scales_only_background_and_carries_an_interval() {
    // why: falling unattributed burn is uncertain (UWT-6), but live burn continues at its measured pace.
    // proves: CLAIM(background-only-decay)
    // proves: CLAIM(decaying-burn-interval)
    // catches: M-156 decay live and background together.
    // catches: M-157 ignore the configured half-life.
    // catches: M-158 omit the interval while background is decaying.
    // reaches: when a fresh 2/h residual is below the decayed prior background, then the total includes full live burn and a nondegenerate interval.
    let samples = [sample(900, 90.0, 5.0), sample(0, 91.0, 5.5)];
    let prior = Some(PriorBackground {
        at: now().minus_secs(480),
        pct_per_hour: 12.0,
    });

    // The default (240 s) gives two halvings of 12; the 480 s override gives one.
    for (half_life, background) in [(None, 3.0), (Some(Duration::from_secs(480)), 6.0)] {
        let result = estimate_burst(&samples, QUARTER_HOUR, &[8.0], prior, half_life).unwrap();
        let burn = 8.0 + background;
        assert_eq!(result.background_pct_per_hour, Some(background));
        assert_eq!(result.window.burn_pct_per_hour, Some(burn));
        assert!(
            result.burn_interval.as_ref().is_some_and(|interval| {
                interval.lower_pct_per_hour.is_finite()
                    && interval.upper_pct_per_hour.is_finite()
                    && interval.lower_pct_per_hour < interval.upper_pct_per_hour
                    && interval.lower_pct_per_hour <= burn
                    && burn <= interval.upper_pct_per_hour
            }),
        );
    }
}

#[path = "burst_holdouts.rs"]
mod burst_holdouts;
