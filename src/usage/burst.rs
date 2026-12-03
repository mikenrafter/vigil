use std::time::Duration;

use crate::clock::Timestamp;

use super::{WindowEstimate, WindowSample, burn_rate, exhaustion, latest_instance};

/// Account usage and attributed spend through the same observation time.
/// Attributed spend is cumulative within the reset instance. It includes spend
/// already incurred by sessions that have since ended.
#[derive(Clone, Copy)]
pub(crate) struct BurstSample {
    pub(crate) window: WindowSample,
    pub(crate) attributed_used_pct: f32,
}

/// Background estimate from an earlier poll of the same reset instance.
#[derive(Clone, Copy)]
pub(crate) struct PriorBackground {
    pub(crate) at: Timestamp,
    pub(crate) pct_per_hour: f32,
}

#[derive(Debug, PartialEq)]
pub(crate) struct BurnInterval {
    pub(crate) lower_pct_per_hour: f32,
    pub(crate) upper_pct_per_hour: f32,
}

#[derive(Debug, PartialEq)]
pub(crate) struct BurstEstimate {
    pub(crate) window: WindowEstimate,
    pub(crate) background_pct_per_hour: Option<f32>,
    pub(crate) burn_interval: Option<BurnInterval>,
}

/// One 240-second poll: the default background half-life (spec R3 floor).
const DEFAULT_HALF_LIFE: Duration = Duration::from_secs(240);

/// Forecasts the window with bursts factored out (UWT-5a, R3, R5): burn is
/// the live sessions' current rates plus an unattributed background, and only
/// the background carries over between polls and falls off.
///
/// `samples` may come in any order; the chronologically latest reset instance
/// is used, as in [`super::estimate`]. `lookback` is the short span.
/// `live_rates` are the current per-session rates (percentage points per
/// hour, finite and nonnegative) of the sessions slice 3 found live at this
/// poll. `prior_background` must come from an earlier poll of the same reset
/// instance; the caller owns that check. `half_life` defaults to one
/// 240-second poll; a zero half-life carries nothing over.
///
/// Returns `None` only for an empty `samples`. Background and burn are `None`
/// when the instance has no fitted span and there is no prior background.
/// Exhaustion follows the estimator's rounding and reset rules. Mating part:
/// [`super::estimate`], whose pace this replaces for windows with attribution
/// (an intentional difference from usagewindow: burst handling).
pub(crate) fn estimate_burst(
    samples: &[BurstSample],
    lookback: Duration,
    live_rates: &[f64],
    prior_background: Option<PriorBackground>,
    half_life: Option<Duration>,
) -> Option<BurstEstimate> {
    let windows: Vec<WindowSample> = samples.iter().map(|sample| sample.window).collect();
    let instance = latest_instance(&windows);
    let latest = *instance.last()?;
    // CLAIM(background-excludes-attributed-spend): background is fitted on
    // account usage less the spend attributed through the same observation,
    // including sessions that have since ended, so a past burst never shows
    // up as background [spec UWT-5a; burst-red.report.md;
    // ended_sessions_leave_the_forecast_within_one_poll].
    // ↳ CLAIM(background-excludes-attributed-spend)
    // tq-mutant M-151 wrong-constant assumes=A-51 killed-by=ended_sessions_leave_the_forecast_within_one_poll
    // | let residuals: Vec<WindowSample> = samples.iter().map(|sample| WindowSample { used_pct: sample.window.used_pct - (live_rates.iter().sum::<f64>() * sample.window.at.secs_since(latest.at) as f64 / 3600.0) as f32, ..sample.window }).collect();
    let residuals: Vec<WindowSample> = samples.iter().map(|sample| WindowSample { used_pct: sample.window.used_pct - sample.attributed_used_pct, ..sample.window }).collect();
    let residual_instance = latest_instance(&residuals);
    let short = burn_rate(&residual_instance, lookback);
    let whole = burn_rate(&residual_instance, latest.at.duration_since(residual_instance.first()?.at));
    // CLAIM(burst-window-exhaustion): the fresh background is the greater of
    // the short and whole-instance residual rates, whichever is known, as
    // CLAIM(faster-rate) picks the estimator's pace, clamped at zero; burn is
    // that background plus live burn, and exhaustion is projected from burn
    // with the estimator's rounding and reset rules [spec §4, UWT-5a;
    // exhaustion_uses_the_faster_background_span_plus_live_burn].
    // ↳ CLAIM(burst-window-exhaustion)
    let fresh = match (short, whole) {
        // tq-mutant M-153 wrong-fallback assumes=A-53 killed-by=exhaustion_uses_the_faster_background_span_plus_live_burn
        // | (Some(short), Some(_)) => Some(short),
        (Some(short), Some(whole)) if whole > short => Some(whole),
        // tq-mutant M-154 wrong-fallback assumes=A-54 killed-by=exhaustion_uses_the_faster_background_span_plus_live_burn
        // | (Some(_), Some(whole)) => Some(whole),
        (Some(short), Some(_)) => Some(short),
        (short, whole) => short.or(whole),
    }
    // tq-mutant M-161 wrong-constant assumes=A-61 killed-by=over_attribution_cannot_consume_live_burn
    // | .map(|rate| rate);
    .map(|rate| rate.max(0.0));
    let factor = prior_background.map(|prior| decay_factor(prior.at, latest.at, half_life.unwrap_or(DEFAULT_HALF_LIFE)));
    let decayed = prior_background.zip(factor).map(|(prior, factor)| prior.pct_per_hour * factor);
    let floor = fresh.unwrap_or(0.0);
    // CLAIM(background-refit): a fresh fit at or above the decayed prior
    // replaces it at once; only a lower fit lets the prior fall off, with the
    // fresh fit as its floor [spec R5 floor; an_unattributed_jump_is_fitted_on_the_next_poll,
    // decay_scales_only_background_and_carries_an_interval].
    // ↳ CLAIM(background-refit)
    let (background, decaying) = match decayed {
        Some(decayed) if decayed > floor => (Some(decayed), true),
        // tq-mutant M-152 wrong-fallback assumes=A-52 killed-by=an_unattributed_jump_is_fitted_on_the_next_poll
        // | _ => (fresh.zip(decayed).map(|(fresh, decayed)| (fresh + decayed) / 2.0).or(fresh).or(decayed), false),
        _ => (fresh.or(decayed), false),
    };
    // CLAIM(live-burst-rate): live burn is the sum of the rates supplied for
    // this poll's live sessions, at their current pace; an ended session is
    // simply absent [spec R3 floor; ended_sessions_leave_the_forecast_within_one_poll].
    // ↳ CLAIM(live-burst-rate)
    // tq-mutant M-150 wrong-constant assumes=A-50 killed-by=ended_sessions_leave_the_forecast_within_one_poll
    // | let attributed: Vec<WindowSample> = samples.iter().map(|sample| WindowSample { used_pct: sample.attributed_used_pct, ..sample.window }).collect();
    // | let live: f64 = burn_rate(&latest_instance(&attributed), lookback).map_or(0.0, f64::from);
    let live: f64 = live_rates.iter().sum();
    // CLAIM(background-only-decay): falloff applies to the background term
    // only; live burn is never decayed [spec UWT-5a;
    // decay_scales_only_background_and_carries_an_interval].
    // ↳ CLAIM(background-only-decay)
    // tq-mutant M-156 wrong-constant assumes=A-56 killed-by=decay_scales_only_background_and_carries_an_interval
    // | let with_live = |background: f32| ((f64::from(background) + live) * f64::from(factor.unwrap_or(1.0))) as f32;
    let with_live = |background: f32| (f64::from(background) + live) as f32;
    let burn_pct_per_hour = background.map(with_live);
    // CLAIM(decaying-burn-interval): while the background decays, burn lies
    // between live burn plus the fresh fit (the background has already fallen
    // to it) and live burn plus the undecayed prior (it has not fallen at
    // all). Both are finite for finite inputs, and strictly ordered because
    // prior ≥ decayed prior > fresh fit [spec UWT-6 "confidence interval";
    // decay_scales_only_background_and_carries_an_interval].
    // ↳ CLAIM(decaying-burn-interval)
    // tq-mutant M-158 constant-result assumes=A-58 killed-by=decay_scales_only_background_and_carries_an_interval
    // | let burn_interval = prior_background.filter(|_| decaying && false).map(|prior| BurnInterval {
    let burn_interval = prior_background.filter(|_| decaying).map(|prior| BurnInterval {
        lower_pct_per_hour: with_live(floor),
        upper_pct_per_hour: with_live(prior.pct_per_hour),
    });
    // ↳ CLAIM(burst-window-exhaustion)
    // tq-mutant M-155 wrong-constant assumes=A-55 killed-by=exhaustion_uses_the_faster_background_span_plus_live_burn
    // | let exhausts_at = super::estimate(&windows, lookback).and_then(|raw| raw.exhausts_at);
    let exhausts_at = burn_pct_per_hour.and_then(|rate| exhaustion(&instance, rate));
    Some(BurstEstimate {
        window: WindowEstimate {
            remaining_pct: 100.0 - latest.used_pct,
            resets_at: latest.resets_at,
            burn_pct_per_hour,
            exhausts_at,
        },
        background_pct_per_hour: background,
        burn_interval,
    })
}

/// The fraction of a background left from `from` to `to` under exponential
/// falloff: 1 at no elapsed time, never above 1 (a prior later than `to` is
/// not grown back), and 0 for a zero half-life.
fn decay_factor(from: Timestamp, to: Timestamp, half_life: Duration) -> f32 {
    if half_life.is_zero() {
        return 0.0;
    }
    let elapsed_s = to.secs_since(from).max(0) as f64;
    // tq-mutant M-157 wrong-constant assumes=A-57 killed-by=decay_scales_only_background_and_carries_an_interval
    // | let halvings = elapsed_s / DEFAULT_HALF_LIFE.as_secs_f64();
    let halvings = elapsed_s / half_life.as_secs_f64();
    0.5f64.powf(halvings) as f32
}

#[cfg(test)]
mod tests;
