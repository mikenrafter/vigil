use std::time::Duration;

use crate::clock::Timestamp;

use super::{WindowEstimate, WindowSample};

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

/// `live_rates` contains the current per-session rates selected by attribution.
/// `half_life` defaults to one 240-second poll interval.
pub(crate) fn estimate_burst(
    samples: &[BurstSample],
    _lookback: Duration,
    _live_rates: &[f64],
    _prior_background: Option<PriorBackground>,
    _half_life: Option<Duration>,
) -> Option<BurstEstimate> {
    let latest = samples.last()?.window;
    Some(BurstEstimate {
        window: WindowEstimate {
            remaining_pct: 100.0 - latest.used_pct,
            resets_at: latest.resets_at,
            burn_pct_per_hour: None,
            exhausts_at: None,
        },
        background_pct_per_hour: None,
        burn_interval: None,
    })
}

#[cfg(test)]
mod tests;
