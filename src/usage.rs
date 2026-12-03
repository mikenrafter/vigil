//! Estimates for one provider, account, and usage window.

use crate::clock::Timestamp;
use std::time::Duration;

#[derive(Clone, Copy, Debug, serde::Deserialize)]
pub(crate) struct WindowSample {
    pub(crate) at: Timestamp,
    pub(crate) used_pct: f32,
    pub(crate) resets_at: Option<Timestamp>,
}

#[derive(Debug, PartialEq, serde::Deserialize)]
pub(crate) struct WindowEstimate {
    pub(crate) remaining_pct: f32,
    pub(crate) resets_at: Option<Timestamp>,
    pub(crate) burn_pct_per_hour: Option<f32>,
    pub(crate) exhausts_at: Option<Timestamp>,
}

pub(crate) fn estimate(_samples: &[WindowSample], _lookback: Duration) -> Option<WindowEstimate> {
    None
}

#[cfg(test)]
mod tests;
