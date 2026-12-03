use std::path::Path;

use crate::clock::Timestamp;
use crate::usage::polling::Provider;

/// A provider window's observed burn and fixed conversion for this lookback.
pub(crate) struct BurnWindow {
    pub(crate) provider: Provider,
    pub(crate) tokens_per_percent: u64,
    pub(crate) observed_pct_per_hour: f64,
}

/// Hold evidence joined to a transcript by its provider session ID.
pub(crate) struct SessionHold<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) added_at: Timestamp,
    pub(crate) p80_s: Option<u64>,
    pub(crate) ended_at: Option<Timestamp>,
}

#[derive(Debug, PartialEq, serde::Serialize)]
pub(crate) struct SessionBurn {
    pub(crate) session_id: String,
    pub(crate) tokens_per_hour: u64,
    pub(crate) window_pct_per_hour: f64,
    pub(crate) share_of_burn: f64,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct BurnAttribution {
    pub(crate) sessions: Vec<SessionBurn>,
    pub(crate) background_pct_per_hour: f64,
    pub(crate) rate_source: &'static str,
}

/// Attribute a 15-minute lookback for one window. The caller supplies the
/// corresponding account's transcript root and the observed window rate.
pub(crate) fn attribute_sessions(
    _transcripts: &Path,
    _window: BurnWindow,
    _holds: &[SessionHold<'_>],
    _now: Timestamp,
) -> BurnAttribution {
    BurnAttribution {
        sessions: Vec::new(),
        background_pct_per_hour: 0.0,
        rate_source: "",
    }
}

#[cfg(test)]
mod tests;
