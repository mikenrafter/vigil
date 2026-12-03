//! Slice 2 red seam. Usage readers are switched over in slice 4.

use super::WindowSample;
use crate::{clock::Timestamp, store::Store};
use std::{future::Future, io, time::Duration};

#[derive(Clone, Copy, Debug)]
pub(crate) enum Provider {
    Claude,
    Codex,
    Gemini,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Window {
    Rolling(u32),
    Named(String),
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Account<'a> {
    pub(crate) provider: Provider,
    pub(crate) id: &'a str,
}

pub(crate) type ProbeResult = Result<Vec<(Window, WindowSample)>, String>;

pub(crate) fn decode(_provider: Provider, _body: &str, _now: Timestamp) -> ProbeResult {
    Err("probe unavailable".into())
}

pub(crate) async fn probe_command(
    _command: &mut tokio::process::Command,
    _timeout: Duration,
) -> Result<String, String> {
    Err("probe unavailable".into())
}

#[derive(Debug)]
pub(crate) enum Reading {
    Known(WindowSample),
    Unknown(String),
}

pub(crate) const BROKEN_AFTER: u32 = 3;

pub(crate) struct UsageStore {
    store: Store,
}

impl UsageStore {
    pub(crate) fn new(store: Store) -> Self {
        Self { store }
    }

    /// Makes a due poll while a hold is live. Returns a one-time outage line
    /// when this refresh crosses the consecutive-failure threshold.
    pub(crate) async fn refresh<F: Future<Output = ProbeResult>>(
        &self,
        _account: Account<'_>,
        _now: Timestamp,
        _probe: impl FnOnce() -> F,
    ) -> io::Result<Option<String>> {
        let _ = self.store.root();
        Ok(None)
    }

    pub(crate) fn read(&self, _account: Account<'_>, _window: &Window, _now: Timestamp) -> Reading {
        Reading::Unknown("no sample".into())
    }

    /// Up to `limit` newest retained observations, oldest first.
    pub(crate) fn history(
        &self,
        _account: Account<'_>,
        _window: &Window,
        _limit: usize,
    ) -> Vec<WindowSample> {
        Vec::new()
    }
}

#[cfg(test)]
mod tests;
