//! Readers of the stored usage windows: `vigil usage [--json]` and the usage
//! lines of advice. Both read `<root>/usage-state.json` once through
//! [`Vigil::usage_snapshot`] and never start a probe.
//!
//! Mating parts: `main.rs` (the `usage` subcommand), `engine.rs`
//! (`envelope_advice_until` appends [`Vigil::usage_advice`]).

use super::{
    live::DEFAULT_ACCOUNT,
    polling::{Provider, Reading, UsageRow, UsageSnapshot, Window},
};
use crate::{
    advisory_eval::{Advice, AdviceKind},
    clock::Timestamp,
    engine::Vigil,
};
use serde_json::{Value, json};

/// Why a usable provider with nothing stored has no reading.
const NOT_POLLED: &str = "not polled yet";

/// One `windows` row of `vigil usage --json`.
fn row_json(row: &UsageRow) -> Value {
    let (remaining_pct, resets_at, error) = match &row.reading {
        Reading::Known(sample) => (json!(remaining_pct(sample.used_pct)), json!(sample.resets_at.map(rfc3339)), Value::Null),
        Reading::Unknown(reason) => (Value::Null, Value::Null, json!(reason)),
    };
    json!({
        "provider": row.provider,
        "account": row.account,
        "window": row.window,
        "remaining_pct": remaining_pct,
        "resets_at": resets_at,
        "error": error,
    })
}

/// CLAIM(usage-remaining): a window shows the quota left, 100 minus the
/// stored used percentage, to one decimal place [slice 5 contract;
/// usage_reports_percent_left_and_reset_from_fresh_store_in_both_modes].
pub(super) fn remaining_pct(used_pct: f32) -> f64 {
    // ↳ CLAIM(usage-remaining)
    // tq-mutant M-173 wrong-constant assumes=A-73 killed-by=usage_reports_percent_left_and_reset_from_fresh_store_in_both_modes
    // | ((f64::from(used_pct)) * 10.0).round() / 10.0
    ((100.0 - f64::from(used_pct)) * 10.0).round() / 10.0
}

pub(super) fn rfc3339(at: Timestamp) -> String {
    at.0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// `5h`, `7d`, `90m`, or a named window's label.
fn window_label(window: Option<&Window>) -> String {
    match window {
        Some(Window::Rolling(minutes)) if minutes % 1440 == 0 => format!("{}d", minutes / 1440),
        Some(Window::Rolling(minutes)) if minutes % 60 == 0 => format!("{}h", minutes / 60),
        Some(Window::Rolling(minutes)) => format!("{minutes}m"),
        Some(Window::Named(name)) => name.clone(),
        None => "usage".into(),
    }
}

pub(super) fn provider_name(provider: Option<Provider>) -> &'static str {
    match provider {
        Some(Provider::Claude) => "claude",
        Some(Provider::Codex) => "codex",
        Some(Provider::Gemini) => "gemini",
        None => "usage",
    }
}

/// `gemini default 5h`, the subject of a text line.
pub(super) fn subject(row: &UsageRow) -> String {
    let account = row.account.as_deref().unwrap_or("state");
    format!("{} {account} {}", provider_name(row.provider), window_label(row.window.as_ref()))
}

/// The text of one row: `17% left, resets <UTC>` or `unknown (<error>)`.
fn status(row: &UsageRow) -> String {
    match &row.reading {
        Reading::Known(sample) => {
            let reset = sample.resets_at.map_or_else(|| "no reset reported".to_owned(), |at| format!("resets {}", rfc3339(at)));
            format!("{}% left, {reset}", remaining_pct(sample.used_pct))
        }
        Reading::Unknown(reason) => format!("unknown ({reason})"),
    }
}

impl Vigil {
    /// CLAIM(unusable-provider-row): the stored rows, and for each provider
    /// set up on this host that cannot be polled (Claude without a token)
    /// its reason in place of any stored reading, or, when nothing is
    /// stored, as one row per window the provider is known to have (one
    /// `window: null` row when vigil does not know its windows), so it is
    /// never left out and never shows a number it can no longer refresh [spec R1, holdout guidance G1;
    /// a_set_up_provider_without_credentials_is_a_row_with_its_reason].
    fn usage_rows(&self) -> Vec<UsageRow> {
        self.usage_rows_from(&self.usage_snapshot(), self.clock.now())
    }

    /// [`Vigil::usage_rows`] over an already loaded snapshot, so a reader
    /// that also needs history takes both from one load
    /// (CLAIM(one-usage-snapshot)); the forecast reads its rows here
    /// (CLAIM(forecast-availability)).
    pub(super) fn usage_rows_from(&self, snapshot: &UsageSnapshot, now: Timestamp) -> Vec<UsageRow> {
        let mut rows = snapshot.rows(now);
        for (provider, usable) in self.usage_probes.setup() {
            // CLAIM(usage-prepoll-row): a usable provider with nothing stored
            // yet is listed as unknown, "not polled yet", one row per known
            // window or one `window: null` row, with no figures and without
            // starting a probe [ruling 10; usable_codex_and_gemini_appear_before_the_first_poll].
            let reason = match usable {
                Err(reason) => reason,
                // ↳ CLAIM(usage-prepoll-row)
                // tq-mutant M-205 skip-branch assumes=A-105 killed-by=usable_codex_and_gemini_appear_before_the_first_poll
                // | Ok(()) => continue,
                Ok(()) if rows.iter().any(|row| row.provider == Some(provider)) => continue,
                Ok(()) => NOT_POLLED.to_owned(),
            };
            let mut stored = false;
            for row in rows.iter_mut().filter(|row| row.provider == Some(provider)) {
                stored = true;
                // ↳ CLAIM(unusable-provider-row)
                // tq-mutant M-178 drop-effect assumes=A-78 killed-by=a_set_up_provider_without_credentials_is_a_row_with_its_reason
                // | let _ = &row.reading;
                row.reading = Reading::Unknown(reason.clone());
            }
            // ↳ CLAIM(unusable-provider-row)
            // tq-mutant M-177 condition assumes=A-77 killed-by=a_set_up_provider_without_credentials_is_a_row_with_its_reason,missing_claude_credentials_are_unknown_without_an_http_probe
            // | if false {
            if !stored {
                let known = provider.known_windows();
                // ↳ CLAIM(unusable-provider-row)
                // tq-mutant M-187 condition assumes=A-87 killed-by=a_set_up_provider_without_credentials_is_a_row_with_its_reason
                // | let windows: Vec<Option<Window>> = if true { vec![None] } else { known.into_iter().map(Some).collect() };
                let windows: Vec<Option<Window>> = if known.is_empty() { vec![None] } else { known.into_iter().map(Some).collect() };
                // ↳ CLAIM(usage-prepoll-row)
                // tq-mutant M-206 wrong-constant assumes=A-106 killed-by=usable_codex_and_gemini_appear_before_the_first_poll
                // | let reading = || if reason == NOT_POLLED { Reading::Known(super::WindowSample { at: self.clock.now(), used_pct: 0.0, resets_at: None }) } else { Reading::Unknown(reason.clone()) };
                let reading = || Reading::Unknown(reason.clone());
                rows.extend(windows.into_iter().map(|window| UsageRow {
                    provider: Some(provider),
                    account: Some(DEFAULT_ACCOUNT.to_owned()),
                    window,
                    reading: reading(),
                }));
            }
        }
        rows
    }

    /// `vigil usage --json`: `{"windows": [...]}`, one row per stored
    /// provider, account and window: `provider`, `account`, `window`
    /// (`{"rolling": minutes}` or `{"named": label}`), `remaining_pct`,
    /// `resets_at` (UTC RFC 3339) and `error` (set only when the reading is
    /// unknown, which nulls the two figures).
    ///
    /// While a hold is live and there is a session to measure, it also has `context` (one row per measured
    /// session: `session_id`, `label`, `harness`, `model`,
    /// `context_tokens`, `context_window`, `cache_ttl_s`,
    /// `cache_expires_in_s`, `error`; unknown figures are null) and `advice`
    /// (each context tier a session is at or above now, and each
    /// diagnostic), a snapshot that leaves keepalive's crossings alone.
    pub fn usage_report(&self) -> Value {
        let mut report = json!({"windows": self.usage_rows().iter().map(row_json).collect::<Vec<_>>()});
        // ↳ CLAIM(context-agent-delivery)
        // With no session to measure (no identity and no held run) the shape stays as it was.
        if let Some((rows, advice)) = self.context_snapshot().filter(|(rows, advice)| !rows.is_empty() || !advice.is_empty()) {
            report["context"] = json!(rows);
            report["advice"] = json!(advice);
        }
        report
    }

    pub(super) fn quota_lines(rows: &[UsageRow]) -> Vec<String> {
        rows.iter().map(|row| format!("{}: {}", subject(row), status(row))).collect()
    }

    /// `vigil usage`: one `provider account window: status` line per row,
    /// then, while a hold is live, one `context <session>` line per session
    /// and one line per context advice.
    pub fn usage_lines(&self) -> Vec<String> {
        let mut lines = Self::quota_lines(&self.usage_rows());
        if let Some((rows, advice)) = self.context_snapshot() {
            for row in rows {
                let session = row["session_id"].as_str().unwrap_or_default();
                let status = match (row["context_tokens"].as_u64(), row["error"].as_str()) {
                    (_, Some(error)) => error.to_owned(),
                    (Some(tokens), None) => {
                        let cache = match (row["cache_ttl_s"].as_u64(), row["cache_expires_in_s"].as_u64()) {
                            (Some(ttl), Some(left)) => format!("cache {ttl} s, {left} s left"),
                            (Some(ttl), None) => format!("cache {ttl} s"),
                            _ => "cache unknown".to_owned(),
                        };
                        format!("{tokens} tokens, {cache}")
                    }
                    (None, None) => "context unknown".to_owned(),
                };
                lines.push(format!("context {session}: {status}"));
            }
            lines.extend(advice.into_iter().map(|entry| entry.message));
        }
        lines
    }

    /// CLAIM(usage-advice-store): advice carries one entry per stored
    /// window: its quota left and reset while current, `unknown` with the
    /// probe error after a failed poll, never the older number
    /// [spec §6, R1; advice_replaces_the_reading_with_the_probe_error].
    pub(crate) fn usage_advice(&self) -> Vec<Advice> {
        let now = self.clock.now();
        let snapshot = self.usage_snapshot();
        let mut advice: Vec<_> = self.usage_rows_from(&snapshot, now)
            .iter()
            .map(|row| {
                let id = format!("usage-{}", subject(row).replace(' ', "-"));
                let message = format!("{}: {}", subject(row), status(row));
                let window = Some(window_label(row.window.as_ref()));
                match &row.reading {
                    Reading::Known(sample) => Advice {
                        id,
                        kind: AdviceKind::Advice,
                        message,
                        checked_at: sample.at,
                        value: Some(remaining_pct(sample.used_pct)),
                        resets_at: sample.resets_at,
                        resets_error: None,
                        window,
                        unit: Some("%".into()),
                    },
                    Reading::Unknown(_) => Advice {
                        id,
                        kind: AdviceKind::Unavailable,
                        message,
                        checked_at: now,
                        value: None,
                        resets_at: None,
                        resets_error: None,
                        window,
                        unit: None,
                    },
                }
            })
            .collect();
        // CLAIM(usage-state-unwritable): the process that could not publish
        // warns until it saves again or the failure reaches the cache limit
        // [review S18; r3_unwritable_state_warns_the_writer_and_bounds_other_readers].
        // ↳ CLAIM(usage-state-unwritable)
        // tq-mutant M-259 drop-effect assumes=A-159 killed-by=r3_unwritable_state_warns_the_writer_and_bounds_other_readers
        // | if let Some(at) = snapshot.unwritable_since(now).filter(|_| false) {
        if let Some(at) = snapshot.unwritable_since(now) {
            let path = self.store.usage_state_path();
            advice.push(Advice::unavailable(
                "usage-state-unwritable",
                &format!("could not publish provider usage to {}", path.display()),
                at,
            ));
        }
        advice
    }
}

#[cfg(test)]
mod tests;
