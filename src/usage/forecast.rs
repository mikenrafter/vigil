//! Dispatch forecast and disclosure (slice 6; spec UWT-6, UWT-6b, UWT-6c,
//! R5, R7, R8, R10).
//!
//! When a window of a run's provider account is below the 15% reserve, the
//! run gets one verdict line per such window: does the account's workload
//! (every open item on a live hold, plus the unstarted tasks of the plans
//! those items link) end before the window runs out? Burn, end time and the
//! interval are disclosed only when exhaustion before the run ends is at
//! least 60% likely (or for research, which has no reliable P50); otherwise
//! the line is a bare "fits". Spend curves are pending in agentpace
//! (UWT-6a), so the forecast uses the current burn only.
//!
//! Three readers: `hold add` (CLI and MCP) reports the new item's verdicts,
//! `vigil advice` shows every open item's verdicts as a snapshot, and
//! keepalive announces a covered item's verdict only when it changes
//! (`<root>/usage-verdicts.json`).
//!
//! Deferred (module review S10, against UWT-4b and UWT-5a): no live session
//! is attributed yet, so every observed point is background and decays as
//! background. Slices 3 and 4 supply the attribution and the live-rate sum,
//! but no tokens-per-percent conversion is configured, and with none
//! attribution assigns every session 0 points; wiring it would change no
//! verdict until the owner sets a conversion (or R6 learns one).
//!
//! Mating parts: [`super::burst::estimate_burst`] supplies the burn and its
//! interval; [`Vigil::usage_snapshot`] the stored windows, with the readers'
//! availability rules; `hold.rs`, `advisory_ops.rs`
//! and `keepalive.rs` the three readers; [`crate::store::Store::update_ledger`]
//! the verdict ledger.

use super::{
    WindowSample,
    burst::{BurstEstimate, BurstSample, PriorBackground, estimate_burst},
    live::DEFAULT_ACCOUNT,
    polling::{Account, Provider, Reading, UsageSnapshot, Window},
    report::{remaining_pct, rfc3339, subject},
    same_instance,
};
use crate::{
    advisory_eval::{Advice, AdviceKind},
    clock::Timestamp,
    engine::Vigil,
    error::StoreError,
    watch::{FireRule, WatchFile, WatchId, WatchStatus},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read as _,
    path::PathBuf,
    time::Duration,
};

/// Below this much quota left, a window's forecast applies (UWT-6).
const RESERVE_PCT: f32 = 15.0;

/// Disclose burn, end and interval at or above this probability of running
/// out before the run ends (UWT-6).
const DISCLOSE_P: f64 = 0.60;

/// The short-rate lookback of the dispatch forecast (ruling 4).
const SHORT_LOOKBACK: Duration = Duration::from_secs(900);

/// The z score of the 90th percentile: an 80% interval spans ±Z80 sigma.
const Z80: f64 = 1.28155;

/// Samples read per window for the forecast (both retained instances).
const HISTORY_LIMIT: usize = 24;

/// The largest plan file read.
const MAX_PLAN_BYTES: u64 = 1024 * 1024;

/// The marker on every detailed forecast until agentpace supplies curves.
const SPEND_PENDING: &str = "spend: pending agentpace curves";

const VERDICTS_FILE: &str = "usage-verdicts.json";

/// The largest verdict ledger read or written.
const MAX_VERDICT_BYTES: u64 = 1024 * 1024;

/// The most verdicts a transition pass can admit to the ledger.
const MAX_VERDICT_KEYS: usize = 2048;

/// How long a verdict pass waits for another process's pass to finish.
const LEDGER_WAIT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum Verdict {
    Fits,
    DoesNotFit,
    Research,
    Unknown,
}

/// One open item of a live hold.
#[derive(PartialEq)]
struct OpenItem {
    watch: String,
    label: String,
    added_at: Timestamp,
    meta: BTreeMap<String, String>,
    pool: Option<QuotaPool>,
    unknown_harness: Option<String>,
}

/// One set of windows drawing on the same quota.
#[derive(Clone, Copy, PartialEq)]
enum QuotaPool {
    Claude,
    Codex,
    AntigravityGemini,
    AntigravityThirdParty,
}

impl QuotaPool {
    fn for_item(meta: &BTreeMap<String, String>) -> (Option<Self>, Option<&str>) {
        let model_provider = meta.get("model").and_then(|model| provider_of_model(model));
        // tq-mutant M-277 wrong-fallback assumes=A-177 killed-by=antigravity_dispatch_keeps_model_families_in_separate_pools
        // | let harness: Option<&String> = None;
        let harness = meta.get("harness").or_else(|| meta.get("provider"));
        let harness_provider = match harness.map(|name| name.trim().to_ascii_lowercase()).as_deref() {
            Some("claude" | "claude-code") => Some(Provider::Claude),
            Some("codex") => Some(Provider::Codex),
            Some("antigravity" | "agy" | "gemini") => Some(Provider::Gemini),
            _ => None,
        };
        let unknown_harness = harness.filter(|_| harness_provider.is_none()).map(String::as_str);
        // tq-mutant M-284 wrong-fallback assumes=A-184 killed-by=unknown_harness_advises_once_and_uses_the_model_provider
        // | let provider = if unknown_harness.is_some() { None } else { harness_provider.or(model_provider) };
        let provider = harness_provider.or(model_provider);
        let pool = match (provider, model_provider) {
            (Some(Provider::Claude), _) => Some(Self::Claude),
            (Some(Provider::Codex), _) => Some(Self::Codex),
            (Some(Provider::Gemini), Some(Provider::Gemini)) => Some(Self::AntigravityGemini),
            (Some(Provider::Gemini), Some(Provider::Claude | Provider::Codex)) => Some(Self::AntigravityThirdParty),
            _ => None,
        };
        (pool, unknown_harness)
    }

    fn provider(self) -> Provider {
        match self {
            Self::Claude => Provider::Claude,
            Self::Codex => Provider::Codex,
            Self::AntigravityGemini | Self::AntigravityThirdParty => Provider::Gemini,
        }
    }

    fn contains(self, window: &Window) -> bool {
        use super::polling::{GEMINI_POOL, THIRD_PARTY_POOL};

        let named_pool = match window {
            Window::Named(label) => label.split_once(": ").map(|(pool, _)| pool),
            Window::Rolling(_) => None,
        };
        match self {
            Self::Claude | Self::Codex => true,
            Self::AntigravityGemini => matches!(window, Window::Rolling(_)) || named_pool == Some(GEMINI_POOL),
            Self::AntigravityThirdParty => named_pool == Some(THIRD_PARTY_POOL),
        }
    }
}

/// When an item is expected to end.
enum Target {
    At(Timestamp),
    /// Past its final quantile: no target is invented.
    Overdue,
    /// Research without a reliable P50 (R7).
    Research,
    /// No usable quantile on unclassified work.
    Unknown,
}

/// The provider a `meta.model` spelling runs on.
fn provider_of_model(model: &str) -> Option<Provider> {
    let model = model.to_ascii_lowercase();
    if model.starts_with("gpt") || model.starts_with("codex") || model.starts_with("o3") || model.starts_with("o4") {
        Some(Provider::Codex)
    } else if model.starts_with("gemini") {
        Some(Provider::Gemini)
    } else if ["claude", "opus", "sonnet", "haiku", "fable"].iter().any(|name| model.starts_with(name)) {
        Some(Provider::Claude)
    } else {
        None
    }
}

fn quantile(meta: &BTreeMap<String, String>, key: &str) -> Option<u64> {
    meta.get(key).and_then(|value| value.trim().parse().ok())
}

/// CLAIM(dispatch-run-target): an item's target is its added time plus
/// its P50 while that lies ahead, then plus its P80; past its last quantile
/// it is overdue. Research without a P50 has no target and is advised
/// whenever a window is below the reserve [spec UWT-6, R7, R10;
/// decaying_exhaustion_discloses_details_at_sixty_percent_instead_of_fifty,
/// a_research_run_without_a_p50_gets_the_forecast_only_below_the_reserve].
fn target(item: &OpenItem, now: Timestamp) -> Target {
    let Some(p50) = quantile(&item.meta, "p50") else {
        // ↳ CLAIM(dispatch-run-target)
        // tq-mutant M-217 wrong-fallback assumes=A-117 killed-by=a_research_run_without_a_p50_gets_the_forecast_only_below_the_reserve
        // | return Target::Unknown;
        return if item.meta.get("kind").is_some_and(|kind| kind == "research") { Target::Research } else { Target::Unknown };
    };
    // tq-mutant M-213 wrong-argument assumes=A-113 killed-by=advice_compares_against_p80_only_after_the_open_items_p50_has_elapsed
    // | let at_p50 = item.added_at.plus_secs(quantile(&item.meta, "p80").unwrap_or(p50));
    let at_p50 = item.added_at.plus_secs(p50);
    // ↳ CLAIM(dispatch-run-target)
    // tq-mutant M-199 condition assumes=A-99 killed-by=decaying_exhaustion_discloses_details_at_sixty_percent_instead_of_fifty
    // | if false {
    if now < at_p50 {
        return Target::At(at_p50);
    }
    // tq-mutant M-212 wrong-fallback assumes=A-112 killed-by=advice_compares_against_p80_only_after_the_open_items_p50_has_elapsed replaces=4
    // | Target::At(at_p50)
    match quantile(&item.meta, "p80").map(|p80| item.added_at.plus_secs(p80)) {
        Some(at_p80) if now < at_p80 => Target::At(at_p80),
        _ => Target::Overdue,
    }
}

/// Seconds of work left before `target`, never negative.
fn remaining_s(target: &Target, now: Timestamp) -> f64 {
    match target {
        Target::At(at) => ((at.0 - now.0).num_milliseconds() as f64 / 1000.0).max(0.0),
        Target::Overdue | Target::Research | Target::Unknown => 0.0,
    }
}

/// `(plan file, task id)` from `meta.task`: an absolute plan path, or a
/// bare plan id found in `AGENTPACE_PLAN_DIRS`, before the last slash.
fn plan_link(item: &OpenItem) -> Option<(PathBuf, String)> {
    let (plan, task) = item.meta.get("task")?.rsplit_once('/')?;
    let path = PathBuf::from(plan);
    if path.is_absolute() {
        return Some((path, task.to_owned()));
    }
    let dirs = std::env::var_os("AGENTPACE_PLAN_DIRS")?;
    std::env::split_paths(&dirs)
        .map(|dir| dir.join(format!("{plan}.json")))
        .find(|path| path.is_file())
        .map(|path| (path, task.to_owned()))
}

/// CLAIM(dispatch-live-plan-sum): the workload behind a verdict is every
/// open item on a live hold drawing on the same quota pool, each to its active
/// target, plus the estimates of the unstarted (`todo`) tasks of each plan
/// those items link, each plan once; a task an open item stands for, done,
/// removed and running tasks, plans no live item links and unreadable plans
/// add nothing [spec UWT-6b, R8; dispatch_sums_open_items_and_only_the_remaining_tasks_of_live_plans].
fn workload_s(items: &[&OpenItem], now: Timestamp) -> f64 {
    // ↳ CLAIM(dispatch-live-plan-sum)
    // tq-mutant M-204 drop-effect assumes=A-104 killed-by=dispatch_sums_open_items_and_only_the_remaining_tasks_of_live_plans
    // | let open: f64 = items.iter().take(1).map(|item| remaining_s(&target(item, now), now)).sum();
    let open: f64 = items.iter().map(|item| remaining_s(&target(item, now), now)).sum();
    let mut plans: BTreeMap<PathBuf, BTreeSet<String>> = BTreeMap::new();
    // ↳ CLAIM(overdue-plan-eligibility)
    // tq-mutant M-249 condition assumes=A-149 killed-by=an_overdue_item_does_not_count_its_plan_and_is_named
    // | for (path, task) in items.iter().filter_map(|item| plan_link(item)) {
    for (path, task) in items.iter().filter(|item| !is_overdue(item, now)).filter_map(|item| plan_link(item)) {
        plans.entry(path).or_default().insert(task);
    }
    // ↳ CLAIM(dispatch-live-plan-sum)
    // tq-mutant M-200 drop-effect assumes=A-100 killed-by=dispatch_sums_open_items_and_only_the_remaining_tasks_of_live_plans
    // | open + plans.iter().take(1).map(|(path, linked)| plan_remaining_s(path, linked)).sum::<f64>()
    open + plans.iter().map(|(path, linked)| plan_remaining_s(path, linked)).sum::<f64>()
}

/// CLAIM(overdue-plan-eligibility): an open item past its last estimate (a
/// crashed or forgotten agent, R9) adds neither its own seconds nor the
/// tasks of the plan it links; it is named in the verdict instead, so the
/// gap is visible [module review S9;
/// an_overdue_item_does_not_count_its_plan_and_is_named].
fn is_overdue(item: &OpenItem, now: Timestamp) -> bool {
    matches!(target(item, now), Target::Overdue)
}

/// `; not counted, past their last estimate: a, b`, or empty.
fn overdue_note(items: &[&OpenItem], candidate: &OpenItem, now: Timestamp) -> String {
    let overdue: Vec<&str> = items
        .iter()
        .filter(|item| !(item.watch == candidate.watch && item.label == candidate.label) && is_overdue(item, now))
        .map(|item| item.label.as_str())
        .collect();
    if overdue.is_empty() { String::new() } else { format!("; not counted, overdue past their last estimate: {}", overdue.join(", ")) }
}

/// The estimates of a plan's unstarted tasks, from a bounded read; 0 for an
/// unreadable plan.
fn plan_remaining_s(path: &PathBuf, linked: &BTreeSet<String>) -> f64 {
    let mut bytes = Vec::new();
    let read = std::fs::File::open(path).and_then(|file| file.take(MAX_PLAN_BYTES + 1).read_to_end(&mut bytes));
    if read.is_err() || bytes.len() as u64 > MAX_PLAN_BYTES {
        return 0.0;
    }
    let Ok(plan) = serde_json::from_slice::<serde_json::Value>(&bytes) else { return 0.0 };
    plan.get("tasks")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter(|task| {
            let status = task.get("status").and_then(serde_json::Value::as_str).unwrap_or("todo");
            let id = task.get("id").and_then(serde_json::Value::as_str).unwrap_or_default();
            // ↳ CLAIM(dispatch-live-plan-sum)
            // tq-mutant M-202 condition assumes=A-102 killed-by=dispatch_sums_open_items_and_only_the_remaining_tasks_of_live_plans
            // | let unstarted = status != "running";
            let unstarted = status == "todo";
            // ↳ CLAIM(dispatch-live-plan-sum)
            // tq-mutant M-203 condition assumes=A-103 killed-by=dispatch_sums_open_items_and_only_the_remaining_tasks_of_live_plans
            // | unstarted || linked.contains(id)
            unstarted && !linked.contains(id)
        })
        .filter_map(|task| task.get("forecast_s").or_else(|| task.get("p50_s")).and_then(serde_json::Value::as_f64))
        .filter(|seconds| seconds.is_finite() && *seconds > 0.0)
        .sum()
}

/// The burst estimate at the latest sample, the background carried from
/// sample to sample as each poll would have (ruling 4: reconstructed from
/// the history when no estimate is stored). No live sessions are attributed
/// yet, so all burn is background.
fn forecast(samples: &[WindowSample]) -> Option<BurstEstimate> {
    let mut ordered = samples.to_vec();
    ordered.sort_by_key(|sample| sample.at);
    let mut prior: Option<PriorBackground> = None;
    let mut latest = None;
    for end in 1..=ordered.len() {
        let at = ordered[end - 1];
        if end >= 2 && !same_instance(ordered[end - 2].resets_at, at.resets_at) {
            prior = None;
        }
        let prefix: Vec<BurstSample> = ordered[..end].iter().map(|window| BurstSample { window: *window, attributed_used_pct: 0.0 }).collect();
        let estimate = estimate_burst(&prefix, SHORT_LOOKBACK, &[], prior, None)?;
        prior = estimate.background_pct_per_hour.map(|pct_per_hour| PriorBackground { at: at.at, pct_per_hour });
        latest = Some(estimate);
    }
    latest
}

/// Exhaustion as seconds after `from`, at `burn` points per hour.
fn exhaustion_s(remaining: f32, burn: f32) -> f64 {
    f64::from(remaining) / f64::from(burn).max(1e-6) * 3600.0
}

/// CLAIM(decay-probability-disclosure): the probability that the window runs
/// out before `run_end`. With a point forecast it is 1 when exhaustion is
/// strictly before the run end and the reset, else 0. While the background
/// decays, the burn interval inverted against the quota left is an 80%
/// interval of a normal on exhaustion, compared with the earlier of the run
/// end and the reset (the refill comes first) [spec UWT-6, ruling 4;
/// decaying_exhaustion_discloses_details_at_sixty_percent_instead_of_fifty].
fn p_exhausted_by(estimate: &BurstEstimate, latest: WindowSample, run_end: Timestamp) -> f64 {
    let limit = match estimate.window.resets_at {
        Some(reset) if reset < run_end => reset,
        _ => run_end,
    };
    // ↳ CLAIM(decay-probability-disclosure)
    // tq-mutant M-196 skip-branch assumes=A-96 killed-by=decaying_exhaustion_discloses_details_at_sixty_percent_instead_of_fifty
    // | match None::<&super::burst::BurnInterval> {
    match &estimate.burn_interval {
        Some(interval) => {
            let remaining = estimate.window.remaining_pct;
            let earliest = exhaustion_s(remaining, interval.upper_pct_per_hour);
            let latest_s = exhaustion_s(remaining, interval.lower_pct_per_hour);
            let mean = (earliest + latest_s) / 2.0;
            let sigma = (latest_s - earliest) / (2.0 * Z80);
            let target = (limit.0 - latest.at.0).num_milliseconds() as f64 / 1000.0;
            if sigma > 0.0 { normal_cdf((target - mean) / sigma) } else { f64::from(u8::from(mean < target)) }
        }
        None => match estimate.window.exhausts_at {
            Some(at) if at < limit => 1.0,
            _ => 0.0,
        },
    }
}

/// The standard normal CDF (Abramowitz and Stegun 7.1.26, error < 1.5e-7).
fn normal_cdf(z: f64) -> f64 {
    let x = z.abs() / std::f64::consts::SQRT_2;
    let t = 1.0 / (1.0 + 0.327_591_1 * x);
    let poly = ((((1.061_405_429 * t - 1.453_152_027) * t + 1.421_413_741) * t - 0.284_496_736) * t + 0.254_829_592) * t;
    let erf = 1.0 - poly * (-x * x).exp();
    if z >= 0.0 { 0.5 * (1.0 + erf) } else { 0.5 * (1.0 - erf) }
}

/// CLAIM(dispatch-reserve): a forecast applies only to a window with
/// strictly less than 15% left; exactly 15% is outside the reserve [spec
/// UWT-6c; dispatch_reserve_keeps_quota_visible_and_flags_nonfitting_cli_and_mcp_runs,
/// a_research_run_without_a_p50_gets_the_forecast_only_below_the_reserve].
fn below_reserve(remaining: f32) -> bool {
    // ↳ CLAIM(dispatch-reserve)
    // tq-mutant M-216 boundary assumes=A-116 killed-by=a_research_run_without_a_p50_gets_the_forecast_only_below_the_reserve
    // | remaining <= RESERVE_PCT
    remaining < RESERVE_PCT
}

/// The figures a detailed line discloses: burn, the point end, and the
/// interval while the background decays.
fn details(estimate: &BurstEstimate) -> String {
    let burn = estimate.window.burn_pct_per_hour.map_or_else(|| "burn unknown".to_owned(), |burn| format!("burn {burn:.1}%/h"));
    let end = estimate.window.exhausts_at.map_or_else(|| "no exhaustion before reset".to_owned(), |at| format!("exhausts {}", rfc3339(at)));
    let interval = estimate.burn_interval.as_ref().map_or_else(String::new, |interval| {
        let remaining = estimate.window.remaining_pct;
        format!(
            " (80% interval {:.0}..{:.0} s, burn {:.1}..{:.1}%/h)",
            exhaustion_s(remaining, interval.upper_pct_per_hour),
            exhaustion_s(remaining, interval.lower_pct_per_hour),
            interval.lower_pct_per_hour,
            interval.upper_pct_per_hour,
        )
    });
    // ↳ CLAIM(decay-probability-disclosure)
    // tq-mutant M-198 drop-effect assumes=A-98 killed-by=decaying_exhaustion_discloses_details_at_sixty_percent_instead_of_fifty
    // | let _ = interval; format!("{burn}, {end}")
    format!("{burn}, {end}{interval}")
}

/// One window's verdict for `candidate` and its line.
fn window_verdict(candidate: &OpenItem, (workload, note): (f64, &str), estimate: &BurstEstimate, latest: WindowSample, head: &str, now: Timestamp) -> (Verdict, String) {
    let quota = format!("{}% left, resets {}", remaining_pct(latest.used_pct), latest.resets_at.map_or_else(|| "unknown".to_owned(), rfc3339));
    // CLAIM(exhausted-window): a window with nothing left fits no run until
    // it resets, whatever burn the samples fit (zero on repeated 100%
    // samples, none on the first one) [module review S3;
    // an_exhausted_window_never_fits].
    // ↳ CLAIM(exhausted-window)
    // tq-mutant M-242 skip-branch assumes=A-142 killed-by=an_exhausted_window_never_fits
    // | if false {
    if latest.used_pct >= 100.0 {
        return (Verdict::DoesNotFit, format!("{head}: run does not fit: {quota}; the window is used up until its reset{note}"));
    }
    if estimate.window.burn_pct_per_hour.is_none() {
        return (Verdict::Unknown, format!("{head}: forecast unknown (no burn rate yet): {quota}"));
    }
    let run_end = match target(candidate, now) {
        Target::Research => {
            return (Verdict::Research, format!("{head}: research run, no P50: {quota}; {}; {SPEND_PENDING}", details(estimate)));
        }
        Target::Unknown => return (Verdict::Unknown, format!("{head}: forecast unknown (no P50 on this run): {quota}")),
        Target::Overdue => return (Verdict::Unknown, format!("{head}: forecast unknown (run is past its last estimate): {quota}")),
        Target::At(_) => Timestamp(now.0 + chrono::Duration::milliseconds((workload * 1000.0) as i64)),
    };
    let p = p_exhausted_by(estimate, latest, run_end);
    // ↳ CLAIM(decay-probability-disclosure)
    // tq-mutant M-197 wrong-constant assumes=A-97 killed-by=decaying_exhaustion_discloses_details_at_sixty_percent_instead_of_fifty
    // | if p >= 0.5 {
    if p >= DISCLOSE_P {
        // ↳ CLAIM(dispatch-reserve)
        // tq-mutant M-195 wrong-constant assumes=A-95 killed-by=dispatch_reserve_keeps_quota_visible_and_flags_nonfitting_cli_and_mcp_runs
        // | let flag = "forecast";
        let flag = "does not fit";
        let line = format!(
            "{head}: run {flag}: {quota}; {}, run ends {} ({:.0}% likely to run out first); {SPEND_PENDING}{note}",
            details(estimate),
            rfc3339(run_end),
            p * 100.0,
        );
        (Verdict::DoesNotFit, line)
    } else {
        (Verdict::Fits, format!("{head}: run fits: {quota}{note}"))
    }
}

/// A hold that is pending and not past its deadline.
fn is_live_hold(watch: &WatchFile, now: Timestamp) -> bool {
    matches!(watch.spec.fire, FireRule::Hold) && watch.status == WatchStatus::Pending && watch.deadline_at > now
}

/// Open items that can receive a quota forecast or a harness warning.
fn open_items(watches: &[WatchFile], now: Timestamp) -> Vec<OpenItem> {
    watches
        .iter()
        .filter(|watch| is_live_hold(watch, now))
        .flat_map(|watch| {
            // ↳ CLAIM(dispatch-live-plan-sum)
            // tq-mutant M-201 condition assumes=A-101 killed-by=dispatch_sums_open_items_and_only_the_remaining_tasks_of_live_plans
            // | watch.items.iter().flatten().filter(|item| item.ended_at.is_none() || item.meta.contains_key("task")).filter_map(|item| {
            watch.items.iter().flatten().filter(|item| item.ended_at.is_none()).filter_map(|item| {
                let (pool, unknown_harness) = QuotaPool::for_item(&item.meta);
                (pool.is_some() || unknown_harness.is_some()).then(|| OpenItem {
                    watch: watch.spec.id.to_string(),
                    label: item.label.clone(),
                    added_at: item.added_at,
                    meta: item.meta.clone(),
                    pool,
                    unknown_harness: unknown_harness.map(str::to_owned),
                })
            })
        })
        .collect()
}

/// One verdict of one item on one window.
struct WindowCall {
    key: String,
    verdict: Verdict,
    advice: Advice,
}

impl Vigil {
    /// One verdict per window below reserve, plus one warning per candidate
    /// with an unknown harness.
    ///
    /// CLAIM(forecast-availability): the rows are the readers' rows, so a
    /// provider set up but no longer usable (Claude without a token) or a
    /// refresh that was not published is unknown here too and gets no
    /// verdict [module review S7; dispatch_ignores_a_provider_that_can_no_longer_be_polled].
    /// Rows and history come from one load (CLAIM(one-usage-snapshot)).
    fn verdicts(&self, usage: &UsageSnapshot, items: &[OpenItem], candidates: &[&OpenItem], now: Timestamp) -> Vec<WindowCall> {
        // ↳ CLAIM(forecast-availability)
        // tq-mutant M-247 wrong-fallback assumes=A-147 killed-by=dispatch_ignores_a_provider_that_can_no_longer_be_polled
        // | let rows = usage.rows(now);
        let rows = self.usage_rows_from(usage, now);
        let mut calls = Vec::new();
        for candidate in candidates {
            if let Some(harness) = &candidate.unknown_harness {
                calls.push(WindowCall {
                    key: format!("{}/{}|forecast-unknown-harness", candidate.watch, candidate.label),
                    verdict: Verdict::Unknown,
                    advice: Advice {
                        id: "forecast-unknown-harness".into(),
                        kind: AdviceKind::Advice,
                        message: format!("{}: unknown harness {harness:?}. Vigil uses the model's provider when identifiable.", candidate.label),
                        checked_at: now,
                        value: None,
                        resets_at: None,
                        resets_error: None,
                        window: None,
                        unit: None,
                    },
                });
            }
            let Some(pool) = candidate.pool else { continue };
            // ↳ CLAIM(dispatch-live-plan-sum)
            // tq-mutant M-214 condition assumes=A-114 killed-by=dispatch_sums_open_items_and_only_the_remaining_tasks_of_live_plans,antigravity_dispatch_keeps_model_families_in_separate_pools
            // | let account: Vec<&OpenItem> = items.iter().collect();
            let account: Vec<&OpenItem> = items.iter().filter(|item| item.pool == Some(pool)).collect();
            let workload = workload_s(&account, now);
            let note = overdue_note(&account, candidate, now);
            let provider = pool.provider();
            for row in rows.iter().filter(|row| row.provider == Some(provider) && row.account.as_deref() == Some(DEFAULT_ACCOUNT)) {
                let (Reading::Known(latest), Some(window)) = (&row.reading, &row.window) else { continue };
                // tq-mutant M-278 skip-branch assumes=A-178 replaces=3 killed-by=antigravity_dispatch_keeps_model_families_in_separate_pools
                // | // Include windows from both Antigravity pools.
                if !pool.contains(window) {
                    continue;
                }
                // ↳ CLAIM(dispatch-reserve)
                // tq-mutant M-193 wrong-constant assumes=A-93 killed-by=dispatch_reserve_keeps_quota_visible_and_flags_nonfitting_cli_and_mcp_runs
                // | let remaining = latest.used_pct;
                let remaining = 100.0 - latest.used_pct;
                // ↳ CLAIM(dispatch-reserve)
                // tq-mutant M-190 condition assumes=A-90 killed-by=dispatch_reserve_keeps_quota_visible_and_flags_nonfitting_cli_and_mcp_runs
                // | if false {
                if !below_reserve(remaining) {
                    continue;
                }
                let account = Account { provider, id: DEFAULT_ACCOUNT };
                // ↳ CLAIM(one-usage-snapshot)
                // tq-mutant M-248 wrong-argument assumes=A-148 killed-by=a_verdict_reads_usage_state_once
                // | let Some(estimate) = forecast(&self.usage_snapshot().history(account, window, HISTORY_LIMIT)) else { continue };
                let Some(estimate) = forecast(&usage.history(account, window, HISTORY_LIMIT)) else { continue };
                let head = subject(row);
                let (verdict, message) = window_verdict(candidate, (workload, &note), &estimate, *latest, &head, now);
                calls.push(WindowCall {
                    key: format!("{}/{}|{head}", candidate.watch, candidate.label),
                    verdict,
                    advice: Advice {
                        id: format!("forecast-{}", head.replace(' ', "-")),
                        kind: AdviceKind::Advice,
                        message,
                        checked_at: latest.at,
                        value: Some(remaining_pct(latest.used_pct)),
                        resets_at: latest.resets_at,
                        resets_error: None,
                        window: None,
                        unit: Some("%".into()),
                    },
                });
            }
        }
        calls
    }

    fn live_items(&self, now: Timestamp) -> Vec<OpenItem> {
        open_items(&self.store.list().unwrap_or_default(), now)
    }

    /// CLAIM(dispatch-transport-parity): the verdicts `hold add` reports
    /// for the item it just added, the same on the CLI and over MCP
    /// [spec UWT-6c;
    /// dispatch_reserve_keeps_quota_visible_and_flags_nonfitting_cli_and_mcp_runs].
    pub(crate) fn dispatch_advice(&self, watch: &str, label: &str) -> Option<Vec<Advice>> {
        let now = self.clock.now();
        let items = self.live_items(now);
        // ↳ CLAIM(dispatch-role-cap): the same role and cap advice, for the item just added.
        let roles = self.dispatch_role_advice(Some((watch, label)));
        let Some(candidate) = items.iter().find(|item| item.watch == watch && item.label == label) else {
            return (!roles.is_empty()).then_some(roles);
        };
        // ↳ CLAIM(dispatch-transport-parity)
        // tq-mutant M-194 wrong-argument assumes=A-94 killed-by=dispatch_reserve_keeps_quota_visible_and_flags_nonfitting_cli_and_mcp_runs
        // | let advice: Vec<Advice> = self.verdicts(&self.usage_snapshot(), &items, &[candidate], now).into_iter().flat_map(|call| [call.advice.clone(), call.advice]).collect();
        let mut advice: Vec<Advice> = self.verdicts(&self.usage_snapshot(), &items, &[candidate], now).into_iter().map(|call| call.advice).collect();
        advice.extend(roles);
        (!advice.is_empty()).then_some(advice)
    }

    /// `vigil advice`: every open item's verdicts, repeatable, each item's
    /// target from its own dispatch time.
    pub(crate) fn open_item_forecasts(&self) -> Vec<Advice> {
        let now = self.clock.now();
        let items = self.live_items(now);
        let candidates: Vec<&OpenItem> = items.iter().collect();
        let mut advice: Vec<Advice> = self.verdicts(&self.usage_snapshot(), &items, &candidates, now).into_iter().map(|call| call.advice).collect();
        // ↳ CLAIM(dispatch-role-cap): the snapshot repeats the role and cap advice of every open item.
        advice.extend(self.dispatch_role_advice(None));
        advice
    }

    /// Compact restart reports quota and owned dispatches from one stored read.
    pub(crate) fn hook_usage_lines(
        &self, provider: Provider, watches: &[WatchFile], owned: &[&WatchFile],
    ) -> Vec<String> {
        let now = self.clock.now();
        let usage = self.usage_snapshot();
        // tq-mutant M-1906 wrong-argument assumes=A-1906 replaces=2 killed-by=restart_reports_expired_usage_as_unknown_even_with_a_live_timed_run
        // | let rows: Vec<_> = self.usage_rows_from(&usage, Timestamp(now.0 - chrono::TimeDelta::hours(2))).into_iter()
        // |     .filter(|row| row.provider == Some(provider)).collect();
        let rows: Vec<_> = self.usage_rows_from(&usage, now).into_iter()
            .filter(|row| row.provider == Some(provider)).collect();
        // tq-mutant M-1904 wrong-argument assumes=A-1904 replaces=1 killed-by=restart_reads_fresh_owned_holds_and_quota_before_skill_rereads
        // | let mut rows = rows;
        // | for row in &mut rows {
        // |     if let (Some(id), Some(window)) = (&row.account, &row.window) {
        // |         if let Some(sample) = usage.history(Account { provider, id }, window, 2).first() {
        // |             row.reading = Reading::Known(*sample);
        // |         }
        // |     }
        // | }
        // | let mut lines = Self::quota_lines(&rows);
        let mut lines = Self::quota_lines(&rows);
        if lines.is_empty() {
            lines.push(format!("{}: unknown", super::report::provider_name(Some(provider))));
        }
        let items = open_items(watches, now);
        let candidates: Vec<_> = items.iter()
            .filter(|item| owned.iter().any(|hold| hold.spec.id.as_str() == item.watch))
            .collect();
        // tq-mutant M-1907 drop-effect assumes=A-1907 replaces=2 killed-by=restart_reads_fresh_owned_holds_and_quota_before_skill_rereads
        // | let _ = candidates;
        lines.extend(self.verdicts(&usage, &items, &candidates, now).into_iter()
            .map(|call| call.advice.message));
        lines
    }

    /// CLAIM(verdict-transition): keepalive announces a covered item's
    /// verdict on a window only when it differs from the verdict last
    /// announced for that item and window, across processes; a changed burn
    /// or end alone is not a new verdict [spec R5 ceiling, ruling 8].
    ///
    /// CLAIM(verdict-ledger-bound): inputs and ledger are read inside the
    /// same ledger lock (CLAIM(json-ledger-lock)). A pass whose locks or
    /// inputs cannot be validated announces nothing. Closed holds are
    /// cleaned up while live verdicts stay until they change [S1, S11, S13;
    /// verdict_ledger_prunes_gone_holds_and_reads_boundedly;
    /// r2_delayed_pass_cannot_overwrite_a_newer_verdict].
    pub(crate) fn forecast_transitions(&self, covered: &[String]) -> Vec<Advice> {
        if !self.store.root().join(VERDICTS_FILE).exists() {
            let has_usage = self.store.usage_state_path().exists();
            if !self.live_items(self.clock.now()).iter().any(|item| {
                covered.contains(&item.watch) && (has_usage || item.unknown_harness.is_some())
            }) {
                return Vec::new();
            }
        }
        // tq-mutant M-252 order assumes=A-152 replaces=11 killed-by=r2_delayed_pass_cannot_overwrite_a_newer_verdict
        // | let inputs = || {
        // |     let now = self.clock.now();
        // |     let watches = self.store.list().ok()?;
        // |     let items = open_items(&watches, now);
        // |     let usage = self.usage_snapshot();
        // |     Some((now, items, usage))
        // | };
        // | let stale = inputs();
        // | #[cfg(test)]
        // | tests::r2_after_verdicts();
        // | let pass = |next: &mut BTreeMap<String, Verdict>| {
        // |     let (now, items, usage) = stale?;
        let inputs = || {
            let now = self.clock.now();
            let watches = self.store.list().ok()?;
            let items = open_items(&watches, now);
            let usage = self.usage_snapshot();
            Some((now, items, usage))
        };
        #[cfg(test)]
        tests::r2_after_verdicts();
        let pass = |next: &mut BTreeMap<String, Verdict>| {
            let (now, items, usage) = inputs()?;
            let candidates: Vec<&OpenItem> = items.iter().filter(|item| covered.contains(&item.watch)).collect();
            let calls = self.verdicts(&usage, &items, &candidates, now);
            let watches = self.store.list().ok()?;
            if open_items(&watches, now) != items || self.usage_snapshot() != usage {
                return None;
            }

            // Missing or unreadable entries in Store::list are ambiguous.
            // Only remove keys for a hold we can read as closed or confirm gone.
            let mut closed = BTreeMap::new();
            let mut hold_is_closed = |key: &str| {
                let Some((id, _)) = key.split_once('/') else { return false };
                *closed.entry(id.to_owned()).or_insert_with(|| {
                    match watches.binary_search_by(|watch| watch.spec.id.as_str().cmp(id)) {
                        Ok(index) => !is_live_hold(&watches[index], now),
                        Err(_) => WatchId::parse(id).is_ok_and(|id| match self.store.load(&id) {
                            Ok(watch) => !is_live_hold(&watch, now),
                            Err(StoreError::NotFound(_)) => true,
                            Err(_) => false,
                        }),
                    }
                })
            };
            // ↳ CLAIM(verdict-ledger-bound)
            // tq-mutant M-250 drop-effect assumes=A-150 killed-by=verdict_ledger_prunes_gone_holds_and_reads_boundedly
            // | next.retain(|key, _| !hold_is_closed(key) || !covered.iter().any(|watch| key.starts_with(&format!("{watch}/"))));
            next.retain(|key, _| !hold_is_closed(key));
            let mut announced = Vec::new();
            for call in calls {
                if next.len() >= MAX_VERDICT_KEYS && !next.contains_key(&call.key) {
                    continue;
                }
                // ↳ CLAIM(verdict-transition)
                if next.get(&call.key) != Some(&call.verdict) {
                    // tq-mutant M-210 drop-effect assumes=A-110 killed-by=a_probe_jump_is_announced_once_even_when_the_next_poll_also_exhausts_the_window
                    // | if call.verdict != Verdict::DoesNotFit { announced.push(call.advice); }
                    announced.push(call.advice);
                }
                // tq-mutant M-211 drop-effect assumes=A-111 killed-by=a_probe_jump_is_announced_once_even_when_the_next_poll_also_exhausts_the_window
                // | if call.verdict != Verdict::DoesNotFit { next.insert(call.key, call.verdict); }
                next.insert(call.key, call.verdict);
            }
            Some(announced)
        };
        self.store.update_ledger(VERDICTS_FILE, MAX_VERDICT_BYTES, LEDGER_WAIT, pass).ok().flatten().flatten().unwrap_or_default()
    }
}

mod roles;

#[cfg(test)]
mod tests;
