use super::{
    Account, BROKEN_AFTER, ProbeResult, Provider, Reading, UsageStore, Window, decode,
    probe_command,
};
use crate::{
    clock::Timestamp,
    fault::FaultPlan,
    hold::HoldRequest,
    meter::ReadTap,
    store::Store,
    testing::{Env, ManualClock, spec_instant, write_script},
    usage::WindowSample,
};
use std::{
    cell::Cell, fs, future::ready, io::Write as _, path::Path, process::Stdio, sync::Arc,
    time::Duration,
};

const ACCOUNT: Account<'_> = Account {
    provider: Provider::Claude,
    id: "team",
};
const SHORT: Window = Window::Rolling(300);
const WEEK: Window = Window::Rolling(10_080);
const AFTER_POLL: u64 = 240;

type RollingReading = (u32, f32, Option<i64>);

fn window_values(readings: ProbeResult) -> Result<Vec<RollingReading>, String> {
    readings.map(|readings| {
        let mut rolling: Vec<_> = readings
            .into_iter()
            .filter_map(|(kind, sample)| match kind {
                Window::Rolling(minutes) => Some((
                    minutes,
                    sample.used_pct,
                    sample.resets_at.map(|at| at.0.timestamp()),
                )),
                Window::Named(_) => None,
            })
            .collect();
        rolling.sort_by_key(|row| row.0);
        rolling
    })
}

#[test]
fn claude_maps_five_hour_and_weekly_utilization() {
    // why: Claude reports used utilization in two independent account windows.
    // proves: CLAIM(claude-window-mapping)
    // catches: M-110 read the weekly utilization from five_hour.
    let body = r#"{"five_hour":{"utilization":72,"resets_at":"2027-01-15T08:00:00Z"},"seven_day":{"utilization":9,"resets_at":null}}"#;
    assert_eq!(
        window_values(decode(Provider::Claude, body, spec_instant())),
        Ok(vec![(300, 72.0, Some(1_800_000_000)), (10_080, 9.0, None)])
    );
}

#[test]
fn codex_window_duration_wins_over_rpc_slot() {
    // why: Codex primary can be weekly, as in the pinned uw-adapters capture.
    // proves: CLAIM(codex-window-duration)
    // catches: M-111 map primary to five hours by position.
    let body = r#"{"result":{"rateLimits":{"primary":{"usedPercent":84,"windowDurationMins":10080,"resetsAt":1800000000},"secondary":{"usedPercent":7,"windowDurationMins":300,"resetsAt":1800000100}}}}"#;
    assert_eq!(
        window_values(decode(Provider::Codex, body, spec_instant())),
        Ok(vec![
            (300, 7.0, Some(1_800_000_100)),
            (10_080, 84.0, Some(1_800_000_000))
        ])
    );
}

#[test]
fn gemini_remaining_percent_becomes_used_percent() {
    // why: agy TSV contains quota left. The estimator takes quota used.
    // proves: CLAIM(gemini-used-percent)
    // catches: M-112 feed the remaining percentage directly into used_pct.
    let body = concat!(
        "Gemini Models\tWeekly Limit Remaining\t83%\t2027-01-15T08:00:00Z\n",
        "Gemini Models\tFive Hour Limit Remaining\t39%\tN/A\n",
    );
    assert_eq!(
        window_values(decode(Provider::Gemini, body, spec_instant())),
        Ok(vec![(300, 61.0, None), (10_080, 17.0, Some(1_800_000_000))])
    );
}

#[test]
fn invalid_percentages_do_not_become_samples() {
    // why: invalid provider data can poison rates or look like a full window if clamped.
    // proves: CLAIM(valid-used-percent)
    // catches: M-113 accept a parsed percentage without checking the closed 0..=100 range.
    let at = spec_instant();
    for (remaining, expected) in [
        ("-0.01", None),
        ("100.01", None),
        ("NaN", None),
        ("inf", None),
        ("0", Some(100.0)),
        ("100", Some(0.0)),
    ] {
        let body = format!("Gemini Models\tFive Hour Limit Remaining\t{remaining}%\tN/A\n");
        let normalized = window_values(decode(Provider::Gemini, &body, at))
            .map(|rows| rows.into_iter().map(|row| row.1).collect::<Vec<_>>())
            .map_err(|_| ());
        assert_eq!(
            normalized,
            expected.map(|used| vec![used]).ok_or(()),
            "{remaining}"
        );
    }
}

fn sample(at: Timestamp, pct: f32, reset: Timestamp) -> WindowSample {
    WindowSample {
        at,
        used_pct: pct,
        resets_at: Some(reset),
    }
}

fn payload(window: Window, at: Timestamp, pct: f32, reset: Timestamp) -> ProbeResult {
    Ok(vec![(window, sample(at, pct, reset))])
}

fn used(reading: Reading) -> Result<f32, String> {
    match reading {
        Reading::Known(sample) => Ok(sample.used_pct),
        Reading::Unknown(error) => Err(error),
    }
}

fn environment() -> Env {
    Env::with_clock(Arc::new(ManualClock::new(spec_instant())))
}

async fn active(env: &Env) -> crate::watch::WatchId {
    env.vigil
        .hold(HoldRequest::default())
        .await
        .unwrap()
        .watch_id
}

#[tokio::test]
async fn failed_refresh_replaces_a_fresh_reading_with_its_error() {
    // why: R1 requires the next reader to see the failed probe even inside the cache lifetime.
    // proves: CLAIM(failure-is-unknown)
    // catches: M-114 leave the last successful reading current on a probe error.
    // reaches: when the second probe fails, then the reader reports its error.
    let env = environment();
    active(&env).await;
    let store = UsageStore::new(Store::new(env.root()));
    let first = spec_instant();
    let second = first.plus_secs(AFTER_POLL);
    store
        .refresh(ACCOUNT, first, || {
            ready(payload(SHORT, first, 63.0, first.plus_secs(18_000)))
        })
        .await
        .unwrap();
    let before = used(store.read(ACCOUNT, &SHORT, first));
    let failure = "provider authorization expired";
    store
        .refresh(ACCOUNT, second, || ready(Err(failure.into())))
        .await
        .unwrap();
    assert_eq!(
        (before, used(store.read(ACCOUNT, &SHORT, second))),
        (Ok(63.0), Err(failure.into()))
    );
}

fn percents(samples: Vec<WindowSample>) -> Vec<f32> {
    samples.into_iter().map(|sample| sample.used_pct).collect()
}

#[tokio::test]
async fn history_keeps_two_instances_per_provider_account_and_window() {
    // why: UWT-5 limits stored history per key. Each of the other key components can differ alone.
    // proves: CLAIM(two-window-history)
    // catches: M-115 skip eviction when a third window instance arrives.
    let env = environment();
    active(&env).await;
    let root = env.root();
    let store = UsageStore::new(Store::new(&root));
    let other_account = Account {
        id: "personal",
        ..ACCOUNT
    };
    let other_provider = Account {
        provider: Provider::Codex,
        ..ACCOUNT
    };
    let first = spec_instant();
    let reset_other = first.plus_secs(200_000);
    for (index, pct) in [11.0, 22.0, 33.0].into_iter().enumerate() {
        let at = first.plus_secs(index as u64 * 18_000);
        let reset = at.plus_secs(18_000);
        let mut rows = vec![(SHORT, sample(at, pct, reset))];
        if index == 0 {
            rows.push((WEEK, sample(at, 44.0, reset_other)));
        }
        store
            .refresh(ACCOUNT, at, || ready(Ok(rows)))
            .await
            .unwrap();
    }
    for (account, pct) in [(other_account, 55.0), (other_provider, 66.0)] {
        store
            .refresh(account, first, || {
                ready(payload(SHORT, first, pct, reset_other))
            })
            .await
            .unwrap();
    }
    // Reopen from disk. 19:03:11Z is both the discarded observation's reset and
    // the kept 22% observation's time, so exactly one copy may remain.
    let store = UsageStore::new(Store::new(&root));
    let state = fs::read_to_string(root.join("usage-state.json")).unwrap_or_default();
    assert_eq!(
        (
            percents(store.history(ACCOUNT, &SHORT, 10)),
            percents(store.history(ACCOUNT, &WEEK, 10)),
            percents(store.history(other_account, &SHORT, 10)),
            percents(store.history(other_provider, &SHORT, 10)),
            state.matches("2026-10-29T19:03:11Z").count(),
        ),
        (vec![22.0, 33.0], vec![44.0], vec![55.0], vec![66.0], 1)
    );
}

#[tokio::test]
async fn refresh_opens_at_two_hundred_forty_seconds() {
    // why: R2 shares one completed poll between callers on the same root.
    // proves: CLAIM(account-poll-cadence)
    // catches: M-116 keep the next-due time set at the 240-second boundary.
    // reaches: when the poll ages from 239 to 240 seconds, then another caller may refresh.
    let env = environment();
    active(&env).await;
    let first = spec_instant();
    let reset = first.plus_secs(18_000);
    let calls = Cell::new(0);
    let mut seen = Vec::new();
    for (elapsed, pct) in [(0, 10.0), (239, 90.0), (240, 30.0)] {
        let store = UsageStore::new(Store::new(env.root()));
        let at = first.plus_secs(elapsed);
        store
            .refresh(ACCOUNT, at, || {
                calls.set(calls.get() + 1);
                ready(payload(SHORT, at, pct, reset))
            })
            .await
            .unwrap();
        seen.push((calls.get(), used(store.read(ACCOUNT, &SHORT, at))));
    }
    assert_eq!(seen, [(1, Ok(10.0)), (1, Ok(10.0)), (2, Ok(30.0))]);
}

#[tokio::test]
async fn a_cache_read_expires_only_after_two_poll_intervals() {
    // why: R2 permits reuse for 480 seconds, then reports unknown.
    // proves: CLAIM(cache-freshness)
    // catches: M-117 keep returning the last success indefinitely.
    // reaches: when a success ages past 480 seconds, then its percentage is unavailable.
    let env = environment();
    active(&env).await;
    let store = UsageStore::new(Store::new(env.root()));
    let start = spec_instant();
    store
        .refresh(ACCOUNT, start, || {
            ready(payload(SHORT, start, 48.0, start.plus_secs(18_000)))
        })
        .await
        .unwrap();
    assert_eq!(
        (
            used(store.read(ACCOUNT, &SHORT, start.plus_secs(480))),
            used(store.read(ACCOUNT, &SHORT, start.plus_secs(481))).is_err()
        ),
        (Ok(48.0), true)
    );
}

#[tokio::test]
async fn refresh_requires_a_live_hold() {
    // why: polling consumes provider calls only while Vigil is in use.
    // proves: CLAIM(live-hold-polling)
    // catches: M-118 bypass the live-hold guard.
    // reaches: when a hold starts and is later cancelled, then only its live period permits a poll.
    let env = environment();
    let store = UsageStore::new(Store::new(env.root()));
    let calls = Cell::new(0);
    let first = spec_instant();
    let reset = first.plus_secs(18_000);
    let calls_ref = &calls;
    let refresh = |at, pct| {
        store.refresh(ACCOUNT, at, move || {
            calls_ref.set(calls_ref.get() + 1);
            ready(payload(SHORT, at, pct, reset))
        })
    };

    refresh(first, 10.0).await.unwrap();
    let idle = calls.get();
    let hold = active(&env).await;
    refresh(first.plus_secs(240), 20.0).await.unwrap();
    let live = calls.get();
    env.vigil.cancel(&hold).await.unwrap();
    let later = first.plus_secs(480);
    refresh(later, 99.0).await.unwrap();

    assert_eq!(
        (
            idle,
            live,
            calls.get(),
            used(store.read(ACCOUNT, &SHORT, later))
        ),
        (0, 1, 1, Ok(20.0))
    );
}

async fn await_file(path: &Path, child: &mut tokio::process::Child) -> bool {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if path.exists() {
                return true;
            }
            if child.try_wait().unwrap().is_some() {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or(false)
}

async fn race_worker(root: &Path, role: &str) {
    let store = if role == "first" {
        Store::new(root)
    } else {
        let barrier = root.join("contender");
        Store::new(root).with_faults(
            FaultPlan::parse(&format!(
                "lock-wait:hold={}:1:credit.lock",
                barrier.display(),
            ))
            .unwrap(),
        )
    };
    let first = spec_instant();
    UsageStore::new(store)
        .refresh(ACCOUNT, first, || async {
            let mut calls = fs::OpenOptions::new()
                .append(true)
                .create(true)
                .open(root.join("calls"))
                .unwrap();
            writeln!(calls, "{}", std::process::id()).unwrap();
            if role == "first" {
                fs::write(root.join("probe-ready"), "").unwrap();
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !root.join("probe-release").exists() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
            }
            let pct = if role == "first" { 19.0 } else { 91.0 };
            payload(SHORT, first, pct, first.plus_secs(18_000))
        })
        .await
        .unwrap();
}

#[tokio::test]
// tq: allow guarded-assert The re-executed worker refreshes once. The parent checks both exits and the persisted sample.
async fn contending_processes_share_the_credit_lock_and_persist_one_sample() {
    // why: R2 needs serialization across OS processes through the existing credit.lock.
    // proves: CLAIM(shared-usage-lock)
    // catches: M-119 start the probe before the locked cadence check.
    // reaches: when the contender encounters A inside its probe, then only A's sample is committed.
    if let Some(root) = std::env::var_os("VIGIL_USAGE_TEST_RACE_ROOT") {
        race_worker(
            Path::new(&root),
            &std::env::var("VIGIL_USAGE_TEST_RACE_ROLE").unwrap(),
        )
        .await;
        return;
    }
    let env = environment();
    active(&env).await;
    let root = env.root();
    let spawn = |role: &str| {
        let name = module_path!().strip_prefix("vigil::").unwrap();
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!(
                    "{name}::contending_processes_share_the_credit_lock_and_persist_one_sample"
                ),
            ])
            .env("VIGIL_USAGE_TEST_RACE_ROOT", &root)
            .env("VIGIL_USAGE_TEST_RACE_ROLE", role)
            .stdout(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let mut first = spawn("first");
    let first_pid = first.id().unwrap().to_string();
    let in_probe = await_file(&root.join("probe-ready"), &mut first).await;
    let credit_held = matches!(Store::new(&root).try_lock_credit(), Ok(None));
    let mut second = spawn("second");
    let contended = await_file(&root.join("contender.waiting"), &mut second).await;
    fs::write(root.join("probe-release"), "").unwrap();
    let first_exit = tokio::time::timeout(Duration::from_secs(6), first.wait()).await;
    fs::write(root.join("contender"), "").unwrap();
    let second_exit = tokio::time::timeout(Duration::from_secs(6), second.wait()).await;
    let calls = fs::read_to_string(root.join("calls")).unwrap_or_default();
    let store = UsageStore::new(Store::new(root));
    assert_eq!(
        (
            in_probe,
            credit_held,
            contended,
            first_exit.is_ok_and(|exit| exit.is_ok_and(|status| status.success())),
            second_exit.is_ok_and(|exit| exit.is_ok_and(|status| status.success())),
            calls.lines().collect::<Vec<_>>(),
            percents(store.history(ACCOUNT, &SHORT, 10)),
        ),
        (
            true,
            true,
            true,
            true,
            true,
            vec![first_pid.as_str()],
            vec![19.0]
        )
    );
}

fn stopped(pid: u32) -> bool {
    match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(error) => error.kind() == std::io::ErrorKind::NotFound,
        Ok(stat) => stat
            .rsplit_once(')')
            .is_some_and(|(_, fields)| fields.trim_start().starts_with('Z')),
    }
}

#[tokio::test]
async fn timed_out_probe_kills_a_child_that_outlived_its_parent() {
    // why: S7 covers the process group. A background child can keep stdout open after its parent exits.
    // proves: CLAIM(S7), CLAIM(usage-probe-process-group)
    // catches: M-120 kill only the top-level child on timeout.
    // reaches: when the exited shell leaves its stdout open in a descendant, then the timeout kills that descendant.
    let dir = tempfile::tempdir().unwrap();
    let pid_file = dir.path().join("pid");
    let script = dir.path().join("probe");
    write_script(
        &script,
        &format!("sleep 60 &\necho $! > '{}'\n", pid_file.display()),
    );
    let mut command = tokio::process::Command::new(&script);
    let result = tokio::time::timeout(
        Duration::from_secs(4),
        probe_command(&mut command, Duration::from_millis(400)),
    )
    .await;
    let pid = fs::read_to_string(&pid_file)
        .ok()
        .and_then(|text| text.trim().parse::<u32>().ok());
    let dead = match pid {
        Some(pid) => tokio::time::timeout(Duration::from_secs(2), async {
            while !stopped(pid) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok(),
        None => false,
    };
    if let Some(pid) = pid.filter(|_| !dead) {
        let _ = std::process::Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status();
    }
    let control = dir.path().join("healthy");
    write_script(&control, "printf 'healthy'");
    let output = probe_command(
        &mut tokio::process::Command::new(control),
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        (
            output,
            result.is_ok_and(|probe| probe.is_err()),
            pid.is_some(),
            dead
        ),
        (Ok("healthy".into()), true, true, true)
    );
}

#[tokio::test]
async fn a_consecutive_outage_announces_once_at_the_threshold() {
    // why: R1 requires one outage line, anchored to the first failure's timestamp.
    // proves: CLAIM(probe-outage-announcement)
    // catches: M-121 emit the outage line on every failure at or beyond the threshold.
    // reaches: when an outage crosses the consecutive-failure threshold, then only that tick announces it.
    let env = environment();
    active(&env).await;
    let first = spec_instant();
    let mut notices = Vec::new();
    for index in 0..BROKEN_AFTER + 2 {
        // Reopen for each caller to catch an outage counter kept only in memory.
        let store = UsageStore::new(Store::new(env.root()));
        let at = first.plus_secs(u64::from(index) * AFTER_POLL);
        let notice = store
            .refresh(ACCOUNT, at, || ready(Err("bad credentials".into())))
            .await
            .unwrap();
        notices.extend(notice.map(|line| (index + 1, line)));
    }
    assert_eq!(
        notices,
        [(
            BROKEN_AFTER,
            "probe broken since 2026-10-29T14:03:11Z".into()
        )]
    );
}

#[tokio::test]
async fn reading_state_stops_before_consuming_an_oversized_file() {
    // why: the uw leak came from reading full history. Retention limits alone cannot bound reads of old data.
    // proves: CLAIM(bounded-usage-state-read)
    // catches: M-122 read the entire state file before enforcing the store's size limit.
    let env = environment();
    active(&env).await;
    let root = env.root();
    let state_path = root.join("usage-state.json");
    let store = UsageStore::new(Store::new(&root));
    let at = spec_instant();
    store
        .refresh(ACCOUNT, at, || {
            ready(payload(SHORT, at, 63.0, at.plus_secs(18_000)))
        })
        .await
        .unwrap();
    let (small, observed_bytes) = {
        let tap = ReadTap::on(&root);
        (
            used(store.read(ACCOUNT, &SHORT, at)),
            tap.of(&state_path).bytes_read,
        )
    };

    // Whitespace is legal before JSON, so a reader cannot reject this file
    // at the first byte.
    const OVERSIZED: u64 = 32 * 1024 * 1024;
    let mut old = fs::File::create(&state_path).unwrap();
    let whitespace = vec![b' '; 1024 * 1024];
    for _ in 0..32 {
        old.write_all(&whitespace).unwrap();
    }
    old.write_all(b"{}").unwrap();
    drop(old);

    let tap = ReadTap::on(&root);
    let current = used(UsageStore::new(Store::new(&root)).read(ACCOUNT, &SHORT, at));
    let read = tap.of(&state_path).bytes_read;
    assert_eq!(
        (
            small,
            observed_bytes > 0,
            current.is_err(),
            read < OVERSIZED
        ),
        (Ok(63.0), true, true, true),
        "read {read} bytes from a {OVERSIZED}-byte prefix"
    );
}

mod polling_holdouts;

#[tokio::test]
async fn rows_list_every_window_and_a_failed_poll_hides_its_numbers() {
    // why: `vigil usage`, advice and credit read only `rows`; a failed poll
    //      must reach every window there, and an account that never had a
    //      sample still shows its error.
    // proves: CLAIM(failure-is-unknown)
    // catches: M-114 leave the last successful reading current on a probe error.
    // reaches: when one account's second poll fails and another's first poll fails, then both show their errors and no number.
    let env = environment();
    active(&env).await;
    let store = UsageStore::new(Store::new(env.root()));
    let first = spec_instant();
    let second = first.plus_secs(AFTER_POLL);
    let fresh = Account { provider: Provider::Codex, id: "default" };
    store.refresh(ACCOUNT, first, || ready(payload(SHORT, first, 63.0, first.plus_secs(18_000)))).await.unwrap();
    store.refresh(fresh, first, || ready(Err("codex is not signed in".into()))).await.unwrap();
    let healthy: Vec<_> = store.rows(first).into_iter().map(|row| (row.provider, row.window, used(row.reading))).collect();
    store.refresh(ACCOUNT, second, || ready(Err("HTTP 401".into()))).await.unwrap();
    let failed: Vec<_> = store.rows(second).into_iter().map(|row| (row.provider, row.window, used(row.reading))).collect();
    assert_eq!(
        (healthy, failed),
        (
            vec![(Some(Provider::Claude), Some(SHORT), Ok(63.0)), (Some(Provider::Codex), None, Err("codex is not signed in".into()))],
            vec![(Some(Provider::Claude), Some(SHORT), Err("HTTP 401".into())), (Some(Provider::Codex), None, Err("codex is not signed in".into()))],
        )
    );
}

#[tokio::test]
async fn a_window_the_latest_poll_left_out_is_unknown_at_once() {
    // why: R1 (holdout guidance G2): a provider can stop reporting a window
    //      (Gemini answers 5h but not weekly). The weekly sample from the
    //      poll before is still inside the cache lifetime, so without a mark
    //      it would read as current until it expired. A later poll that
    //      reports the window again makes it current.
    // proves: CLAIM(unreported-is-unknown)
    // catches: M-184 leave a window the latest successful poll left out readable from the cache.
    // reaches: when the second poll returns only 5h, then the weekly row is unknown in the same read that shows the new 5h number.
    let env = environment();
    active(&env).await;
    let store = UsageStore::new(Store::new(env.root()));
    let (first, second, third) = (spec_instant(), spec_instant().plus_secs(AFTER_POLL), spec_instant().plus_secs(2 * AFTER_POLL));
    let reset = first.plus_secs(18_000);
    let both = |at| Ok(vec![(SHORT, sample(at, 10.0, reset)), (WEEK, sample(at, 40.0, reset))]);
    let rows = |at| store.rows(at).into_iter().map(|row| (row.window, used(row.reading))).collect::<Vec<_>>();
    store.refresh(ACCOUNT, first, || ready(both(first))).await.unwrap();
    store.refresh(ACCOUNT, second, || ready(payload(SHORT, second, 20.0, reset))).await.unwrap();
    let left_out = rows(second);
    store.refresh(ACCOUNT, third, || ready(both(third))).await.unwrap();
    assert_eq!(
        (left_out, rows(third)),
        (
            vec![(Some(SHORT), Ok(20.0)), (Some(WEEK), Err("the latest poll did not report this window".into()))],
            vec![(Some(SHORT), Ok(10.0)), (Some(WEEK), Ok(40.0))],
        )
    );
}

#[tokio::test]
async fn a_sample_read_after_its_own_reset_is_unknown() {
    // why: a sample describes its window instance only until that instance resets; 0% left would outlive the refill.
    // proves: CLAIM(reset-ends-reading)
    // catches: M-241 serve a fresh sample after its own reset.
    // reaches: when a used-up window resets 20 s after its poll, then a read at 21 s is unknown in read and rows.
    let env = environment();
    active(&env).await;
    let store = UsageStore::new(Store::new(env.root()));
    let polled = spec_instant();
    let reset = polled.plus_secs(20);
    store
        .refresh(ACCOUNT, polled, || ready(payload(SHORT, polled, 100.0, reset)))
        .await
        .unwrap();
    let after = polled.plus_secs(21);
    let rows: Vec<bool> = store.rows(after).iter().map(|row| matches!(row.reading, Reading::Known(_))).collect();
    assert_eq!(
        (used(store.read(ACCOUNT, &SHORT, polled.plus_secs(19))), used(store.read(ACCOUNT, &SHORT, after)).is_err(), rows),
        (Ok(100.0), true, vec![false]),
    );
}

std::thread_local! {
    static R2_AFTER_STATE_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

pub(super) fn r2_after_state_read() {
    let action = R2_AFTER_STATE_READ.with(|slot| slot.borrow_mut().take());
    if let Some(action) = action { action(); }
}

#[test]
// why: recovery between reading a sample and reading its failure marker must not expose the old quota.
// catches: M-254 read only the separate legacy markers after loading the samples.
// reaches: when recovery publishes after the state read, then that read cannot resurrect the old quota.
fn r2_recovery_cannot_unmask_a_pre_failure_snapshot() {
    use serde_json::json;
    let env = environment();
    let root = env.root();
    let now = spec_instant();
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("usage-state.json");
    let marks = root.join("usage-unpublished.json");
    let state = |at, pct| json!({"accounts": [{"provider": "claude", "id": "default",
        "polled_at": at, "windows": [{"window": {"rolling": 300}, "samples": [
            {"at": at, "used_pct": pct, "resets_at": now.plus_secs(9000)}
        ]}]
    }]});
    let failed = json!([{"provider": "claude", "id": "default",
        "at": now.minus_secs(240), "error": "refresh was not saved"
    }]);
    let mut old = state(now.minus_secs(245), 55);
    old["unpublished"] = failed.clone();
    crate::store::write_atomic(&path, &old).unwrap();
    crate::store::write_atomic(&marks, &failed).unwrap();
    let store = UsageStore::new(Store::new(&root));
    assert!(matches!(store.rows(now)[0].reading, Reading::Unknown(_)));

    let mut recovery = state(now, 82);
    recovery["unpublished"] = json!([]);
    R2_AFTER_STATE_READ.with(|slot| slot.replace(Some(Box::new(move || {
        // Recovery publishes the newer state before clearing the old marks file.
        let store = Store::new(&root);
        let _credit = store.try_lock_credit().unwrap().unwrap();
        crate::store::write_atomic(&path, &recovery).unwrap();
        crate::store::write_atomic(&marks, &json!([])).unwrap();
    }))));
    let rows = store.rows(now);
    let unknown_or_recovered = matches!(&rows[0].reading, Reading::Unknown(_))
        || matches!(&rows[0].reading, Reading::Known(sample) if sample.used_pct == 82.0);
    assert!(unknown_or_recovered);
    assert!(matches!(&store.rows(now)[0].reading, Reading::Known(sample) if sample.used_pct == 82.0));
}

#[tokio::test]
// why: if the state path refuses both writes, only the process that tried them knows why the quota is unknown.
// catches: M-259 suppress the state-write advisory; M-117 treat cached quota as current past its TTL.
// reaches: when both writes to a readable state path fail, then the writer warns and a fresh reader still obeys the TTL.
async fn r3_unwritable_state_warns_the_writer_and_bounds_other_readers() {
    let first = spec_instant();
    if let Some(root) = std::env::var_os("VIGIL_USAGE_TEST_OBSERVER_ROOT") {
        let reader = UsageStore::new(Store::new(Path::new(&root)));
        let observe = |now| used(reader.read(ACCOUNT, &SHORT, now));
        let expiry = first.plus_secs(480);
        assert_eq!(observe(expiry), Ok(55.0));
        let after_expiry = expiry.plus_duration(Duration::from_nanos(1));
        assert!(matches!(observe(after_expiry), Err(reason) if reason.contains("cache lifetime")));
        return;
    }
    let env = environment();
    active(&env).await;
    let root = env.root();
    let path = root.join("usage-state.json");
    let reset = first.plus_secs(18_000);
    let store = Store::new(&root);
    UsageStore::new(store.clone())
        .refresh(ACCOUNT, first, || ready(payload(SHORT, first, 55.0, reset)))
        .await.unwrap();

    let faults = FaultPlan::parse("credit@rename:13:all:usage-state.json").unwrap();
    let failures = env.vigil.usage_unpublished.clone();
    let writer = UsageStore::with_failures(store.clone().with_faults(faults.clone()), failures.clone());
    let due = first.plus_secs(AFTER_POLL);
    assert!(writer.refresh(ACCOUNT, due, || ready(Err("provider refused the poll".into()))).await.is_err());
    assert_eq!(faults.injected(crate::fault::WriteKind::CreditState, crate::fault::Stage::Rename), 2);

    let module = module_path!().strip_prefix("vigil::").unwrap();
    let mut observer = tokio::process::Command::new(std::env::current_exe().unwrap());
    observer.args(["--exact", &format!("{module}::r3_unwritable_state_warns_the_writer_and_bounds_other_readers")])
        .env("VIGIL_USAGE_TEST_OBSERVER_ROOT", &root)
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(6), observer.output()).await.unwrap().unwrap();
    assert!(output.status.success(), "observer failed: {}", String::from_utf8_lossy(&output.stdout));
    assert!(matches!(writer.read(ACCOUNT, &SHORT, due), Reading::Unknown(_)));

    let warning = || env.vigil.usage_advice().into_iter().find(|row| row.id == "usage-state-unwritable");
    let shown = warning().map(|row| (row.kind, row.message.contains(path.to_str().unwrap())));
    assert_eq!(
        shown, Some((crate::advisory_eval::AdviceKind::Unavailable, true)),
        "expected the writer to warn about {}", path.display(),
    );

    UsageStore::with_failures(store, failures)
        .refresh(ACCOUNT, first.plus_secs(480), || ready(payload(SHORT, first.plus_secs(480), 60.0, reset)))
        .await.unwrap();
    assert!(warning().is_none(), "a successful publication clears the warning");
}

#[tokio::test]
// why: an undecodable snapshot must not reopen polling before the local attempt's interval expires.
// catches: M-260 discard the local attempt when the usage file is unreadable.
// reaches: when an unreadable destination prevents publication, then both scheduling and polling honor the local attempt.
async fn r3_unreadable_state_keeps_local_poll_cadence() {
    let env = environment();
    active(&env).await;
    let root = env.root();
    fs::create_dir(root.join("usage-state.json")).unwrap();
    let usage = UsageStore::new(Store::new(&root));
    let first = spec_instant();
    let calls = Cell::new(0);
    let probe = || {
        calls.set(calls.get() + 1);
        ready(Err("provider refused the poll".into()))
    };

    assert!(usage.refresh(ACCOUNT, first, probe).await.is_err());
    let early = first.plus_secs(1);
    let due = first.plus_secs(AFTER_POLL);
    let scheduled = usage.next_due(std::iter::once(ACCOUNT), early);
    let skipped = usage.refresh(ACCOUNT, early, probe).await.ok();
    let retried = usage.refresh(ACCOUNT, due, probe).await.is_err();
    assert_eq!((scheduled, skipped, retried, calls.get()), (Some(due), Some(None), true, 2));
}

#[tokio::test]
// why: restoring a snapshot after a failed publication must preserve the writer's mask, warning and cadence.
// catches: M-261 retire the local mask as soon as a missing or unreadable file decodes.
// reaches: when state reads recover before writes, then the last committed sample stays masked in the writer.
async fn r4_read_recovery_alone_does_not_supersede_failed_publication() {
    let env = environment();
    active(&env).await;
    let root = env.root();
    let path = root.join("usage-state.json");
    let hidden = root.join("last-committed-state");
    let store = Store::new(&root);
    let first = spec_instant();
    let failed_at = first.plus_secs(240);
    let now = failed_at.plus_secs(1);
    let reset = first.plus_secs(18_000);
    let committed = UsageStore::new(store.clone());
    committed
        .refresh(ACCOUNT, first, || ready(payload(SHORT, first, 55.0, reset)))
        .await
        .unwrap();

    // Restore the same committed bytes after a read failure. The injected
    // replacement failure persists throughout.
    fs::rename(&path, &hidden).unwrap();
    fs::create_dir(&path).unwrap();
    let failures = env.vigil.usage_unpublished.clone();
    let faults = FaultPlan::parse("credit@rename:13:all:usage-state.json").unwrap();
    let writer = UsageStore::with_failures(store.with_faults(faults.clone()), failures);
    assert!(writer.refresh(ACCOUNT, failed_at, || ready(Err("poll failed".into()))).await.is_err());
    assert_eq!(faults.injected(crate::fault::WriteKind::CreditState, crate::fault::Stage::Rename), 2);
    let warning = || env.vigil.usage_advice().iter().any(|row| row.id == "usage-state-unwritable");
    assert!(warning());
    assert_eq!(writer.next_due(std::iter::once(ACCOUNT), now), Some(first.plus_secs(480)));
    fs::remove_dir(&path).unwrap();
    fs::rename(&hidden, &path).unwrap();
    assert_eq!(used(committed.read(ACCOUNT, &SHORT, now)), Ok(55.0));

    let due = writer.next_due(std::iter::once(ACCOUNT), now);
    let masked = matches!(writer.read(ACCOUNT, &SHORT, now), Reading::Unknown(_));
    let shown = warning();
    let probes = Cell::new(0);
    let _ = writer.refresh(ACCOUNT, now, || {
        probes.set(probes.get() + 1);
        ready(Err("poll failed".into()))
    }).await;
    assert_eq!((due, masked, shown, probes.get()), (Some(first.plus_secs(480)), true, true, 0));
}

#[tokio::test]
// why: ENOENT can be transient while the old snapshot is moved aside.
// catches: M-261 retire the local mask as soon as a missing or unreadable file decodes.
// reaches: when the missing file reappears byte-for-byte, then the writer still masks and defers.
async fn r5_missing_path_recovery_does_not_supersede_failed_publication() {
    let first = spec_instant();
    r5_recover_original_bytes(first, first.plus_secs(240), false).await;
}

#[tokio::test]
// why: a poll from before a failed write can have a later wall-clock time.
// catches: M-261 retire the local mask as soon as a missing or unreadable file decodes.
// reaches: when the old file reappears after a backwards clock step, then the writer still masks and defers.
async fn r5_clock_rollback_recovery_does_not_supersede_failed_publication() {
    let first = spec_instant();
    r5_recover_original_bytes(first.plus_secs(240), first.plus_secs(120), true).await;
}

async fn r5_recover_original_bytes(
    committed_at: Timestamp,
    failed_at: Timestamp,
    path_is_directory: bool,
) {
    let env = environment();
    active(&env).await;
    let root = env.root();
    let path = root.join("usage-state.json");
    let hidden = root.join("last-committed-state");
    let store = Store::new(&root);
    let now = failed_at.plus_secs(1);
    let due = failed_at.plus_secs(240);
    let committed = UsageStore::new(store.clone());
    committed
        .refresh(ACCOUNT, committed_at, || {
            ready(payload(SHORT, committed_at, 55.0, committed_at.plus_secs(18_000)))
        })
        .await
        .unwrap();

    let previous_bytes = fs::read(&path).unwrap();
    fs::rename(&path, &hidden).unwrap();
    if path_is_directory {
        fs::create_dir(&path).unwrap();
    }
    let faults = FaultPlan::parse("credit@rename:13:all:usage-state.json").unwrap();
    let writer = UsageStore::with_failures(
        store.with_faults(faults.clone()),
        env.vigil.usage_unpublished.clone(),
    );
    assert!(
        writer
            .refresh(ACCOUNT, failed_at, || ready(Err("poll failed".into())))
            .await
            .is_err()
    );
    let injected = || {
        faults.injected(crate::fault::WriteKind::CreditState, crate::fault::Stage::Rename)
    };
    assert_eq!(injected(), 2);
    let warning = || {
        env.vigil.usage_advice().iter().any(|row| row.id == "usage-state-unwritable")
    };
    assert_eq!(writer.next_due(std::iter::once(ACCOUNT), now), Some(due));
    assert!(warning());

    if path_is_directory {
        fs::remove_dir(&path).unwrap();
    }
    fs::rename(&hidden, &path).unwrap();
    assert_eq!(fs::read(&path).unwrap(), previous_bytes);
    assert_eq!(used(committed.read(ACCOUNT, &SHORT, now)), Ok(55.0));

    let scheduled = writer.next_due(std::iter::once(ACCOUNT), now);
    let masked = matches!(writer.read(ACCOUNT, &SHORT, now), Reading::Unknown(_));
    let shown = warning();
    let probes = Cell::new(0);
    let _ = writer
        .refresh(ACCOUNT, now, || {
            probes.set(probes.get() + 1);
            ready(Err("poll failed".into()))
        })
        .await;
    assert_eq!(
        (scheduled, masked, shown, probes.get(), injected()),
        (Some(due), true, true, 0, 2)
    );

    // A real publication supersedes the local failure even if its clock
    // puts its poll before both the original sample and the failed attempt.
    committed
        .refresh(ACCOUNT, committed_at.minus_secs(1), || {
            ready(Err("the provider rejected the recovery poll".into()))
        })
        .await
        .unwrap();
    assert_eq!(
        (warning(), used(writer.read(ACCOUNT, &SHORT, now))),
        (false, Err("the provider rejected the recovery poll".into()))
    );
}

#[test]
fn claude_reset_equal_to_observation_is_unset() {
    // why: a reset at the observation time gives no future expiry.
    // catches: M-276 preserve a provider's sentinel reset in the sample.
    let at = spec_instant();
    let body = format!(r#"{{"five_hour":{{"utilization":0,"resets_at":"{}"}}}}"#, at.0.to_rfc3339());
    assert_eq!(window_values(decode(Provider::Claude, &body, at)), Ok(vec![(300, 0.0, None)]));
}

#[test]
fn codex_past_reset_is_unset() {
    // why: Codex uses Unix seconds for the same reset boundary.
    // catches: M-276 preserve a provider's sentinel reset in the sample.
    let body = r#"{"result":{"rateLimits":{"primary":{"usedPercent":0,"windowDurationMins":300,"resetsAt":0}}}}"#;
    assert_eq!(window_values(decode(Provider::Codex, body, spec_instant())), Ok(vec![(300, 0.0, None)]));
}

#[test]
fn antigravity_untouched_pool_has_no_reset() {
    // why: the recorded agy output reports the Unix epoch for an untouched pool.
    // catches: M-276 preserve a provider's sentinel reset in the sample.
    let at = super::parse_rfc3339("2026-12-03T12:29:00Z").unwrap();
    let body = include_str!("fixtures/agy-usage-2026-12-03T1229Z.tsv");
    let rows = decode(Provider::Gemini, body, at).unwrap();
    assert_eq!(rows[1].1.resets_at, Some(super::parse_rfc3339("2026-12-03T12:46:59Z").unwrap()));
    assert_eq!(rows[3], (
        Window::Named("Claude and GPT models: Five Hour Limit Remaining".into()),
        WindowSample { at, used_pct: 0.0, resets_at: None },
    ));
}

#[tokio::test]
async fn an_unsaved_refresh_unlinks_the_previous_usage_snapshot() {
    // why: a separate reader cannot use a cached number after an unsaved poll
    // if the directory still permits unlinking the previous snapshot.
    // proves: CLAIM(failure-is-unknown)
    // catches: M-246 keep the previous file after failing to replace it.
    let env = environment();
    active(&env).await;
    let store = Store::new(&env.root());
    let first = spec_instant();
    let due = first.plus_secs(AFTER_POLL);
    let reader = UsageStore::new(store.clone());
    reader.refresh(ACCOUNT, first, || ready(payload(SHORT, first, 55.0, first.plus_secs(18_000)))).await.unwrap();
    assert_eq!(used(reader.read(ACCOUNT, &SHORT, due)), Ok(55.0));

    let faults = FaultPlan::parse("credit@rename:28:all:usage-state.json").unwrap();
    let writer = UsageStore::new(store.clone().with_faults(faults));
    assert!(writer.refresh(ACCOUNT, due, || ready(Err("poll failed".into()))).await.is_err());
    assert_eq!(
        (store.usage_state_path().exists(), used(reader.read(ACCOUNT, &SHORT, due))),
        (false, Err("no sample".into())),
    );
}
