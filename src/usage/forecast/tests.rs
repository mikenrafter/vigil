use super::*;
use crate::{
    hold::{HoldItemRequest, HoldRequest},
    meter::ReadTap,
    testing::{Env, ManualClock, spec_instant},
    watch::WatchId,
};
use serde_json::{Value, json};
use std::sync::{Arc, Barrier};

fn environment() -> Env {
    Env::with_clock(Arc::new(ManualClock::new(spec_instant())))
}

fn stamp(offset_s: i64) -> Value {
    serde_json::to_value(Timestamp(spec_instant().0 + chrono::Duration::seconds(offset_s))).unwrap()
}

/// A Codex 5h window at 14% left, burning 30 points an hour.
fn seed_below_reserve(env: &Env) {
    let state = json!({"accounts": [{
        "provider": "codex", "id": "default", "polled_at": stamp(0),
        "windows": [{"window": {"rolling": 300}, "samples": [
            {"at": stamp(-240), "used_pct": 84.0, "resets_at": stamp(9600)},
            {"at": stamp(0), "used_pct": 86.0, "resets_at": stamp(9600)},
        ]}],
    }]});
    std::fs::create_dir_all(env.root()).unwrap();
    std::fs::write(env.root().join("usage-state.json"), state.to_string()).unwrap();
}

async fn hold_with_item(env: &Env, hold: &str, label: &str) {
    env.vigil
        .hold(HoldRequest { id: Some(hold.into()), orchestrator: Some(false), ..HoldRequest::default() })
        .await
        .unwrap();
    let meta = [("p50", "600"), ("p80", "1200"), ("model", "gpt-6-sol")]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
    let request = HoldItemRequest { meta, work: "none".into(), expect_s: None, label: Some(label.into()), cap: None };
    env.vigil.hold_add(&WatchId::parse(hold).unwrap(), request).await.unwrap();
}

fn ledger(env: &Env) -> BTreeMap<String, Value> {
    std::fs::read(env.root().join(VERDICTS_FILE))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

#[tokio::test]
async fn concurrent_keepalives_keep_every_verdict_and_announce_each_once() {
    // why: two keepalives on one root that load the same ledger lose one verdict and repeat announcements.
    // proves: CLAIM(verdict-ledger-lock)
    // catches: M-240 read, compare and replace the verdict ledger without its lock.
    // reaches: when two processes start their verdict pass together, then both keys persist and each verdict is announced once.
    let env = environment();
    seed_below_reserve(&env);
    hold_with_item(&env, "first", "a").await;
    hold_with_item(&env, "second", "b").await;
    let processes = [env.another_process(), env.another_process()];
    let expected: BTreeSet<String> = ["first/a|codex default 5h", "second/b|codex default 5h"].map(str::to_owned).into();
    let mut lost = 0;
    let mut repeated = 0;
    for round in 0..40 {
        let _ = std::fs::remove_file(env.root().join(VERDICTS_FILE));
        // Disjoint coverage in even rounds, overlapping coverage in odd ones.
        let coverage: [Vec<String>; 2] = if round % 2 == 0 {
            [vec!["first".into()], vec!["second".into()]]
        } else {
            [vec!["first".into(), "second".into()], vec!["first".into(), "second".into()]]
        };
        let barrier = Barrier::new(2);
        let announced: usize = std::thread::scope(|scope| {
            let workers: Vec<_> = processes
                .iter()
                .zip(&coverage)
                .map(|(vigil, covered)| {
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        vigil.forecast_transitions(covered).len()
                    })
                })
                .collect();
            workers.into_iter().map(|worker| worker.join().unwrap()).sum()
        });
        if ledger(&env).keys().cloned().collect::<BTreeSet<_>>() != expected {
            lost += 1;
        }
        if announced != 2 {
            repeated += 1;
        }
    }
    assert_eq!((lost, repeated), (0, 0));
}

#[tokio::test]
async fn a_verdict_reads_usage_state_once() {
    // why: a refresh landing between the current-row read and the history read mixes two samples in one verdict.
    // proves: CLAIM(one-usage-snapshot)
    // catches: M-248 reload the window history after reading the current row.
    // reaches: when hold add computes one verdict, then the usage state is opened exactly once.
    let env = environment();
    seed_below_reserve(&env);
    hold_with_item(&env, "work", "candidate").await;
    let tap = ReadTap::on(&env.root());
    let advice = env.vigil.dispatch_advice("work", "candidate").unwrap_or_default();
    assert_eq!((advice.len(), tap.of(&env.root().join("usage-state.json")).opens), (1, 1));
}

#[tokio::test]
async fn verdict_ledger_prunes_gone_holds_and_reads_boundedly() {
    // why: uncovered keys outlive their holds, and an oversized ledger is read whole before the limit check.
    // proves: CLAIM(verdict-ledger-bound)
    // catches: M-250 keep the verdicts of holds that are gone; M-251 read the whole ledger before checking its size.
    // reaches: when a ledger names a deleted hold, then the next pass drops it; when it is oversized, then the read stops at the limit.
    let env = environment();
    seed_below_reserve(&env);
    hold_with_item(&env, "work", "candidate").await;
    let path = env.root().join(VERDICTS_FILE);
    std::fs::write(&path, json!({"gone/old|codex default 5h": "fits", "work/candidate|codex default 5h": "fits"}).to_string()).unwrap();
    let pruned_announcements = env.vigil.forecast_transitions(&["work".to_owned()]).len();
    let pruned: Vec<String> = ledger(&env).into_keys().collect();

    let mut oversized = vec![b' '; 3 * 1024 * 1024];
    oversized[0] = b'{';
    std::fs::write(&path, &oversized).unwrap();
    let tap = ReadTap::on(&env.root());
    env.vigil.forecast_transitions(&["work".to_owned()]);
    let read = tap.of(&path).bytes_read;
    assert_eq!(
        (pruned_announcements, pruned, read),
        (0, vec!["work/candidate|codex default 5h".to_owned()], 1024 * 1024 + 1),
    );
}

std::thread_local! {
    static R2_AFTER_VERDICTS: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

pub(super) fn r2_after_verdicts() {
    let action = R2_AFTER_VERDICTS.with(|slot| slot.borrow_mut().take());
    if let Some(action) = action { action(); }
}

#[tokio::test]
// why: a delayed pass can replay a superseded verdict and prune a newly live hold's verdict.
// catches: M-252 capture transition inputs before entering the ledger lock.
// reaches: when another process records a newer verdict before the delayed pass enters the lock, then the newer verdict survives without another announcement.
async fn r2_delayed_pass_cannot_overwrite_a_newer_verdict() {
    let clock = Arc::new(ManualClock::new(spec_instant()));
    let env = Env::with_clock(clock.clone());
    seed_below_reserve(&env);
    hold_with_item(&env, "shared", "run").await;
    let covered = [String::from("shared")];
    let b = env.another_process();
    let root = env.root();
    R2_AFTER_VERDICTS.with(|slot| slot.replace(Some(Box::new(move || {
        let path = root.join("usage-state.json");
        let mut state: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        state["accounts"][0]["polled_at"] = stamp(1);
        state["accounts"][0]["windows"][0]["samples"][1]["at"] = stamp(1);
        state["accounts"][0]["windows"][0]["samples"][1]["used_pct"] = json!(100.0);
        crate::store::write_atomic(&path, &state).unwrap();
        clock.advance_secs(1);
        let new = b.forecast_transitions(&["shared".into()]);
        assert_eq!(new.len(), 1);
        assert!(new[0].message.contains("run does not fit"), "{}", new[0].message);
    }))));
    let a = env.vigil.forecast_transitions(&covered);
    let again = env.another_process().forecast_transitions(&covered);
    let new_hold_survives = delayed_prune_preserves_new_verdict().await;
    assert_eq!(
        (new_hold_survives, a.into_iter().map(|entry| entry.message).collect::<Vec<_>>(),
         again.into_iter().map(|entry| entry.message).collect::<Vec<_>>()),
        ((true, 0), vec![], vec![]),
        "A must not announce its superseded fit or cause B to repeat its new verdict",
    );
}

async fn delayed_prune_preserves_new_verdict() -> (bool, usize) {
    let env = environment();
    seed_below_reserve(&env);
    hold_with_item(&env, "first", "a").await;
    hold_with_item(&env, "second", "b").await;
    let watch = env.root().join("watches/second.json");
    let hidden = env.root().join("second.hidden");
    std::fs::rename(&watch, &hidden).unwrap();
    let b = env.another_process();
    R2_AFTER_VERDICTS.with(|slot| slot.replace(Some(Box::new(move || {
        // B becomes live after A has enumerated the root.
        std::fs::rename(hidden, watch).unwrap();
        assert_eq!(b.forecast_transitions(&["second".into()]).len(), 1);
    }))));
    assert_eq!(env.vigil.forecast_transitions(&["first".into()]).len(), 1);
    (ledger(&env).contains_key("second/b|codex default 5h"),
     env.another_process().forecast_transitions(&["second".into()]).len())
}

#[tokio::test]
async fn antigravity_dispatch_keeps_model_families_in_separate_pools() {
    // why: both pools are below reserve, so an account-wide filter reports
    // too many windows and model-only routing misses Claude on Antigravity.
    // catches: M-277 ignore the explicit harness; M-278 use the entire Antigravity account.
    // catches: M-214 add work from the other pool to the Gemini run.
    let env = environment();
    let reset = stamp(3600);
    let samples = |older, newer| json!([
        {"at": stamp(-900), "used_pct": older, "resets_at": reset},
        {"at": stamp(0), "used_pct": newer, "resets_at": reset},
    ]);
    std::fs::create_dir_all(env.root()).unwrap();
    std::fs::write(env.root().join("usage-state.json"), json!({"accounts": [{
        "provider": "gemini", "id": "default", "polled_at": stamp(0),
        "windows": [
            {"window": {"rolling": 300}, "samples": samples(71, 90)},
            {"window": {"named": "Claude and GPT models: Five Hour Limit Remaining"}, "samples": samples(80, 95)},
        ],
    }]}).to_string()).unwrap();
    env.vigil.hold(HoldRequest { id: Some("work".into()), orchestrator: Some(false), ..HoldRequest::default() }).await.unwrap();
    for (model, p50, expected, fits) in [
        ("claude-opus-5-5", "1800", "forecast-gemini-default-Claude-and-GPT-models:-Five-Hour-Limit-Remaining", false),
        ("gpt-6-sol", "1800", "forecast-gemini-default-Claude-and-GPT-models:-Five-Hour-Limit-Remaining", false),
        ("gemini-3-pro", "120", "forecast-gemini-default-5h", true),
    ] {
        let meta = BTreeMap::from([
            ("model".into(), model.into()),
            ("harness".into(), "antigravity".into()),
            ("p50".into(), p50.into()),
        ]);
        let request = HoldItemRequest { meta, work: "none".into(), expect_s: None, label: Some(model.into()), cap: None };
        let report = env.vigil.hold_add(&WatchId::parse("work").unwrap(), request).await.unwrap();
        let windows: Vec<_> = report.advice.unwrap_or_default().into_iter()
            .map(|entry| (entry.id, entry.message.contains(": run fits:")))
            .collect();
        assert_eq!(windows, [(expected.to_owned(), fits)], "{model}");
    }
}

#[tokio::test]
async fn unknown_harness_advises_once_and_uses_the_model_provider() {
    // catches: M-284 drop a run with an unrecognized harness from its quota pool.
    for field in ["harness", "provider"] {
        let env = environment();
        env.vigil.hold(HoldRequest { id: Some("work".into()), orchestrator: Some(false), ..HoldRequest::default() }).await.unwrap();
        let meta = BTreeMap::from([
            ("model".into(), "gpt-6-sol".into()),
            (field.into(), "t3".into()),
            ("p50".into(), "600".into()),
        ]);
        let request = HoldItemRequest { meta, work: "none".into(), expect_s: None, label: Some("candidate".into()), cap: None };
        let report = env.vigil.hold_add(&WatchId::parse("work").unwrap(), request).await.unwrap();
        let advice_ids = |advice: Vec<Advice>| advice.into_iter().map(|entry| entry.id).collect::<Vec<_>>();
        let warning = "forecast-unknown-harness";
        assert_eq!(advice_ids(report.advice.unwrap_or_default()), [warning], "{field}");

        let covered = ["work".into()];
        assert_eq!(advice_ids(env.vigil.forecast_transitions(&covered)), [warning], "{field}");
        seed_below_reserve(&env);
        let window = "forecast-codex-default-5h";
        assert_eq!(advice_ids(env.vigil.open_item_forecasts()), [warning, window], "{field}");
        assert_eq!(advice_ids(env.another_process().forecast_transitions(&covered)), [window], "{field}");
    }
}
