use super::*;

#[tokio::test]
async fn a_failed_attempt_uses_the_same_shared_poll_interval() {
    // why: R1 applies the shared rate limit to provider errors during an outage.
    // proves: CLAIM(account-poll-cadence), CLAIM(failure-is-unknown)
    // catches: M-123 ignore the committed attempt time while a provider is in an outage.
    // reaches: when the first poll fails, then another caller must still wait until the next interval.
    let env = environment();
    active(&env).await;
    let first = spec_instant();
    let reset = first.plus_secs(18_000);
    let calls = Cell::new(0);
    let mut seen = Vec::new();
    for elapsed in [0, 239, 240] {
        let store = UsageStore::new(Store::new(env.root()));
        let at = first.plus_secs(elapsed);
        store.refresh(ACCOUNT, at, || {
            calls.set(calls.get() + 1);
            ready(if elapsed == 0 {
                Err("HTTP 401".into())
            } else {
                payload(SHORT, at, 28.0, reset)
            })
        }).await.unwrap();
        seen.push((calls.get(), used(store.read(ACCOUNT, &SHORT, at))));
    }
    assert_eq!(seen, [(1, Err("HTTP 401".into())), (1, Err("HTTP 401".into())), (2, Ok(28.0))]);
}

#[tokio::test]
async fn recovery_rearms_the_outage_announcement() {
    // why: R1 applies the one-time announcement to each consecutive outage.
    // proves: CLAIM(probe-outage-announcement)
    // catches: M-124 leave the outage latch set after a successful probe.
    // reaches: when a healthy probe splits two outages, then each outage can announce once.
    let env = environment();
    active(&env).await;
    let first = spec_instant();
    let reset = first.plus_secs(18_000);
    let mut notices = Vec::new();
    for index in 0..=BROKEN_AFTER * 2 {
        let store = UsageStore::new(Store::new(env.root()));
        let at = first.plus_secs(u64::from(index) * AFTER_POLL);
        let notice = store.refresh(ACCOUNT, at, || ready(if index == BROKEN_AFTER {
            payload(SHORT, at, 17.0, reset)
        } else {
            Err("HTTP 401".into())
        })).await.unwrap();
        notices.extend(notice.map(|line| (index, line)));
    }
    let second_onset = first.plus_secs(u64::from(BROKEN_AFTER + 1) * AFTER_POLL);
    let second_timestamp = second_onset.0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    assert_eq!(notices, [
        (BROKEN_AFTER - 1, "probe broken since 2026-10-29T14:03:11Z".into()),
        (BROKEN_AFTER * 2, format!("probe broken since {second_timestamp}")),
    ]);
}
