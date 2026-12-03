use super::*;
use crate::{
    advisory_eval::{Advice, AdviceKind},
    hold::HoldRequest,
    testing::{Env, ManualClock, default_config, spec_instant, write_file, write_script},
};
use std::sync::Arc;

#[tokio::test]
async fn a_set_up_provider_without_credentials_is_a_row_with_its_reason() {
    // why: R1 (holdout guidance G1): Claude is set up on this host
    //      (`~/.claude` exists) but its credentials hold no token. It must not
    //      be polled, so the store never gets a row for it; the readers must
    //      still show it, with the reason, and a number stored while it still
    //      had a token must give way to that reason.
    // proves: CLAIM(unusable-provider-row), CLAIM(usable-setup-only)
    //      With nothing stored, Claude shows one row per window it is known
    //      to have (5-hour and weekly), not one row with no window
    //      (orchestrator ruling G1b).
    // catches: M-177 leave out a set-up provider that has nothing stored; M-178 keep a stored number for a provider that can no longer be polled; M-187 show an unusable provider with known windows as one row with no window.
    // reaches: when nothing is stored, a live call refreshes, and then a fresh Claude reading is stored, then every read shows the token error and curl never runs.
    let home = tempfile::tempdir().unwrap();
    write_file(&home.path().join(".claude/.credentials.json"), r#"{"claudeAiOauth": {"subscriptionType": "max"}}"#);
    let tools = tempfile::tempdir().unwrap();
    let curl_log = tools.path().join("curl.log");
    write_script(&tools.path().join("curl"), &format!("echo called >> '{}'", curl_log.display()));
    let config = crate::config::Config {
        home: Some(home.path().to_path_buf()),
        path: Some(tools.path().display().to_string()),
        ..default_config()
    };
    let env = Env::with_clock_and_config(Arc::new(ManualClock::new(spec_instant())), config);
    let reason = "Claude credentials have no OAuth access token";

    let nothing_stored = (env.vigil.usage_report(), env.vigil.usage_advice());
    env.vigil.hold(HoldRequest::default()).await.unwrap();
    env.vigil.refresh_usage(tokio::time::Instant::now() + std::time::Duration::from_secs(5)).await;
    let at = spec_instant().0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let state = json!({"accounts": [{"provider": "claude", "id": "default", "polled_at": at,
        "windows": [{"window": {"rolling": 300}, "samples": [{"at": at, "used_pct": 10.0, "resets_at": null}]}]}]});
    write_file(&env.root().join("usage-state.json"), &state.to_string());

    assert_eq!(
        (nothing_stored, env.vigil.usage_report(), curl_log.exists()),
        (
            (
                json!({"windows": [
                    {"provider": "claude", "account": "default", "window": {"rolling": 300}, "remaining_pct": null, "resets_at": null, "error": reason},
                    {"provider": "claude", "account": "default", "window": {"rolling": 10080}, "remaining_pct": null, "resets_at": null, "error": reason},
                ]}),
                ["5h", "7d"]
                    .map(|window| Advice {
                        id: format!("usage-claude-default-{window}"),
                        kind: AdviceKind::Unavailable,
                        message: format!("claude default {window}: unknown ({reason})"),
                        checked_at: spec_instant(),
                        value: None,
                        resets_at: None,
                        resets_error: None,
                        window: Some(window.into()),
                        unit: None,
                    })
                    .to_vec(),
            ),
            json!({"windows": [{"provider": "claude", "account": "default", "window": {"rolling": 300}, "remaining_pct": null, "resets_at": null, "error": reason}]}),
            false,
        )
    );
}
