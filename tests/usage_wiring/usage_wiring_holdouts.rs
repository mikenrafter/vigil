use super::*;

#[test]
fn missing_claude_credentials_are_unknown_without_an_http_probe() {
    // why: a missing credential must be visible per provider without attempting HTTP.
    // proves: CLAIM(claude-usage-auth)
    // catches: M-177 omit the Claude window when credentials are missing and no sample is stored.
    // reaches: when a live wait can reach Gemini but has no Claude credentials, then Gemini polls and Claude stays unknown.
    let rig = Rig::new();
    write_script(&rig.bin.join("agy"), include_str!("../fixtures/usage_wiring/agy.sh"));
    write_script(&rig.bin.join("curl"), "printf 'curl\\n' >> \"${0%/*}/../calls\"\nexit 42");
    rig.hold();
    rig.tick("missing-claude-auth", &[]);

    assert_eq!(rig.calls(), ["agy"]);
    let output = rig.run(&["usage", "--json"]);
    assert!(output.status.success());
    let report = stdout_json(&output);
    let claude = row(&report, "claude", 300);
    assert_eq!(row(&report, "gemini", 300)["remaining_pct"].as_f64(), Some(27.0));
    assert!(claude["error"].as_str().is_some_and(|error| !error.is_empty()));
    assert!(claude["remaining_pct"].is_null());
}

#[test]
fn a_successful_refresh_marks_a_dropped_window_unknown_before_cache_expiry() {
    // why: a weekly window removed by the provider remains young enough to look current.
    // proves: CLAIM(omitted-window-is-unknown)
    // catches: M-184 serve a retained window after a successful response omitted it.
    // reaches: when a poll observes only the five-hour window, then its weekly sibling stops reporting the old reading.
    let rig = Rig::new();
    let at = (chrono::Utc::now() - chrono::Duration::seconds(250))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    rig.seed(json!({"accounts": [{
        "provider": "gemini", "id": "default", "polled_at": at,
        "windows": [
            {"window": {"rolling": 300}, "samples": [{"at": at, "used_pct": 81, "resets_at": RESET}]},
            {"window": {"rolling": 10080}, "samples": [{"at": at, "used_pct": 92, "resets_at": RESET}]}
        ]
    }]}));
    write_script(&rig.bin.join("agy"), include_str!("../fixtures/usage_wiring/agy.sh"));
    let before = rig.run(&["usage", "--json"]);
    assert!(before.status.success());
    assert_eq!(row(&stdout_json(&before), "gemini", 10_080)["remaining_pct"].as_f64(), Some(8.0));
    rig.hold();
    rig.tick("dropped-window", &[]);
    let after = rig.run(&["usage", "--json"]);
    assert!(after.status.success());
    let report = stdout_json(&after);
    assert_eq!(rig.calls(), ["agy"]);
    assert_eq!(row(&report, "gemini", 300)["remaining_pct"].as_f64(), Some(27.0));
    let weekly = row(&report, "gemini", 10_080);
    assert!(weekly["error"].as_str().is_some_and(|error| !error.is_empty()));
    assert!(weekly["remaining_pct"].is_null());
}
