use super::*;
use crate::testing::{Behavior, FakeHttpServer, spec_instant, write_file, write_script};
use crate::usage::polling::Window;

const TOKEN: &str = "fixture-bearer-token";

/// A home with Claude credentials holding [`TOKEN`].
fn home_with_credentials() -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    write_file(
        &home.path().join(".claude/.credentials.json"),
        &json!({"claudeAiOauth": {"accessToken": TOKEN, "subscriptionType": "max"}}).to_string(),
    );
    home
}

fn probes(home: Option<&std::path::Path>, path: Option<&std::path::Path>, url: &str) -> LiveProbes {
    LiveProbes {
        home: home.map(std::path::Path::to_path_buf),
        path: path.map(|dir| dir.display().to_string()),
        claude_session: false,
        claude_url: url.to_owned(),
    }
}

/// The directory holding the real `curl`.
fn real_curl_dir() -> Option<PathBuf> {
    find_on_path("curl", std::env::var("PATH").ok().as_deref()).and_then(|curl| curl.parent().map(std::path::Path::to_path_buf))
}

#[test]
fn only_providers_set_up_on_this_host_are_polled() {
    // why: a host or test without credentials or tools must start nothing;
    //      the unit-test engine relies on it (no HOME, no PATH: no probe).
    //      Claude set up without a token is listed with its reason but never
    //      polled (holdout guidance G1). Running inside a Claude Code session
    //      (`CLAUDE_CODE_SESSION_ID`, read through the real config) sets
    //      Claude up even with no `~/.claude` and even with no HOME
    //      (orchestrator ruling G1a).
    // proves: CLAIM(usage-keepalive-entry), CLAIM(usable-setup-only)
    // catches: M-179 poll Claude without usable credentials; M-186 ignore the Claude Code session when deciding set-up; M-188 never read CLAUDE_CODE_SESSION_ID.
    let empty = tempfile::tempdir().unwrap();
    assert_eq!(probes(None, None, "http://127.0.0.1:9").providers(), Vec::<Provider>::new());
    assert_eq!(probes(Some(empty.path()), Some(empty.path()), "http://127.0.0.1:9").providers(), Vec::<Provider>::new());
    let tokenless = tempfile::tempdir().unwrap();
    write_file(&tokenless.path().join(".claude/.credentials.json"), r#"{"claudeAiOauth": {}}"#);
    let unusable = probes(Some(tokenless.path()), Some(empty.path()), "http://127.0.0.1:9");
    assert_eq!(
        (unusable.providers(), unusable.setup()),
        (Vec::<Provider>::new(), vec![(Provider::Claude, Err("Claude credentials have no OAuth access token".into()))])
    );
    let in_session = |home: Option<&std::path::Path>| {
        let home = home.map(|dir| dir.display().to_string());
        let config = crate::config::Config::from_lookup(|name| match name {
            "CLAUDE_CODE_SESSION_ID" => Some("session-fixture".to_owned()),
            "HOME" => home.clone(),
            _ => None,
        });
        let probes = LiveProbes::from_config(&config);
        (probes.providers(), probes.setup())
    };
    let no_credentials = (Vec::<Provider>::new(), vec![(Provider::Claude, Err("no Claude credentials".into()))]);
    assert_eq!((in_session(Some(empty.path())), in_session(None)), (no_credentials.clone(), no_credentials));
    let home = home_with_credentials();
    let tools = tempfile::tempdir().unwrap();
    write_script(&tools.path().join("codex"), "exit 0");
    write_script(&tools.path().join("agy"), "exit 0");
    assert_eq!(
        probes(Some(home.path()), Some(tools.path()), "http://127.0.0.1:9").providers(),
        vec![Provider::Claude, Provider::Codex, Provider::Gemini]
    );
}

#[tokio::test]
async fn the_claude_token_reaches_curl_on_stdin_and_nowhere_else() {
    // why: the OAuth token must never be on a command line (visible in ps)
    //      or in a stored error. A fake curl records its arguments and its
    //      stdin and answers like the real one (body, newline, status).
    //      Success: the token is in the stdin config as a bearer header and
    //      absent from the arguments, and the body decodes. Failure (HTTP
    //      401): the error is exactly the status line, with no body.
    // proves: CLAIM(claude-token-on-stdin)
    // catches: M-180 pass the token as a curl argument; M-181 keep the response body in a rejected-auth error.
    let home = home_with_credentials();
    let tools = tempfile::tempdir().unwrap();
    let (args, stdin) = (tools.path().join("args"), tools.path().join("stdin"));
    let curl = tools.path().join("curl");
    let answer = |status: u16| {
        format!(
            "printf '%s\\n' \"$@\" > '{}'\ncat > '{}'\nprintf '%s\\n%s' '{{\"five_hour\":{{\"utilization\":20,\"resets_at\":null}}}}' {status}",
            args.display(),
            stdin.display()
        )
    };
    write_script(&curl, &answer(200));
    let live = probes(Some(home.path()), Some(tools.path()), "https://usage.invalid/api/oauth/usage");
    let rows = live.probe(Provider::Claude, spec_instant(), Duration::from_secs(5)).await.unwrap();
    let (args_text, stdin_text) = (std::fs::read_to_string(&args).unwrap(), std::fs::read_to_string(&stdin).unwrap());
    assert_eq!(args_text.lines().collect::<Vec<_>>(), ["--silent", "--show-error", "--config", "-"], "only these arguments; the token stays off the command line");
    assert!(stdin_text.contains(&format!("header = \"Authorization: Bearer {TOKEN}\"")), "{stdin_text}");
    assert!(stdin_text.contains("url = \"https://usage.invalid/api/oauth/usage\""), "{stdin_text}");
    assert_eq!(rows.iter().map(|(window, sample)| (window.clone(), sample.used_pct)).collect::<Vec<_>>(), vec![(Window::Rolling(300), 20.0)]);

    write_script(&curl, &answer(401));
    let rejected = live.probe(Provider::Claude, spec_instant(), Duration::from_secs(5)).await.unwrap_err();
    assert_eq!(rejected, "Claude usage request rejected: HTTP 401 (sign in again)");
    assert!(!rejected.contains(TOKEN));
}

#[tokio::test]
async fn claude_usage_is_read_over_http_through_the_endpoint_override() {
    // why: the authenticated success path, end to end through the real
    //      curl: the override points the probe at a local server that
    //      answers like the usage endpoint, and both windows come back as
    //      samples. A 500 from the same server is a failed probe naming
    //      the status. Needs curl on the test PATH.
    // proves: CLAIM(claude-token-on-stdin), CLAIM(claude-window-mapping)
    // catches: M-182 accept an HTTP error status as a usage body.
    let curl_dir = real_curl_dir().expect("this test needs curl on PATH");
    let home = home_with_credentials();
    let body = json!({
        "five_hour": {"utilization": 31.0, "resets_at": "2037-02-03T01:02:03Z"},
        "seven_day": {"utilization": 62.5, "resets_at": "2037-02-07T00:00:00Z"},
    })
    .to_string();
    let server = FakeHttpServer::start(Behavior::Respond { status: 200, body });
    let live = probes(Some(home.path()), Some(&curl_dir), &format!("{}/api/oauth/usage", server.url()));
    let rows = live.probe(Provider::Claude, spec_instant(), Duration::from_secs(5)).await.unwrap();
    let used: Vec<(Window, f32)> = rows.into_iter().map(|(window, sample)| (window, sample.used_pct)).collect();
    assert_eq!(used, vec![(Window::Rolling(300), 31.0), (Window::Rolling(10_080), 62.5)]);
    assert_eq!(server.requests().iter().map(|request| (request.method.as_str(), request.path.as_str())).collect::<Vec<_>>(), [("GET", "/api/oauth/usage")]);

    let failing = FakeHttpServer::start(Behavior::Respond { status: 500, body: "{}".into() });
    let live = probes(Some(home.path()), Some(&curl_dir), &format!("{}/api/oauth/usage", failing.url()));
    let error = live.probe(Provider::Claude, spec_instant(), Duration::from_secs(5)).await.unwrap_err();
    assert_eq!(error, "Claude usage request failed: HTTP 500");
}

#[test]
fn a_url_or_token_that_would_need_quoting_is_refused() {
    // why: the curl config is built by formatting; a quote or newline in the
    //      override or the token could add curl options (a second URL, an
    //      output file). Both are refused and the error never echoes them.
    // proves: CLAIM(claude-token-on-stdin)
    // catches: M-183 accept a URL or token with quotes or newlines.
    let cases = [("https://usage.invalid/u", TOKEN), ("https://x\"\noutput = \"/tmp/x", TOKEN), ("https://usage.invalid/u", "abc\"\nurl = \"http://evil"), ("", TOKEN)];
    // Per case: refused, and whether the error echoes the injected text.
    let outcomes: Vec<Option<bool>> = cases
        .iter()
        .map(|(url, token)| curl_config(url, token).err().map(|error| error.contains("evil") || error.contains("/tmp/x")))
        .collect();
    assert_eq!(outcomes, [None, Some(false), Some(false), Some(false)]);
}

async fn await_lines(path: &std::path::Path, lines: usize) -> bool {
    let count = || std::fs::read_to_string(path).map_or(0, |text| text.lines().count());
    tokio::time::timeout(Duration::from_secs(20), async {
        while count() < lines {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .is_ok()
}

#[tokio::test]
async fn a_long_keepalive_refreshes_usage_on_schedule_while_its_hold_is_live() {
    // why: a 3000 s call that polls only on entry lets its sample go unknown after 480 s while its hold is live.
    // proves: CLAIM(usage-keepalive-cadence)
    // catches: M-245 refresh usage only on entry to a long call.
    // reaches: when the shared poll interval passes during one call, then that call polls again, and a cancel still ends it.
    use crate::hold::{HoldItemRequest, HoldRequest};
    use crate::keepalive::{KeepaliveRequest, NoProgress};
    let tools = tempfile::tempdir().unwrap();
    let calls = tools.path().join("calls");
    let release = tools.path().join("release");
    write_script(
        &tools.path().join("agy"),
        &format!(
            "printf 'agy\\n' >> '{}'\nwhile [ ! -f '{}' ]; do sleep 0.01; done\nprintf 'Gemini Models\\tFive Hour Limit Remaining\\t60%%\\t2037-02-03T01:02:03Z\\n'",
            calls.display(), release.display()
        ),
    );
    let clock = std::sync::Arc::new(crate::testing::ManualClock::new(spec_instant()));
    let mut config = crate::testing::default_config();
    config.path = Some(tools.path().display().to_string());
    let env = crate::testing::Env::with_clock_and_config(clock.clone(), config);
    let hold = env
        .vigil
        .hold(HoldRequest { id: Some("long".into()), orchestrator: Some(false), ..HoldRequest::default() })
        .await
        .unwrap()
        .watch_id;
    let item = HoldItemRequest { meta: Default::default(), work: "none".into(), expect_s: None, label: Some("run".into()), cap: None };
    env.vigil.hold_add(&hold, item).await.unwrap();
    let request = KeepaliveRequest { watch_id: Some(hold), max_s: Some(3000), orchestrator: Some(false), ..KeepaliveRequest::default() };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let call = env.vigil.keepalive_cancellable(request, &NoProgress, async {
        let _ = stopped.await;
    });
    let driver = async {
        let entry = await_lines(&calls, 1).await;
        // The entry probe is still in flight when the account becomes due.
        clock.advance_secs(250);
        std::fs::write(&release, "").unwrap();
        let scheduled = await_lines(&calls, 2).await;
        let _ = stop.send(());
        (entry, scheduled)
    };
    let (outcome, (entry, scheduled)) = tokio::join!(call, driver);
    let lines = std::fs::read_to_string(&calls).unwrap_or_default().lines().count();
    assert_eq!((entry, scheduled, outcome.ok().map(|envelope| envelope.is_none()), lines), (true, true, Some(true), 2));
}

#[tokio::test]
// why: a credit check briefly holds the lock at the account's first due wake.
// catches: M-253 defer a contested refresh by a full provider interval.
// reaches: when the shared credit lock briefly blocks the due poll, then the next wake refreshes the sample.
async fn r2_contention_at_the_usage_wake_lets_a_live_sample_expire() {
    let tools = tempfile::tempdir().unwrap();
    let calls = tools.path().join("calls");
    write_script(
        &tools.path().join("agy"),
        &format!("printf 'agy\\n' >> '{}'\nprintf 'Gemini Models\\tFive Hour Limit Remaining\\t60%%\\t2037-02-03T01:02:03Z\\n'",
            calls.display()),
    );
    let at = spec_instant();
    let clock = std::sync::Arc::new(crate::testing::ManualClock::new(at));
    let mut config = crate::testing::default_config();
    config.path = Some(tools.path().display().to_string());
    let env = crate::testing::Env::with_clock_and_config(clock.clone(), config);
    env.vigil.hold(crate::hold::HoldRequest {
        id: Some("long".into()),
        orchestrator: Some(false),
        ..crate::hold::HoldRequest::default()
    }).await.unwrap();
    let previous_poll = at.minus_secs(239);
    let root = env.root();
    std::fs::write(root.join("usage-state.json"), serde_json::json!({"accounts": [{
        "provider": "gemini", "id": "default", "polled_at": previous_poll,
        "windows": [{"window": {"rolling": 300}, "samples": [
            {"at": previous_poll, "used_pct": 40, "resets_at": "2037-02-03T01:02:03Z"}
        ]}]
    }]}).to_string()).unwrap();
    let current = || env.vigil.usage_report()["windows"][0]["remaining_pct"].as_f64();
    let budget = Instant::now() + Duration::from_secs(30);
    env.vigil.refresh_usage(budget).await;
    assert_eq!(current(), Some(60.0));
    assert!(!calls.exists());

    let mut due = env.vigil.next_usage_due();
    assert_eq!(due, at.plus_secs(1), "wake when the existing sample's account is due");
    let credit_lock = crate::store::Store::new(&root).try_lock_credit().unwrap().unwrap();
    clock.set(at.plus_secs(1));
    env.vigil.refresh_usage_when_due(&mut due, budget).await;
    assert!(!calls.exists(), "the competing credit check owns the lock");
    drop(credit_lock);
    clock.set(at.plus_secs(2));
    env.vigil.refresh_usage_when_due(&mut due, budget).await;
    assert_eq!(
        (current(), std::fs::read_to_string(&calls).ok().map(|s| s.lines().count())),
        (Some(60.0), Some(1)), "retry the contested wake while the hold is live",
    );
}

#[test]
fn antigravity_probes_withhold_refresh_credentials_from_both_cli_entry_paths() {
    // why: read-only file permissions do not prevent a competing refresh HTTP request.
    let home = tempfile::tempdir().unwrap();
    let source = home.path().join(".t3/userdata/providers/antigravity/account/antigravity-acp/antigravity-oauth-token");
    let original = r#"{"token":{"access_token":"access-fixture","refresh_token":"refresh-fixture","expiry":"2037-02-03T01:02:03Z"}}"#;
    write_file(&source, original);
    let snapshot = AntigravityHome::from_t3(Some(home.path()), spec_instant()).unwrap().unwrap();
    for relative in [
        ".gemini/antigravity-cli/antigravity-oauth-token",
        ".t3/userdata/providers/antigravity/probe/antigravity-acp/antigravity-oauth-token",
    ] {
        let copied: Value = serde_json::from_slice(&std::fs::read(snapshot.dir.path().join(relative)).unwrap()).unwrap();
        assert_eq!(copied, json!({"token":{"access_token":"access-fixture","expiry":"2037-02-03T01:02:03Z"}}));
    }
    assert_eq!(std::fs::read_to_string(source).unwrap(), original);
}
