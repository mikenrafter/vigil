//! Real CLI processes with an isolated HOME and PATH. Only fake probes are installed.
mod common;

use common::*;
use serde_json::{Value, json};
use std::fs;
use std::path::PathBuf;
use std::process::Output;
use std::time::Duration;
use vigil::testing::{assistant_line, write_script, write_transcript};

const RESET: &str = "2037-02-03T01:02:03Z";

struct Rig {
    sandbox: Sandbox,
    bin: PathBuf,
    calls: PathBuf,
}

impl Rig {
    fn new() -> Self {
        let sandbox = Sandbox::new();
        let bin = sandbox.dir.path().join("bin");
        let calls = sandbox.dir.path().join("calls");
        fs::create_dir(&bin).unwrap();
        fs::write(sandbox.dir.path().join("empty-advisories.toml"), "").unwrap();
        // Conflicting old reader: always claims credit exhaustion.
        write_script(&bin.join("uw"), r#"
printf 'uw\n' >> "${0%/*}/../calls"
printf '%s\n' '{"usage":[{"provider":"ClaudeCode","windows":[{"exceeded":true}]}]}'
"#);
        Self { sandbox, bin, calls }
    }

    fn run(&self, args: &[&str]) -> Output {
        let mut command = self.sandbox.command();
        command
            .args(args)
            .env("PATH", &self.bin)
            .env("VIGIL_UW_COMMAND", self.bin.join("uw"))
            .env("VIGIL_ADVISORIES_FILE", self.sandbox.dir.path().join("empty-advisories.toml"))
            .env("CLAUDE_CODE_SESSION_ID", "usage-e2e");
        output_within(command, Duration::from_secs(25))
    }

    fn hold(&self) {
        let made = self.run(&["hold", "--id", "active", "--orchestrator", "false"]);
        assert!(made.status.success(), "{}", String::from_utf8_lossy(&made.stderr));
    }

    fn tick(&self, id: &str, flags: &[&str]) -> Value {
        let input = self.sandbox.input(id);
        fs::write(&input, "before\n").unwrap();
        let made = self.run(&["create", &change_watch_json(id, &input, 1)]);
        assert!(made.status.success(), "{}", String::from_utf8_lossy(&made.stderr));
        fs::write(&input, "after\n").unwrap();
        let mut args = vec!["keepalive", id];
        args.extend_from_slice(flags);
        let out = self.run(&args);
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let envelope = stdout_json(&out);
        assert_eq!(envelope["status"], "fired");
        envelope
    }

    fn calls(&self) -> Vec<String> {
        fs::read_to_string(&self.calls)
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn seed(&self, state: Value) {
        let root = self.sandbox.state_root();
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("usage-state.json"), serde_json::to_vec(&state).unwrap()).unwrap();
    }
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn row(report: &Value, provider: &str, minutes: u32) -> Value {
    report["windows"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|row| row["provider"] == provider && row["window"] == json!({"rolling": minutes}))
        .cloned()
        .unwrap_or(Value::Null)
}

#[test]
fn keepalive_polls_gemini_only_while_a_hold_is_live_and_reuses_the_poll() {
    // why: an unused UsageStore helper cannot reach the provider on a real wait.
    // proves: CLAIM(usage-keepalive-entry), CLAIM(account-poll-cadence)
    // catches: M-170 omit the refresh from keepalive; M-171 refresh without the idle or cadence gate.
    // reaches: when the same binary waits before and during a live hold, then only its first active wait polls.
    let rig = Rig::new();
    write_script(&rig.bin.join("agy"), include_str!("fixtures/usage_wiring/agy.sh"));

    rig.tick("idle", &[]);
    let idle_calls = rig.calls();
    rig.hold();
    let after_create_calls = rig.calls();
    rig.tick("first", &[]);
    let first_calls = rig.calls();
    rig.tick("second", &[]);

    assert_eq!(
        (idle_calls, after_create_calls, first_calls, rig.calls()),
        (Vec::<String>::new(), Vec::<String>::new(), vec![String::from("agy")], vec![String::from("agy")]),
    );
    let out = rig.run(&["usage", "--json"]);
    assert!(out.status.success());
    assert_eq!(row(&stdout_json(&out), "gemini", 300)["remaining_pct"].as_f64(), Some(27.0));
}

#[test]
fn keepalive_reads_the_codex_rate_limit_reply_after_initializing() {
    // why: a one-shot command can consume the initialize response as usage or time out waiting for EOF.
    // proves: CLAIM(codex-live-rpc)
    // catches: M-172 omit the Codex app-server dialogue or decode a notification as the reply.
    // reaches: when the fake app-server completes the three RPCs and interleaves notifications, then usage shows its weekly reading.
    let rig = Rig::new();
    let python = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join("python3"))
        .find(|path| path.is_file())
        .unwrap();
    let server = rig.sandbox.dir.path().join("codex.py");
    fs::write(&server, include_str!("fixtures/usage_wiring/codex.py")).unwrap();
    write_script(&rig.bin.join("codex"), &format!("exec '{}' '{}' \"$@\"", python.display(), server.display()));
    rig.hold();
    rig.tick("rpc", &[]);

    assert_eq!(rig.calls(), ["codex"]);
    let out = rig.run(&["usage", "--json"]);
    assert!(out.status.success());
    let weekly = row(&stdout_json(&out), "codex", 10_080);
    assert_eq!((weekly["remaining_pct"].as_f64(), weekly["resets_at"].as_str()), (Some(39.0), Some("2037-02-03T04:00:00Z")));
}

#[test]
fn usage_reports_percent_left_and_reset_from_fresh_store_in_both_modes() {
    // why: users and machine readers need the same window even with no estimator span.
    // proves: CLAIM(usage-cli-store)
    // catches: M-173 omit usage from the CLI or report the used percentage as remaining.
    // reaches: when a persisted window has one fresh sample, then idle readers show its exact remaining quota and reset.
    let rig = Rig::new();
    let at = now();
    rig.seed(json!({"accounts": [{
        "provider": "gemini", "id": "default", "polled_at": at,
        "windows": [{"window": {"rolling": 300}, "samples": [{"at": at, "used_pct": 83, "resets_at": RESET}]}]
    }]}));

    let out = rig.run(&["usage", "--json"]);
    assert!(out.status.success());
    let window = row(&stdout_json(&out), "gemini", 300);
    assert_eq!((window["account"].as_str(), window["remaining_pct"].as_f64(), window["resets_at"].as_str()), (Some("default"), Some(17.0), Some(RESET)));
    let plain = rig.run(&["usage"]);
    assert!(plain.status.success());
    let text = String::from_utf8(plain.stdout).unwrap();
    assert!(text.lines().any(|line| line.contains("17%") && line.contains(RESET)));
    assert_eq!(rig.calls(), Vec::<String>::new());
}

#[test]
fn advice_replaces_the_reading_with_the_probe_error() {
    // why: a cached percentage can look current after an auth failure.
    // proves: CLAIM(usage-advice-store), CLAIM(failure-is-unknown)
    // catches: M-174 omit store-backed advice or retain a number after failure.
    // reaches: when an otherwise fresh reading gains an outage, then the next advice read gives its error in place of the old number.
    let rig = Rig::new();
    let at = now();
    let mut state = json!({"accounts": [{
        "provider": "gemini", "id": "default", "polled_at": at,
        "windows": [{"window": {"rolling": 300}, "samples": [{"at": at, "used_pct": 89, "resets_at": RESET}]}]
    }]});
    rig.seed(state.clone());
    let good = rig.run(&["advice"]);
    state["accounts"][0]["outage"] = json!({"since": at, "failures": 1, "error": "fixture auth rejected"});
    rig.seed(state);
    let failed = rig.run(&["advice"]);

    assert_eq!((good.status.success(), failed.status.success()), (true, true));
    let good = String::from_utf8(good.stdout).unwrap();
    let failed = String::from_utf8(failed.stdout).unwrap();
    assert!(good.lines().any(|line| line.contains("11%") && line.contains(RESET)));
    assert!(failed.lines().any(|line| line.contains("unknown") && line.contains("fixture auth rejected")));
    assert!(!failed.contains("11%"));
    assert_eq!(rig.calls(), Vec::<String>::new());
}

#[test]
fn credit_prefers_the_module_then_falls_back_to_transcripts_on_probe_failure() {
    // why: fresh provider quota must win over a transcript shift; after an outage the same transcript decides.
    // proves: CLAIM(usage-credit-reader)
    // catches: M-175 retain the old uw source; M-176 treat an outage as a known reading.
    // reaches: when a fresh Claude reading and shifted transcript disagree, then quota wins only while the probe is healthy.
    fn check(outage: bool) -> (Value, Vec<String>) {
        let rig = Rig::new();
        let at = now();
        let mut state = json!({"accounts": [{
            "provider": "claude", "id": "default", "polled_at": at,
            "windows": [{"window": {"rolling": 300}, "samples": [{"at": at, "used_pct": 75, "resets_at": RESET}]}]
        }]});
        if outage {
            state["accounts"][0]["outage"] = json!({"since": at, "failures": 1, "error": "fixture auth rejected"});
        }
        rig.seed(state);
        write_transcript(
            &rig.sandbox.home().join(".claude/projects"), "test", "usage-e2e",
            &[assistant_line(900, 0), assistant_line(0, 500)],
        );
        let envelope = rig.tick("credits", &["--orchestrator"]);
        (envelope["cache"]["credit_check"].clone(), rig.calls())
    }

    let (healthy, healthy_calls) = check(false);
    let (failed, failed_calls) = check(true);
    assert_eq!((&healthy["on_credits"], &failed["on_credits"]), (&json!(false), &json!(true)));
    assert_eq!(failed["source"], "transcripts");
    assert_eq!(healthy["source"], "usage");
    assert_eq!((healthy_calls, failed_calls), (Vec::<String>::new(), Vec::<String>::new()));
}

#[path = "usage_wiring/usage_wiring_holdouts.rs"]
mod holdouts;

fn ago(secs: i64) -> String {
    (chrono::Utc::now() - chrono::TimeDelta::seconds(secs)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

#[test]
fn keepalive_probes_gemini_with_the_donor_profile_and_without_acp_variables() {
    // why: agy run inside an authenticated ACP session ignores its stored token and waits for OAuth
    //      unless ANTIGRAVITY_* is stripped and the profile and file-storage flags are set (donor 4d46bb27).
    // proves: CLAIM(agy-invocation)
    // catches: M-243 inherit the ANTIGRAVITY_* session variables; M-244 omit GEMINI_HOME and the AGY flags.
    // reaches: when keepalive runs inside an Antigravity session, then the donor's environment-sensitive agy reports usage.
    let rig = Rig::new();
    let profile = rig.sandbox.home().join(".t3/userdata/providers/antigravity/profile-1");
    fs::create_dir_all(profile.join("antigravity-acp")).unwrap();
    fs::write(profile.join("antigravity-acp/antigravity-oauth-token"), "synthetic").unwrap();
    write_script(&rig.bin.join("agy"), &format!(r#"
printf 'agy\n' >> "${{0%/*}}/../calls"
if [ -n "$ANTIGRAVITY_LS_ADDRESS" ]; then echo 'leaked ANTIGRAVITY_LS_ADDRESS' >&2; exit 2; fi
if [ "$AGY_ACP_FORCE_FILE_STORAGE" != 1 ]; then exit 3; fi
if [ "$AGY_CLI_DISABLE_AUTO_UPDATE" != 1 ]; then exit 4; fi
if [ "$GEMINI_HOME" != '{}' ]; then exit 5; fi
printf 'Gemini Models\tFive Hour Limit Remaining\t60%%\t{RESET}\n'
"#, profile.display()));
    rig.hold();
    let input = rig.sandbox.input("acp");
    fs::write(&input, "before\n").unwrap();
    assert!(rig.run(&["create", &change_watch_json("acp", &input, 1)]).status.success());
    fs::write(&input, "after\n").unwrap();
    let mut command = rig.sandbox.command();
    command
        .args(["keepalive", "acp"])
        .env("PATH", &rig.bin)
        .env("VIGIL_UW_COMMAND", rig.bin.join("uw"))
        .env("VIGIL_ADVISORIES_FILE", rig.sandbox.dir.path().join("empty-advisories.toml"))
        .env("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:9")
        .env("ANTIGRAVITY_CSRF_TOKEN", "session-token");
    let waited = output_within(command, Duration::from_secs(25));
    assert!(waited.status.success(), "{}", String::from_utf8_lossy(&waited.stderr));
    let usage = stdout_json(&rig.run(&["usage", "--json"]));
    assert_eq!((rig.calls(), row(&usage, "gemini", 300)["remaining_pct"].as_f64()), (vec![String::from("agy")], Some(60.0)), "{usage}");
}

#[test]
fn a_refresh_that_cannot_publish_masks_the_provider() {
    // why: a failed probe whose outcome cannot be saved left the older success readable as current.
    // proves: CLAIM(unpublished-refresh-unknown)
    // catches: M-246 drop a refresh's publication failure.
    // reaches: when the due Gemini probe fails and the state cannot be written, then that call and the next reader show Gemini unknown.
    let rig = Rig::new();
    write_script(&rig.bin.join("agy"), r#"printf 'agy\n' >> "${0%/*}/../calls"; exit 7"#);
    rig.hold();
    rig.seed(json!({"accounts": [{
        "provider": "gemini", "id": "default", "polled_at": ago(245),
        "windows": [{"window": {"rolling": 300}, "samples": [{"at": ago(10), "used_pct": 40.0, "resets_at": RESET}]}],
    }]}));
    fs::create_dir(rig.sandbox.state_root().join("usage-state.json.tmp")).unwrap();
    let envelope = rig.tick("blocked", &[]);
    let out = rig.run(&["usage", "--json"]);
    let usage = stdout_json(&out);
    let advised = envelope["advice"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["id"] == "usage-gemini-default-5h")
        .cloned()
        .unwrap_or(Value::Null);
    assert_eq!(
        (rig.calls(), &advised["value"], advised.is_object(), &row(&usage, "gemini", 300)["remaining_pct"]),
        (vec![String::from("agy")], &Value::Null, true, &Value::Null),
        "envelope {envelope}; usage {usage}",
    );
}

#[test]
// why: one failed state publication can cause consecutive processes to retry a due provider.
// catches: M-255 schedule from the last published sample and ignore a failed publication.
// reaches: when the primary state write fails, then the next call stays inside the poll interval.
fn r2_failed_publication_still_counts_as_an_attempt() {
    let rig = Rig::new();
    write_script(&rig.bin.join("agy"), r#"printf 'agy\n' >> "${0%/*}/../calls"; exit 7"#);
    rig.hold();
    let previous_poll = ago(245);
    rig.seed(json!({"accounts": [{"provider": "gemini", "id": "default",
        "polled_at": previous_poll,
        "windows": [{"window": {"rolling": 300}, "samples": [
            {"at": previous_poll, "used_pct": 40, "resets_at": RESET}
        ]}]
    }]}));
    fs::create_dir(rig.sandbox.state_root().join("usage-state.json.tmp")).unwrap();

    rig.tick("first", &[]);
    assert_eq!(rig.calls(), ["agy"]);
    let report = stdout_json(&rig.run(&["usage", "--json"]));
    assert_eq!(row(&report, "gemini", 300)["remaining_pct"], Value::Null);

    rig.tick("second", &[]);
    assert_eq!(rig.calls(), ["agy"], "the failed save must not reopen the provider's 240 s gate");
}

#[test]
// why: if both writes fail, the same call's credit check must fall back to transcripts.
// catches: M-256 read stored credit rows without masking the in-process publication failure.
// reaches: when neither write can record the failed Claude poll, then both advice and credit treat the quota as unknown.
fn r2_credit_checks_the_failed_refresh_when_both_writes_fail() {
    let rig = Rig::new();
    fs::create_dir_all(rig.sandbox.home().join(".claude")).unwrap();
    fs::write(
        rig.sandbox.home().join(".claude/.credentials.json"),
        r#"{"claudeAiOauth":{"accessToken":"fixture-token"}}"#,
    ).unwrap();
    write_script(&rig.bin.join("curl"), r#"printf 'curl\n' >> "${0%/*}/../calls"; printf '{}\n401'"#);
    write_transcript(
        &rig.sandbox.home().join(".claude/projects"), "test", "usage-e2e",
        &[assistant_line(900, 0), assistant_line(0, 500)],
    );
    rig.hold();
    let previous_poll = ago(245);
    rig.seed(json!({"accounts": [{"provider": "claude", "id": "default",
        "polled_at": previous_poll,
        "windows": [{"window": {"rolling": 300}, "samples": [
            {"at": previous_poll, "used_pct": 75, "resets_at": RESET}
        ]}]
    }]}));
    let root = rig.sandbox.state_root();
    for name in ["usage-state.json.tmp", "usage-unpublished.json.tmp"] {
        fs::create_dir(root.join(name)).unwrap();
    }
    let envelope = rig.tick("credit-check", &["--orchestrator"]);
    assert_eq!(rig.calls(), ["curl"]);
    let row = envelope["advice"].as_array().unwrap().iter()
        .find(|entry| entry["id"] == "usage-claude-default-5h").unwrap();
    assert_eq!(row["kind"], "unavailable", "{envelope}");
    let credit = &envelope["cache"]["credit_check"];
    assert_eq!((credit["source"].as_str(), credit["on_credits"].as_bool()),
        (Some("transcripts"), Some(true)), "{envelope}");
}
