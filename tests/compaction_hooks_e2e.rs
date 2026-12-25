//! Replay redacted client stdin through the shipped hook command.
#![allow(
    clippy::bool_assert_comparison,
    reason = "classify custom assertion diagnostics in Test Quest"
)]
mod common;

use chrono::{SecondsFormat, TimeDelta, Utc};
use common::{Sandbox, output_within, sandbox_path, stdout_json};
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::Barrier,
    time::{Duration, Instant},
};
use vigil::testing::write_script;

const SESSION: &str = "00000000-0000-4000-8000-000000000001";
const FOREIGN: &str = "00000000-0000-4000-8000-000000000099";
const CLAUDE: &str = "claude-code";
const CODEX: &str = "codex";
const MODEL: &str = "claude-haiku-5-5";
const FALLBACK: &str = "Vigil could not reload session state. Run vigil usage, check your live holds, and reread the skills you still need before continuing.";
const LEGACY_WARNING: &str = "Usagewindow near-limit status [queued before upgrade]";
const HOOK_TEST_TIMEOUT: Duration = Duration::from_secs(2);

struct HookRig {
    sandbox: Sandbox,
    binaries: PathBuf,
    transcript: PathBuf,
    probes: PathBuf,
    network: TcpListener,
    legacy: TcpListener,
    provider: &'static str,
    owner: &'static str,
}

impl HookRig {
    fn new(provider: &'static str) -> Self {
        let sandbox = Sandbox::new();
        let binaries = sandbox.dir.path().join("bin");
        let transcript = sandbox
            .home()
            .join(format!(".claude/projects/fixture/{SESSION}.jsonl"));
        let probes = sandbox.input("probe-attempts");
        fs::create_dir_all(&binaries).unwrap();
        let vigil =
            std::env::var_os("VIGIL_TEST_HOOK_BIN").unwrap_or_else(|| common::vigil_bin().into());
        std::os::unix::fs::symlink(vigil, binaries.join("vigil")).unwrap();
        fs::write(&probes, "").unwrap();
        write(
            &sandbox.home().join(".claude/.credentials.json"),
            r#"{"claudeAiOauth":{"accessToken":"fixture-no-network"}}"#,
        );
        for name in [
            "claude",
            "codex",
            "agy",
            "cursor",
            "cursor-agent",
            "gemini",
            "curl",
            "wget",
        ] {
            write_script(
                &binaries.join(name),
                r#"printf '%s\n' "${0##*/}" >> "$PROBE_ATTEMPTS"
exit 97"#,
            );
        }
        if let Some(workq) = std::env::var_os("VIGIL_TEST_WORKQ") {
            std::os::unix::fs::symlink(workq, binaries.join("workq")).unwrap();
        }
        write(&transcript, "");
        let network = TcpListener::bind("127.0.0.1:0").unwrap();
        let legacy = TcpListener::bind("127.0.0.1:0").unwrap();
        network.set_nonblocking(true).unwrap();
        legacy.set_nonblocking(true).unwrap();
        Self {
            sandbox,
            binaries,
            transcript,
            probes,
            network,
            legacy,
            provider,
            owner: SESSION,
        }
    }

    fn configure(&self, command: &mut Command, owner: &str) {
        self.sandbox.configure(command);
        command
            .env(
                "PATH",
                format!("{}:{}", self.binaries.display(), sandbox_path()),
            )
            .env("PROBE_ATTEMPTS", &self.probes)
            .env(
                "VIGIL_CLAUDE_USAGE_URL",
                format!(
                    "http://{}/api/oauth/usage",
                    self.network.local_addr().unwrap()
                ),
            )
            .env(
                "VIGIL_JUDGE_URL",
                format!("http://{}", self.network.local_addr().unwrap()),
            )
            .env(
                "UW_DAEMON_URL",
                format!("http://{}", self.legacy.local_addr().unwrap()),
            )
            .env("UW_HOOK_PROVIDER", self.provider)
            .env(
                if self.provider == CODEX {
                    "CODEX_SESSION_ID"
                } else {
                    "CLAUDE_CODE_SESSION_ID"
                },
                owner,
            );
    }

    fn command(&self, owner: &str) -> Command {
        let mut command = Command::new(self.binaries.join("vigil"));
        self.configure(&mut command, owner);
        command
    }

    fn cli(&self, owner: &str, args: &[&str]) -> Value {
        let mut command = self.command(owner);
        command.args(args);
        let output = output_within(command, Duration::from_secs(10));
        assert_eq!(
            output.status.success(),
            true,
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        self.assert_no_probes();
        stdout_json(&output)
    }

    fn hold(&self, owner: &str, id: &str) {
        self.cli(owner, &["hold", "--id", id, "--orchestrator", "false"]);
    }

    fn event(&self, event: &str, source: Option<&str>) -> Value {
        self.trace()
            .into_iter()
            .find(|payload| {
                payload["hook_event_name"] == event && payload["source"].as_str() == source
            })
            .unwrap_or_else(|| panic!("capture lacks {event} {source:?}"))
    }

    fn trace(&self) -> Vec<Value> {
        let capture = match self.provider {
            CLAUDE => include_str!("fixtures/compaction_hooks/claude.jsonl"),
            CODEX => include_str!("fixtures/compaction_hooks/codex.jsonl"),
            _ => unreachable!(),
        };
        capture
            .lines()
            .map(|line| {
                let mut row: Value = serde_json::from_str(line).unwrap();
                let mut payload = row["payload"].take();
                payload["transcript_path"] = json!(self.transcript);
                payload["cwd"] = json!(self.sandbox.cwd());
                payload
            })
            .collect()
    }

    fn hook(&self, payload: &Value) -> String {
        self.complete_hook(self.spawn_hook(payload), payload)
    }

    fn spawn_hook(&self, payload: &Value) -> Child {
        let mut command = self.command(self.owner);
        command.args(["hook", "--provider", self.provider]);
        start(command, &payload.to_string())
    }

    fn complete_hook(&self, child: Child, payload: &Value) -> String {
        let output = common::finish_within(child, HOOK_TEST_TIMEOUT);
        self.assert_no_probes();
        successful_stdout(output, payload)
    }

    fn assert_no_probes(&self) {
        assert_eq!(
            fs::read_to_string(&self.probes).unwrap(),
            "",
            "hook or setup attempted a live provider call"
        );
        assert_eq!(
            matches!(self.network.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
            true,
            "hook or setup opened a provider transport"
        );
    }

    fn usage(&self, provider: &str, used: u32, age: i64, reset: i64) -> String {
        let now = Utc::now();
        let stamp =
            |offset| (now + TimeDelta::seconds(offset)).to_rfc3339_opts(SecondsFormat::Secs, true);
        let reset = stamp(reset);
        // Two points across 240 s = 30 points per hour. 13 points left lasts 1560 s.
        write(
            &self.sandbox.state_root().join("usage-state.json"),
            &json!({"accounts": [{
                "provider": provider, "id": "default", "polled_at": stamp(-age),
                "windows": [{"window": {"rolling": 300}, "samples": [
                    {"at": stamp(-age - 240), "used_pct": used - 2, "resets_at": reset},
                    {"at": stamp(-age), "used_pct": used, "resets_at": reset}
                ]}]
            }]})
            .to_string(),
        );
        reset
    }

    fn turn(&self, tokens: u64) {
        append(
            &self.transcript,
            json!({
                "type": "assistant", "timestamp": Utc::now().to_rfc3339(),
                "message": {"role": "assistant", "model": MODEL, "usage": {
                    "input_tokens": 3000, "cache_read_input_tokens": tokens - 3000,
                    "cache_creation_input_tokens": 0, "output_tokens": 37
                }}
            }),
        );
    }

    fn skill(&self, name: &str) -> PathBuf {
        let path = self
            .sandbox
            .home()
            .join(".claude/skills")
            .join(name)
            .join("SKILL.md");
        write(&path, "# Loaded fixture skill\n");
        append(
            &self.transcript,
            json!({
                "type": "assistant", "timestamp": Utc::now().to_rfc3339(),
                "message": {"role": "assistant", "model": MODEL, "content": [
                    {"type": "tool_use", "name": "Read", "input": {"file_path": path}}
                ]}
            }),
        );
        path
    }

    fn compact(&self) -> String {
        let pre = self.event("PreCompact", None);
        let post = self.event("PostCompact", None);
        let restart = self.event("SessionStart", Some("compact"));
        self.hook(&pre);
        if self.provider == CODEX {
            self.hook(&post);
        }
        append(
            &self.transcript,
            json!({"type":"user", "isCompactSummary":true}),
        );
        let context = hook_context(&self.hook(&restart), "SessionStart");
        if self.provider == CLAUDE {
            self.hook(&post);
        }
        context
    }

    fn queue(&self) -> PathBuf {
        self.sandbox.state_home().join("workq").join(SESSION)
    }

    fn shell(&self, script: &str) -> Command {
        let mut command = Command::new(Path::new(sandbox_path()).join("sh"));
        self.configure(&mut command, self.owner);
        command.args(["-c", script]);
        command
    }
}

fn start(mut command: Command, input: &str) -> Child {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|error| panic!("could not start {command:?}: {error}"));
    let result = child.stdin.take().unwrap().write_all(input.as_bytes());
    // A missing subcommand can exit before consuming stdin. Its exit status carries the reason.
    if let Err(error) = result {
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    }
    child
}

fn successful_stdout(output: Output, payload: &Value) -> String {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}: {:?}",
        payload["hook_event_name"],
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn json_output(stdout: &str) -> Value {
    let value: Value = serde_json::from_str(stdout)
        .unwrap_or_else(|error| panic!("expected one hook JSON object, got {error}: {stdout:?}"));
    assert_eq!(value.is_object(), true, "{value}");
    value
}

fn hook_context(stdout: &str, event: &str) -> String {
    let response = json_output(stdout);
    if response == json!({}) {
        return String::new();
    }
    assert_eq!(
        response["hookSpecificOutput"]["hookEventName"], event,
        "{response}"
    );
    response["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap_or_else(|| panic!("missing model context in {response}"))
        .to_owned()
}

fn write(path: &Path, contents: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, contents).unwrap();
}

fn append(path: &Path, row: Value) {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(file, "{row}").unwrap();
}

fn ordered(text: &str, parts: &[&str]) {
    let mut rest = text;
    for part in parts {
        let found = rest.split_once(part);
        assert_ne!(found, None, "missing or out of order {part:?} in {text:?}");
        rest = found.unwrap().1;
    }
}

fn delivery() -> Value {
    serde_json::from_str(include_str!("fixtures/compaction_hooks/delivery.json")).unwrap()
}

fn captured_marker(rows: &Value, role: &str, marker: &str) -> bool {
    rows.as_array().unwrap().iter().any(|row| {
        row["phase"] == "after_compact"
            && row["role"] == role
            && row["markers"].as_array().unwrap().contains(&json!(marker))
    })
}

#[test]
fn claude_replays_summary_restart_and_model_visible_postcompact_diagnostic() {
    // why: Claude includes PreCompact stdout in the summary and can expose PostCompact stdout in a diagnostic.
    // proves: CLAIM(claude-compact-delivery)
    // catches: M-1900 move restart delivery to PostCompact or fire it at startup.
    // catches: M-1902 wrap summary instructions in JSON or use the wrong restart envelope.
    // reaches: when the captured Claude sequence reaches compact SessionStart then PostCompact, then restart data appears once on the system carrier.
    let rig = HookRig::new(CLAUDE);
    rig.hold(SESSION, "claude-live");
    let trace = rig.trace();
    assert_eq!(
        trace
            .iter()
            .map(|row| row["hook_event_name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "SessionStart",
            "UserPromptSubmit",
            "PostToolUse",
            "PreCompact",
            "PreCompact",
            "SessionStart",
            "PostCompact",
            "UserPromptSubmit"
        ]
    );
    let evidence = delivery();
    assert!(
        evidence["claude"]["compact_summary_markers"]
            .as_array()
            .unwrap()
            .contains(&json!("S8-SENTINEL-5"))
    );
    let requests = &evidence["claude"]["persisted_request_message_markers"];
    assert!(captured_marker(requests, "system", "S8-SENTINEL-2"));
    assert!(captured_marker(requests, "user", "S8-SENTINEL-6"));

    let outputs: Vec<_> = trace.iter().map(|row| rig.hook(row)).collect();
    let instructions = outputs[3].to_lowercase();
    assert_eq!(
        serde_json::from_str::<Value>(&outputs[3]).is_err(),
        true,
        "{instructions}"
    );
    for word in [
        "goal",
        "next action",
        "decision",
        "blocker",
        "plan",
        "hold",
        "skill",
    ] {
        assert_eq!(
            instructions.contains(word),
            true,
            "missing {word:?} in {instructions:?}"
        );
    }
    let restart = hook_context(&outputs[5], "SessionStart");
    assert_eq!(restart.contains("claude-live"), true, "{restart}");
    let other_outputs = [
        &outputs[0],
        &outputs[1],
        &outputs[2],
        &outputs[3],
        &outputs[4],
        &outputs[6],
        &outputs[7],
    ];
    assert_eq!(
        other_outputs
            .iter()
            .all(|output| !output.contains("claude-live")),
        true,
        "{outputs:?}"
    );
    assert_eq!(
        json_output(&outputs[6]),
        json!({}),
        "PostCompact stdout is model-visible"
    );
}

#[test]
fn codex_replays_postcompact_before_restart_and_has_no_plain_summary_carrier() {
    // why: Codex PreCompact stdout has no observed model carrier and PostCompact precedes the restart.
    // proves: CLAIM(codex-compact-delivery)
    // catches: M-1925 dispatch Codex restart text on PostCompact.
    // reaches: when Codex emits PostCompact first, then context reaches only the later compact SessionStart.
    let rig = HookRig::new(CODEX);
    rig.hold(SESSION, "codex-live");
    let trace = rig.trace();
    assert_eq!(
        trace
            .iter()
            .map(|row| row["hook_event_name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "SessionStart",
            "UserPromptSubmit",
            "PostToolUse",
            "PreCompact",
            "PostCompact",
            "SessionStart",
            "UserPromptSubmit"
        ]
    );
    let evidence = delivery();
    let rows = &evidence["codex"]["rollout_message_markers"];
    assert!(captured_marker(rows, "developer", "S8-SENTINEL-12"));
    assert!(captured_marker(rows, "assistant", "S8-SENTINEL-12"));
    assert!(
        evidence["codex"]["ui_hook_notice_markers"]
            .as_array()
            .unwrap()
            .contains(&json!("S8-SENTINEL-16"))
    );
    assert!(!rows.to_string().contains("S8-SENTINEL-15"));

    append(&rig.transcript, json!({"type":"compacted", "payload":{}}));
    let outputs: Vec<_> = trace.iter().map(|row| rig.hook(row)).collect();
    assert_eq!(json_output(&outputs[3]), json!({}));
    assert_eq!(json_output(&outputs[4]), json!({}));
    let restart = hook_context(&outputs[5], "SessionStart");
    assert_eq!(restart.contains("codex-live"), true, "{restart}");
    assert!(!hook_context(&outputs[0], "SessionStart").contains("codex-live"));
    assert_eq!(json_output(&rig.hook(&trace[5])), json!({}));
}

#[test]
fn hook_claims_use_native_identity_and_reject_missing_identity() {
    // why: session payload identity is required even when a T3 environment could own a hold.
    // proves: CLAIM(hook-native-identity)
    // catches: M-1901 use the prompt ID, drop the native ID requirement, or merge two native sessions' claims.
    // reaches: when two native sessions receive the same compact prompt ID, then each sees its own hold once.
    let mut rig = HookRig::new(CLAUDE);
    rig.hold(SESSION, "hold-native-one");
    rig.hold(FOREIGN, "hold-native-two");
    let mut restart = rig.event("SessionStart", Some("compact"));
    let mut pre = rig.event("PreCompact", None);
    let mut missing = restart.clone();
    missing.as_object_mut().unwrap().remove("session_id");
    let before = common::list_files(&rig.sandbox.state_root());
    assert_eq!(json_output(&rig.hook(&missing)), json!({}));
    assert_eq!(common::list_files(&rig.sandbox.state_root()), before);
    rig.hook(&pre);
    append(
        &rig.transcript,
        json!({"type":"user", "isCompactSummary":true}),
    );
    let first = hook_context(&rig.hook(&restart), "SessionStart");
    assert_eq!(
        first.contains("hold-native-one") && !first.contains("hold-native-two"),
        true,
        "{first}"
    );
    assert!(!hook_context(&rig.hook(&restart), "SessionStart").contains("hold-native-one"));

    rig.owner = FOREIGN;
    restart["session_id"] = json!(FOREIGN);
    pre["session_id"] = json!(FOREIGN);
    rig.hook(&pre);
    let second = hook_context(&rig.hook(&restart), "SessionStart");
    assert_eq!(
        second.contains("hold-native-two") && !second.contains("hold-native-one"),
        true,
        "{second}"
    );
}

#[test]
#[ignore = "requires generated compact-only launchers with a fault-injected Vigil"]
fn packaged_compact_launcher_recovers_from_missing_partial_and_hanging_vigil() {
    // why: the deadline and full-response validation must survive failure outside the Vigil process.
    // proves: CLAIM(compact-launcher-fail-open)
    // catches: M-1903 exit nonzero, forward partial bytes or omit the exact fallback.
    // reaches: when the compact-only registered command loses its executable, then restart still receives one valid model envelope.
    for (provider, artifact) in [
        (CLAUDE, "VIGIL_TEST_CLAUDE_FAILURE_COMMAND"),
        (CODEX, "VIGIL_TEST_CODEX_FAILURE_COMMAND"),
    ] {
        let rig = HookRig::new(provider);
        let restart = rig.event("SessionStart", Some("compact"));
        rig.hold(SESSION, "normal-live");
        assert_eq!(
            rig.compact().contains("normal-live"),
            true,
            "healthy restart control"
        );
        // The package test adapter generates the compact-only launcher with this binary path.
        let executable = rig.sandbox.input("faulted-vigil");
        let touched = rig.sandbox.input("fault-command-ran");
        let launch = artifact_input(artifact);
        for body in [
            None,
            Some(r#"printf '%s' '{"partial":'; exit 73"#),
            Some(r#"printf '%s' '{"partial":'; sleep 30"#),
            Some(r#"printf '%s' '{"partial":'; exit 0"#),
        ] {
            if let Some(body) = body {
                write_script(&executable, &format!(": > \"$FAULT_COMMAND_RAN\"\n{body}"));
            }
            let mut command = rig.shell(&launch);
            command
                .env("VIGIL_TEST_FAILURE_BIN", &executable)
                .env("FAULT_COMMAND_RAN", &touched);
            let began = Instant::now();
            let output =
                common::finish_within(start(command, &restart.to_string()), Duration::from_secs(1));
            assert_eq!(
                began.elapsed() < Duration::from_millis(500),
                true,
                "compact fallback missed the 250 ms deadline plus scheduling allowance"
            );
            assert_eq!(
                json_output(&successful_stdout(output, &restart)),
                json!({"hookSpecificOutput": {"hookEventName": "SessionStart", "additionalContext": FALLBACK}}),
            );
            assert_eq!(
                touched.exists(),
                body.is_some(),
                "fault injection must reach the packaged launcher"
            );
            if body.is_some() {
                fs::remove_file(&touched).unwrap();
            }
        }
        rig.assert_no_probes();
    }
}

fn artifact_input(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("provide packaged hook test artifact in {name}"))
}

#[test]
fn restart_reads_fresh_owned_holds_and_quota_before_skill_rereads() {
    // why: a restart must fetch current local state after compaction and observe the same account inputs as the forecast.
    // proves: CLAIM(compact-fresh-state), CLAIM(one-usage-snapshot)
    // catches: M-1904 reuse the pre-compaction snapshot; M-1905 include another owner's hold or a terminal hold.
    // catches: M-1907 omit the below-reserve dispatch forecast.
    // reaches: when a hold ends and quota changes during compaction, then the restart includes the newly live owned work and forecast.
    let rig = HookRig::new(CLAUDE);
    let skill = rig.skill("build-loop");
    let skill = skill.to_str().unwrap();
    let pre = rig.event("PreCompact", None);
    let restart = rig.event("SessionStart", Some("compact"));
    let mut post = rig.event("PostCompact", None);
    rig.hold(SESSION, "outgoing-hold");
    rig.hold(FOREIGN, "unrelated-hold");
    let old_reset = rig.usage("claude", 78, 0, 4500);
    rig.turn(184_000);
    rig.hook(&rig.event("PostToolUse", None));
    let instructions = rig.hook(&pre);
    assert_eq!(
        !instructions.contains(&old_reset) && !instructions.contains("22% left"),
        true,
        "{instructions}"
    );

    rig.cli(SESSION, &["cancel", "outgoing-hold"]);
    rig.hold(SESSION, "new-live-hold");
    let reset = rig.usage("claude", 87, 0, 9600);
    let dispatched = rig.cli(
        SESSION,
        &[
            "hold",
            "add",
            "new-live-hold",
            "--for",
            "none",
            "--label",
            "dispatch-slice",
            "--meta",
            "p50=2400",
            "--meta",
            "p80=3500",
            "--meta",
            "model=claude-haiku-5-5",
        ],
    );
    assert_eq!(
        dispatched["advice"].to_string().contains("does not fit"),
        true,
        "setup forecast: {dispatched}"
    );
    post["compact_summary"] = json!(format!(
        "Cached notes: outgoing-hold had 22% left, reset at {old_reset}. Forecast 17h and context 184k."
    ));
    append(
        &rig.transcript,
        json!({"type": "user", "isCompactSummary": true,
        "message": {"role": "user", "content": post["compact_summary"]}}),
    );
    let context = hook_context(&rig.hook(&restart), "SessionStart");
    ordered(
        &context,
        &["new-live-hold", "13% left", "does not fit", skill],
    );
    let hold_section = context.split("13% left").next().unwrap();
    assert_eq!(
        hold_section.contains("keepalive") && hold_section.to_lowercase().contains("background"),
        true,
        "{context}"
    );
    assert_eq!(
        context.contains(&reset),
        true,
        "missing current reset: {context}"
    );
    for stale in [
        "outgoing-hold",
        "unrelated-hold",
        "22% left",
        &old_reset,
        "17h",
        "184k",
    ] {
        assert_eq!(
            !context.contains(stale),
            true,
            "stale or foreign {stale:?} in {context:?}"
        );
    }
    assert_eq!(json_output(&rig.hook(&post)), json!({}));
    assert!(!hook_context(&rig.hook(&restart), "SessionStart").contains("new-live-hold"));
}

#[test]
fn restart_reports_expired_usage_as_unknown_even_with_a_live_timed_run() {
    // why: old burn history can still compute a forecast after its reading ceased to be usable.
    // proves: CLAIM(forecast-availability)
    // catches: M-1906 accept expired samples for a quota row or forecast.
    // reaches: when compact ends after sample expiry, then the live work survives and its quota becomes unknown with no forecast.
    let rig = HookRig::new(CODEX);
    rig.hold(SESSION, "expiry-live-hold");
    rig.usage("codex", 87, 0, 9600);
    let dispatched = rig.cli(
        SESSION,
        &[
            "hold",
            "add",
            "expiry-live-hold",
            "--for",
            "none",
            "--label",
            "expiry-dispatch",
            "--meta",
            "p50=2400",
            "--meta",
            "p80=3500",
            "--meta",
            "model=gpt-6-sol",
        ],
    );
    assert_eq!(
        dispatched["advice"].to_string().contains("does not fit"),
        true,
        "fresh control: {dispatched}"
    );
    rig.hook(&rig.event("PreCompact", None));
    let expired_reset = rig.usage("codex", 87, 7200, 3600);
    assert!(rig.cli(SESSION, &["usage", "--json"])["windows"][0]["remaining_pct"].is_null());
    rig.hook(&rig.event("PostCompact", None));
    let context = hook_context(
        &rig.hook(&rig.event("SessionStart", Some("compact"))),
        "SessionStart",
    );
    ordered(&context, &["expiry-live-hold", "unknown"]);
    for stale in ["13% left", "does not fit", "run fits", &expired_reset] {
        assert_eq!(
            !context.contains(stale),
            true,
            "expired {stale:?} in {context:?}"
        );
    }
}

fn set_threshold(rig: &HookRig, tokens: u64) {
    write(
        &rig.sandbox.dir.path().join("config/vigil/context.toml"),
        &format!("[claude.\"{MODEL}\"]\nnotice_tokens = {tokens}\nadvise_tokens = {tokens}\n"),
    );
}

fn for_event(rig: &HookRig, event: &Value) -> String {
    hook_context(&rig.hook(event), event["hook_event_name"].as_str().unwrap())
}

#[test]
fn prompt_and_tool_claim_each_band_and_skill_revision_once_then_rearm() {
    // why: racing hook processes must share claims without consuming the next band, revision or post-compact reread.
    // proves: CLAIM(hook-claim-once), CLAIM(hook-band-rearm)
    // catches: M-1908 use the hard-coded Claude threshold; M-1909 repeat the same band.
    // catches: M-1910 forget to rearm below the tier; M-1911 discard or repeat a changed skill revision.
    // reaches: when independent prompt and tool processes see one revision and a new band, then their combined output contains one of each.
    let rig = HookRig::new(CLAUDE);
    let rules = rig
        .sandbox
        .home()
        .join(".claude/skills/build-loop/race-rules.md");
    write(&rules, "before\n");
    let skill = rig.skill("build-loop");
    set_threshold(&rig, 137_000);
    let prompt = rig.event("UserPromptSubmit", None);
    let tool = rig.event("PostToolUse", None);
    rig.turn(136_000);
    let baseline = for_event(&rig, &prompt);
    assert_eq!(
        !baseline.contains("compact or hand off") && !baseline.contains("race-rules.md"),
        true,
        "{baseline}"
    );
    rig.turn(138_000);
    write(&rules, "revision one has different content\n");

    let barrier = Barrier::new(2);
    let (prompt_text, tool_text) = std::thread::scope(|scope| {
        let prompt_call = scope.spawn(|| {
            barrier.wait();
            for_event(&rig, &prompt)
        });
        barrier.wait();
        let tool_text = for_event(&rig, &tool);
        (prompt_call.join().unwrap(), tool_text)
    });
    let both = format!("{prompt_text}\n{tool_text}");
    assert_eq!(both.matches("compact or hand off").count(), 1, "{both}");
    assert_eq!(both.matches("race-rules.md").count(), 1, "{both}");

    rig.turn(223_000);
    assert_eq!(
        !for_event(&rig, &tool).contains("compact or hand off"),
        true,
        "next band starts at 237k"
    );
    rig.turn(238_000);
    assert_eq!(
        for_event(&rig, &prompt).contains("compact or hand off"),
        true,
        "237k band was never delivered"
    );
    rig.turn(150_000);
    assert_eq!(
        !for_event(&rig, &tool).contains("compact or hand off"),
        true,
        "retreat inside the tier cannot lower the high-water mark"
    );
    rig.turn(239_000);
    assert_eq!(
        !for_event(&rig, &tool).contains("compact or hand off"),
        true,
        "same high-water band was replayed"
    );
    assert_eq!(
        !for_event(&rig, &prompt).contains("race-rules.md"),
        true,
        "claimed skill edit repeated"
    );

    write(&rules, "revision two has different content\n");
    let locks = hook_ledger_locks(&rig);
    assert_eq!(
        !for_event(&rig, &tool).contains("race-rules.md"),
        true,
        "busy claim escaped before commit"
    );
    drop(locks);
    assert_eq!(for_event(&rig, &tool).matches("race-rules.md").count(), 1);
    let restart = rig.compact();
    assert_eq!(
        restart.matches(skill.to_str().unwrap()).count(),
        1,
        "{restart}"
    );
    assert_eq!(
        !restart.contains("race-rules.md"),
        true,
        "already delivered revision: {restart}"
    );
    rig.turn(136_000);
    assert!(!for_event(&rig, &prompt).contains("compact or hand off"));
    rig.turn(139_000);
    assert_eq!(
        for_event(&rig, &tool).contains("compact or hand off"),
        true,
        "new crossing after drop was lost"
    );
}

fn hook_ledger_locks(rig: &HookRig) -> Vec<File> {
    // With no hold, Workq or advisory, only the hook claims need Store locks.
    let locks: Vec<_> = common::list_files(&rig.sandbox.state_root())
        .into_iter()
        .map(|(path, _)| path)
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "lock")
        })
        .map(|path| {
            let lock = File::options().read(true).write(true).open(path).unwrap();
            lock.lock().unwrap();
            lock
        })
        .collect();
    assert_eq!(
        !locks.is_empty(),
        true,
        "no Store lock created by a claimed hook event"
    );
    locks
}

#[test]
fn eligible_prompt_tool_and_restart_never_probe_even_during_setup() {
    // why: a probe can return quickly or fail silently, so latency cannot establish zero provider calls.
    // proves: CLAIM(hook-zero-probes)
    // catches: M-1912 call any provider executable or start the existing curl transport.
    // reaches: when probe-ready credentials and active holds make live advice eligible, then the hook still uses stored usage exclusively.
    let rig = HookRig::new(CLAUDE);
    let mut control = rig.shell("claude");
    let control = control.output().unwrap();
    assert_eq!(control.status.code(), Some(97));
    assert_eq!(fs::read_to_string(&rig.probes).unwrap(), "claude\n");
    fs::write(&rig.probes, "").unwrap();

    rig.hold(SESSION, "local-only-hold");
    rig.usage("claude", 87, 0, 9600);
    rig.turn(549_000);
    let prompt = for_event(&rig, &rig.event("UserPromptSubmit", None));
    assert_eq!(prompt.contains("compact or hand off"), true, "{prompt}");
    rig.turn(649_000);
    let tool = for_event(&rig, &rig.event("PostToolUse", None));
    assert_eq!(tool.contains("compact or hand off"), true, "{tool}");
    let restart = rig.compact();
    assert_eq!(restart.contains("13% left"), true, "{restart}");
    rig.assert_no_probes();
}

fn installed_commands(path: &str, event: &str, discriminator: &str) -> Vec<String> {
    let contents = fs::read_to_string(path).unwrap();
    let settings = json_output(&contents);
    settings["hooks"][event]
        .as_array()
        .unwrap_or_else(|| panic!("{path}: missing {event} registration"))
        .iter()
        .filter(|group| {
            let matcher = group["matcher"].as_str().unwrap_or("");
            matcher.is_empty()
                || regex::Regex::new(&format!("^(?:{matcher})$"))
                    .unwrap()
                    .is_match(discriminator)
        })
        .flat_map(|group| group["hooks"].as_array().unwrap())
        .map(|hook| hook["command"].as_str().unwrap().to_owned())
        .collect()
}

fn ready_queue(rig: &HookRig, enabled: bool) {
    let events = rig.queue().join("events.jsonl");
    fs::create_dir_all(events.parent().unwrap()).unwrap();
    let time = Utc::now().timestamp();
    append(&events, json!({"t": time, "op": "on"}));
    append(
        &events,
        json!({"t": time, "op": "add", "n": 2, "text": "Verify release checklist"}),
    );
    append(
        &events,
        json!({"t": time, "op": "add", "n": 9, "text": "Read signed acceptance"}),
    );
    append(
        &events,
        json!({"t": time, "op": "move", "n": 9, "after": 0}),
    );
    if !enabled {
        append(&events, json!({"t": time, "op": "off"}));
    }
}

#[test]
#[ignore = "requires the installed Workq data command"]
fn workq_owner_capture_preserves_existing_order_and_utf8_compact_budget() {
    // why: upgrading an existing queue must keep numbering, filtering and the queue's own bounds.
    // proves: CLAIM(owner-only), CLAIM(bounded)
    // catches: M-1913 capture a machine prompt; M-1914 ignore opted-in state or reset numbering/order.
    // catches: M-1915 count characters instead of UTF-8 bytes, drop truncation or cut a codepoint.
    // reaches: when an opted-in session receives human and machine prompts, then only two identical owner requests take new inbox numbers.
    let rig = HookRig::new(CLAUDE);
    ready_queue(&rig, true);
    let inbox = rig.queue().join("inbox.jsonl");
    append(
        &inbox,
        json!({
            "m": "m7", "t": Utc::now().timestamp(), "text": "Unfiled before the switch", "chars": 25
        }),
    );
    let mut prompt = rig.event("UserPromptSubmit", None);
    let long_text = format!(
        "Owner request begins. {} END-OF-OWNER-REQUEST",
        "猫".repeat(2300)
    );
    prompt["prompt"] = json!(long_text);
    let owner = for_event(&rig, &prompt);
    ordered(
        &owner,
        &["m8", "Read signed acceptance", "Verify release checklist"],
    );
    assert_eq!(
        owner.lines().count() <= 6 && owner.chars().count() <= 600,
        true,
        "{owner}"
    );
    let mut machine = prompt.clone();
    machine["prompt"] =
        json!("<task-notification>Machine prompt must stay silent</task-notification>");
    let machine_response = for_event(&rig, &machine);
    assert_eq!(
        !machine_response.contains("captured"),
        true,
        "{machine_response}"
    );
    prompt["prompt_id"] = json!("00000000-0000-4000-8000-000000000098");
    assert!(for_event(&rig, &prompt).contains("m9"));
    let rows: Vec<Value> = fs::read_to_string(&inbox)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        rows.iter()
            .map(|row| row["m"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["m7", "m8", "m9"]
    );
    assert_eq!(rows[1]["text"], long_text);
    assert_eq!(rows[2]["text"], long_text);
    let restart = rig.compact();
    let queue = restart
        .split_once("workq:")
        .unwrap_or_else(|| panic!("missing Workq section: {restart}"))
        .1;
    ordered(
        queue,
        &[
            "Read signed acceptance",
            "Verify release checklist",
            "Owner inbox m9",
            "Owner request begins.",
            "[truncated",
        ],
    );
    assert_eq!(
        queue.len() + "workq:".len() <= 6000,
        true,
        "{} bytes in Workq",
        queue.len() + "workq:".len()
    );
    assert_eq!(
        !queue.contains('�') && !queue.contains("END-OF-OWNER-REQUEST"),
        true,
        "{queue}"
    );
}

#[test]
#[ignore = "requires the installed Claude launcher and Workq data command"]
fn installed_prompt_and_tool_launcher_p95_is_under_fifty_ms() {
    // why: every turn and tool call pays the full launcher cost, including lock contention.
    // proves: CLAIM(hook-latency-budget)
    // catches: M-1912 attempt a provider probe in the full launcher path.
    // reaches: when the fixture loads eight skills and both queue states run with free and held locks, then each 100-call p95 stays below 50 ms.
    let control = HookRig::new(CLAUDE);
    for_event(&control, &control.event("UserPromptSubmit", None));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut slowest_p95 = Duration::ZERO;
    let mut accepted_captures = 0;
    for (event, command_var) in [
        ("UserPromptSubmit", "VIGIL_TEST_CLAUDE_PROMPT_COMMAND"),
        ("PostToolUse", "VIGIL_TEST_CLAUDE_TOOL_COMMAND"),
    ] {
        let command = artifact_input(command_var);
        for enabled in [false, true] {
            for warm in [false, true] {
                for contended in [false, true] {
                    let shared = warm.then(|| {
                        let rig = timing_fixture(enabled);
                        rig.turn(138_000);
                        let payload = rig.event(event, None);
                        let output =
                            runtime.block_on(timed_hook(rig.shell(&command), &payload.to_string()));
                        let context = hook_context(&successful_stdout(output, &payload), event);
                        assert_eq!(
                            context.contains("compact or hand off"),
                            true,
                            "{event}: {context}"
                        );
                        rig.assert_no_probes();
                        rig
                    });
                    let cohort =
                        format!("{event} queue={enabled} warm={warm} contended={contended}");
                    let mut samples = Vec::with_capacity(100);
                    let mut captures = 0;
                    for index in 0..100 {
                        let fresh;
                        let rig = match shared.as_ref() {
                            Some(rig) => rig,
                            None => {
                                fresh = timing_fixture(enabled);
                                &fresh
                            }
                        };
                        let locks = contended.then(|| {
                            let claim_path = rig.sandbox.state_root().join("hook-claims.json.lock");
                            fs::create_dir_all(claim_path.parent().unwrap()).unwrap();
                            let claims = OpenOptions::new()
                                .write(true)
                                .create(true)
                                .truncate(false)
                                .open(claim_path)
                                .unwrap();
                            claims.lock().unwrap();
                            (claims, lock_file(&rig.queue().join("events.jsonl")))
                        });
                        rig.turn(141_000);
                        let mut payload = rig.event(event, None);
                        if event == "UserPromptSubmit" {
                            payload["prompt"] = json!(format!("Fixture owner request {index}"));
                        }
                        let stdin = payload.to_string();
                        let command = rig.shell(&command);
                        let started = Instant::now();
                        // Timer includes shell startup, pipe I/O and process exit.
                        let output = runtime.block_on(timed_hook(command, &stdin));
                        samples.push(started.elapsed());
                        drop(locks);
                        hook_context(&successful_stdout(output, &payload), event);
                        rig.assert_no_probes();

                        // Count the persisted request by its distinct text. Both
                        // a direct inbox capture and a spill count as accepted.
                        if enabled && event == "UserPromptSubmit" {
                            let log = if contended {
                                "spill.jsonl"
                            } else {
                                "inbox.jsonl"
                            };
                            let rows =
                                fs::read_to_string(rig.queue().join(log)).unwrap_or_default();
                            captures += usize::from(rows.lines().any(|line| {
                                serde_json::from_str::<Value>(line)
                                    .ok()
                                    .is_some_and(|row| row["text"] == payload["prompt"])
                            }));
                        }
                    }
                    samples.sort_unstable();
                    let p95 = samples[94];
                    eprintln!("{cohort} n=100 p95={p95:?} accepted={captures}");
                    slowest_p95 = slowest_p95.max(p95);
                    accepted_captures += captures;
                }
            }
        }
    }
    assert_eq!(
        accepted_captures, 400,
        "four enabled prompt cohorts must retain 100 each"
    );
    assert_eq!(
        slowest_p95 < Duration::from_millis(50),
        true,
        "slowest p95: {slowest_p95:?}"
    );
}

async fn timed_hook(command: Command, input: &str) -> Output {
    use tokio::io::AsyncWriteExt;
    let mut command = tokio::process::Command::from(command);
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .await
            .unwrap();
        child.wait_with_output().await.unwrap()
    })
    .await
    .expect("installed launcher failed to return during lock contention")
}

fn timing_fixture(enabled: bool) -> HookRig {
    let rig = HookRig::new(CLAUDE);
    ready_queue(&rig, true);
    if !enabled {
        let off = output_within(rig.shell("workq off"), HOOK_TEST_TIMEOUT);
        assert_eq!(
            off.status.success(),
            true,
            "{}",
            String::from_utf8_lossy(&off.stderr)
        );
    }
    set_threshold(&rig, 137_000);
    // A large complete JSONL prefix makes a full rescan measurable. A warm
    // invocation has the same relevant skill set plus a single new turn.
    let row = format!(
        "{{\"type\":\"user\",\"message\":{{\"role\":\"user\",\"content\":\"{}\"}}}}\n",
        "x".repeat(192)
    );
    fs::write(&rig.transcript, row.repeat(8192)).unwrap();
    for skill in [
        "build-loop",
        "vigil",
        "test-quality",
        "technical-excellence",
        "boat",
        "qex",
        "handling-ambiguous-work",
        "agentpace",
    ] {
        rig.skill(skill);
    }
    rig
}

#[test]
#[ignore = "requires generated Claude settings and the legacy Usagewindow hook"]
fn switched_claude_registrations_deliver_queue_and_snapshot_once_without_legacy_warning() {
    // why: a legacy Usagewindow registration can re-inject stale quota after Vigil has acquired the restart slot.
    // proves: CLAIM(compact-single-owner)
    // catches: M-1916 deliver an old queued Usagewindow SessionStart warning.
    // reaches: when generated settings replay a compact trace with either Usagewindow state, then the old pending status stays out of model context.
    let control = HookRig::new(CLAUDE);
    control.hold(SESSION, "switch-control-live");
    assert!(control.compact().contains("switch-control-live"));

    for settings in [
        "VIGIL_TEST_CLAUDE_SETTINGS_UW_ON",
        "VIGIL_TEST_CLAUDE_SETTINGS_UW_OFF",
    ] {
        let rig = HookRig::new(CLAUDE);
        let config = artifact_input(settings);
        ready_queue(&rig, true);
        let skill = rig.skill("build-loop");
        rig.usage("claude", 81, 0, 9600);
        let restart = rig.event("SessionStart", Some("compact"));
        assert_legacy_warning_is_pending(&rig, &restart);

        let mut prompt = rig.event("UserPromptSubmit", None);
        prompt["prompt"] = json!("Switched config owner request");
        let context = registered_context(&rig, &config, &prompt);
        assert_eq!(context.contains("m1"), true, "{context}");
        registered_context(&rig, &config, &rig.event("PreCompact", None));
        let context = registered_context(&rig, &config, &restart);
        ordered(
            &context,
            &[
                "19% left",
                skill.to_str().unwrap(),
                "Read signed acceptance",
                "Verify release checklist",
                "Switched config owner request",
            ],
        );
        for needle in [
            "19% left",
            "Read signed acceptance",
            skill.to_str().unwrap(),
        ] {
            assert_eq!(context.matches(needle).count(), 1, "{context}");
        }
        assert_eq!(!context.contains(LEGACY_WARNING), true, "{context}");
        // The retired transport never claimed the queued message.
        assert!(
            matches!(rig.legacy.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
        );
    }
}

fn registered_context(rig: &HookRig, settings: &str, event: &Value) -> String {
    let name = event["hook_event_name"].as_str().unwrap();
    let discriminator = ["source", "trigger", "tool_name"]
        .into_iter()
        .find_map(|key| event[key].as_str())
        .unwrap_or("");
    let commands = installed_commands(settings, name, discriminator);
    assert_eq!(
        !commands.is_empty(),
        true,
        "no installed hooks matched {name}({discriminator})"
    );
    let mut context = String::new();
    for script in commands {
        assert_eq!(
            !script.contains("UW_DAEMON_URL="),
            true,
            "generate test settings without an embedded Usagewindow daemon address"
        );
        let output = common::finish_within(
            start(rig.shell(&script), &event.to_string()),
            HOOK_TEST_TIMEOUT,
        );
        let stdout = successful_stdout(output, event);
        if name != "PreCompact" && !stdout.trim().is_empty() {
            let value = json_output(&stdout);
            if let Some(addition) = value["hookSpecificOutput"]["additionalContext"].as_str() {
                assert_eq!(value["hookSpecificOutput"]["hookEventName"], name);
                context.push_str(addition);
                context.push('\n');
            }
        }
    }
    rig.assert_no_probes();
    context.trim_end().to_owned()
}

fn assert_legacy_warning_is_pending(rig: &HookRig, restart: &Value) {
    use std::io::Read;

    // The old binary POSTs hook stdin to /api/hooks. A local fixture returns
    // exactly what uw-web returned for a pending SessionStart row.
    let response = json!({"hookSpecificOutput": {
        "hookEventName": "SessionStart", "additionalContext": LEGACY_WARNING
    }})
    .to_string();
    let old_binary = artifact_input("VIGIL_TEST_LEGACY_UW_HOOK");
    let mut old_hook = Command::new(old_binary);
    rig.configure(&mut old_hook, SESSION);
    let child = start(old_hook, &restart.to_string());
    let mut stream = None;
    assert_eq!(
        common::wait_until(Duration::from_secs(1), || {
            stream = rig.legacy.accept().ok().map(|(stream, _)| stream);
            stream.is_some()
        }),
        true,
        "the old hook must reach the queued status endpoint"
    );
    let mut stream = stream.unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut request = [0; 8192];
    let count = stream.read(&mut request).unwrap();
    assert_eq!(
        request[..count].starts_with(b"POST /api/hooks"),
        true,
        "{:?}",
        String::from_utf8_lossy(&request[..count])
    );
    write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
    let output = common::finish_within(child, HOOK_TEST_TIMEOUT);
    assert_eq!(
        hook_context(&successful_stdout(output, restart), "SessionStart"),
        LEGACY_WARNING
    );
    // Keep the same endpoint live. A switched invocation that still POSTs
    // will leave a connection for the test to detect after replay.
}

#[test]
fn cursor_native_precompact_fails_open_without_claiming_restart_context() {
    // why: Cursor is fail-open only in this slice until a real capture establishes its lifecycle.
    // proves: CLAIM(cursor-capability-gate)
    // catches: M-1926 treat Cursor's native preCompact as a confirmed restart.
    // reaches: when a synthetic Cursor-native payload reaches dispatch, then it exits successfully with an empty object.
    let rig = HookRig::new("cursor");
    let native =
        json!({"hook_event_name": "preCompact", "conversation_id": SESSION, "trigger": "manual"});
    assert_eq!(json_output(&rig.hook(&native)), json!({}));
    let mut extended = native;
    extended["session_id"] = json!(SESSION);
    assert_eq!(json_output(&rig.hook(&extended)), json!({}));
}

fn lock_file(path: &Path) -> File {
    let file = File::options().read(true).write(true).open(path).unwrap();
    file.lock().unwrap();
    file
}

#[test]
fn restart_recovers_after_precompact_claim_contention() {
    // why: the next compact boundary can arrive while a prompt owns the claims ledger.
    // catches: M-1928 collapse distinct restart positions after a busy PreCompact.
    let rig = HookRig::new(CLAUDE);
    rig.hold(SESSION, "next-compaction-hold");
    assert!(rig.compact().contains("next-compaction-hold"));
    let restart = rig.event("SessionStart", Some("compact"));
    assert_eq!(json_output(&rig.hook(&restart)), json!({}));

    let lock = lock_file(&rig.sandbox.state_root().join("hook-claims.json.lock"));
    assert!(
        rig.hook(&rig.event("PreCompact", None))
            .contains("Carry forward")
    );
    drop(lock);
    append(
        &rig.transcript,
        json!({"type":"user", "isCompactSummary":true}),
    );
    assert!(for_event(&rig, &restart).contains("next-compaction-hold"));
    assert_eq!(json_output(&rig.hook(&restart)), json!({}));
}

#[test]
fn confirmed_restarts_deliver_each_transcript_position_once() {
    // why: an obsolete PreCompact lock must not suppress the next confirmed restart.
    // catches: M-1928 collapse separate transcript positions into one claim.
    // catches: M-1929 deliver the same restart twice.
    let rig = HookRig::new(CLAUDE);
    let restart = rig.event("SessionStart", Some("compact"));
    rig.hold(SESSION, "first-restart-hold");
    assert!(rig.compact().contains("first-restart-hold"));
    assert_eq!(json_output(&rig.hook(&restart)), json!({}));

    let obsolete_lock = rig.sandbox.state_root().join("hook-compactions.json.lock");
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&obsolete_lock)
        .unwrap();
    let _lock = lock_file(&obsolete_lock);
    assert!(
        rig.hook(&rig.event("PreCompact", None))
            .contains("Carry forward")
    );
    append(
        &rig.transcript,
        json!({"type":"user", "isCompactSummary":true}),
    );
    rig.hold(SESSION, "second-restart-hold");
    let context = for_event(&rig, &restart);
    assert_eq!(context.contains("second-restart-hold"), true, "{context}");
    assert_eq!(json_output(&rig.hook(&restart)), json!({}));
}

#[test]
fn unrelated_transcript_append_does_not_reopen_a_restart_claim() {
    // why: a normal turn may be written before the same compact hook is replayed.
    // proves: CLAIM(restart-position)
    // catches: M-1934 use the current transcript length as the compact record offset.
    // catches: M-1929 skip restart deduplication.
    let rig = HookRig::new(CLAUDE);
    rig.hold(SESSION, "one-compaction-hold");
    assert!(rig.compact().contains("one-compaction-hold"));
    let restart = rig.event("SessionStart", Some("compact"));
    assert_eq!(json_output(&rig.hook(&restart)), json!({}));
    rig.turn(12_000);
    assert_eq!(json_output(&rig.hook(&restart)), json!({}));
}

#[test]
fn restart_without_a_compact_record_delivers_current_context_on_replay() {
    // why: a compact SessionStart can arrive before its transcript record is available.
    // catches: M-1935 claim the current transcript length when evidence is missing.
    let rig = HookRig::new(CLAUDE);
    rig.turn(12_000);
    let restart = rig.event("SessionStart", Some("compact"));
    rig.hold(SESSION, "first-live-hold");
    assert!(for_event(&rig, &restart).contains("first-live-hold"));
    rig.hold(SESSION, "new-live-hold");
    let context = for_event(&rig, &restart);
    assert_eq!(context.contains("new-live-hold"), true, "{context}");
}

#[test]
fn restart_keeps_independent_sections_when_claims_are_unavailable() {
    // why: a lock or I/O failure should leave the fresh hold, quota and skill context readable.
    // catches: M-1918 return only the fallback when claims are unavailable.
    let rig = HookRig::new(CLAUDE);
    rig.hold(SESSION, "independent-hold");
    rig.usage("claude", 87, 0, 9600);
    let skill = rig.skill("build-loop");
    rig.hook(&rig.event("PostToolUse", None));
    let restart = rig.event("SessionStart", Some("compact"));
    let path = rig.sandbox.state_root().join("hook-claims.json.lock");
    let lock = lock_file(&path);
    let busy = for_event(&rig, &restart);
    drop(lock);
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    let broken = for_event(&rig, &restart);
    for context in [busy, broken] {
        ordered(
            &context,
            &["independent-hold", "13% left", skill.to_str().unwrap()],
        );
    }
}

#[test]
fn compact_summary_is_not_skill_evidence() {
    // why: summary prose can mention directories without a corresponding load.
    // catches: M-1919 scan a compact summary as though it were a normal skill load.
    let rig = HookRig::new(CLAUDE);
    let real = rig.skill("read-fixture");
    let skill_dir = real.parent().unwrap().parent().unwrap();
    write(&skill_dir.join("build-loop/SKILL.md"), "# Mentioned only");
    write(
        &skill_dir.join("skill-fixture/SKILL.md"),
        "# Loaded by Skill",
    );
    write(&skill_dir.join("bash-fixture/SKILL.md"), "# Loaded by Bash");
    append(
        &rig.transcript,
        json!({"type":"user","message":{"content":
        format!("Base directory for this skill: {}", skill_dir.join("skill-fixture").display())}}),
    );
    append(
        &rig.transcript,
        json!({"type":"assistant","message":{"content":[{
            "type":"tool_use","name":"Bash","input":{"command":
                format!("cat {}", skill_dir.join("bash-fixture/SKILL.md").display())}
        }]}}),
    );
    rig.hook(&rig.event("PreCompact", None));
    append(
        &rig.transcript,
        json!({"type":"user","isCompactSummary":true,"message":{"content":
        format!("Base directory for this skill: {}", skill_dir.join("build-loop").display())}}),
    );
    let context = for_event(&rig, &rig.event("SessionStart", Some("compact")));
    ordered(
        &context,
        &[
            "bash-fixture/SKILL.md",
            "read-fixture/SKILL.md",
            "skill-fixture/SKILL.md",
        ],
    );
    assert_eq!(!context.contains("build-loop/SKILL.md"), true, "{context}");
}

#[test]
fn oversized_skill_load_is_reread_without_incomplete_history() {
    // why: a real skill body can exceed the transcript cache's 64 KiB line limit.
    // catches: raise the line cap to 128 KiB instead of removing it, losing large skill rereads.
    let rig = HookRig::new(CLAUDE);
    let skill = rig
        .sandbox
        .home()
        .join(".claude/skills/large-fixture/SKILL.md");
    write(&skill, "# Large skill reread witness\n");
    append(
        &rig.transcript,
        json!({"type":"user","message":{"content":format!(
            "Base directory for this skill: {}\n{}",
            skill.parent().unwrap().display(), "x".repeat(300_000)
        )}}),
    );
    let context = rig.compact();
    assert!(context.contains(skill.to_str().unwrap()), "{context}");
    assert!(
        !context.contains("Vigil could not establish the full skill history"),
        "{context}"
    );
}

#[test]
fn oversized_harness_record_does_not_mark_skill_history_incomplete() {
    // why: large harness bookkeeping mentions tool names without losing skill evidence.
    // catches: raise the line cap to 128 KiB and mark larger harness records incomplete.
    let rig = HookRig::new(CLAUDE);
    let record = format!(
        "{{\"type\":\"api-request-shape\",\"body\":\"SKILL.md Edit {}\"}}\n",
        "x".repeat(300_000)
    );
    write(&rig.transcript, &record);
    let skill = rig.skill("normal-fixture");
    let context = rig.compact();
    assert!(context.contains(skill.to_str().unwrap()), "{context}");
    assert!(
        !context.contains("Vigil could not establish the full skill history"),
        "{context}"
    );
}

#[test]
fn bounded_hold_scan_reports_incompleteness() {
    // why: a bounded directory scan cannot infer that the owner has no holds.
    // catches: M-1920 treat a capped scan as complete.
    // catches: M-1931 suggest a subcommand the CLI does not accept.
    let rig = HookRig::new(CLAUDE);
    assert!(rig.compact().contains("create a Vigil hold"));
    let watches = rig.sandbox.state_root().join("watches");
    fs::create_dir_all(&watches).unwrap();
    for index in 0..257 {
        File::create(watches.join(format!("{index}.tmp"))).unwrap();
    }
    let context = rig.compact();
    assert_eq!(
        context.lines().next(),
        Some("Vigil hold list incomplete; run vigil list.")
    );
    assert_eq!(!context.contains("create a Vigil hold"), true, "{context}");
}

#[test]
fn oversized_owned_hold_marks_the_restart_scan_incomplete() {
    // why: a live hold created by the CLI can exceed the hook's per-file limit.
    // catches: M-1930 drop a bounded read failure without marking the scan incomplete.
    let rig = HookRig::new(CLAUDE);
    let hold = "large-owned-hold";
    let a = format!("a={}", "a".repeat(70_000));
    let b = format!("b={}", "b".repeat(70_000));
    rig.cli(
        SESSION,
        &[
            "hold",
            "--id",
            hold,
            "--orchestrator",
            "false",
            "--for",
            "none",
            "--label",
            "active",
            "--meta",
            &a,
            "--meta",
            &b,
        ],
    );
    let path = rig
        .sandbox
        .state_root()
        .join("watches")
        .join(format!("{hold}.json"));
    assert!(fs::metadata(path).unwrap().len() > 128 * 1024);
    let listed = rig.cli(SESSION, &["list"]);
    assert!(listed.to_string().contains(hold));
    let context = rig.compact();
    assert_eq!(
        context.lines().next(),
        Some("Vigil hold list incomplete; run vigil list.")
    );
}

#[test]
fn unknown_codex_window_preserves_advice_claim() {
    // why: a missing context window does not establish a measured threshold drop.
    // catches: M-1921 clear advice claims on an unknown window.
    // Codex uses its fixed 200k threshold, independently of the reported window.
    let rig = HookRig::new(CODEX);
    let measure = |window, tokens| {
        let mut info = json!({"last_token_usage":{"total_tokens":tokens}});
        if let Some(window) = window {
            info["model_context_window"] = json!(window);
        }
        write(
            &rig.transcript,
            &format!(
                "{}\n",
                json!({"type":"event_msg","payload":{
                    "type":"token_count","info":info
                }})
            ),
        );
        for_event(&rig, &rig.event("UserPromptSubmit", None))
    };
    assert!(measure(Some(300_000), 250_000).contains("compact or hand off"));
    assert_eq!(measure(None::<u64>, 250_000), "");
    assert_eq!(measure(Some(300_000), 250_000), "");
    assert_eq!(measure(Some(300_000), 50_000), "");
    assert!(measure(Some(300_000), 250_000).contains("compact or hand off"));
}

#[test]
fn cursor_precompact_launcher_uses_user_message_on_child_failure() {
    // why: Cursor has a documented user_message carrier on this slot.
    // catches: M-1922 omit the fallback when the configured executable is absent.
    let payload =
        json!({"hook_event_name":"preCompact","conversation_id":SESSION,"trigger":"manual"});
    let rig = HookRig::new(CLAUDE);
    let launch = |program: &Path| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_vigil-hook-launcher"));
        rig.configure(&mut command, SESSION);
        command.args(["--provider", "cursor", "--slot", "pre-compact", "--vigil"]);
        command.arg(program);
        let output = common::finish_within(start(command, &payload.to_string()), HOOK_TEST_TIMEOUT);
        json_output(&successful_stdout(output, &payload))
    };
    assert_eq!(launch(&rig.binaries.join("vigil")), json!({}));
    assert_eq!(
        launch(&rig.binaries.join("missing")),
        json!({"user_message": FALLBACK})
    );
}

#[test]
#[ignore = "requires the installed Workq data command"]
fn contended_workq_capture_is_drained_before_the_next_prompt() {
    // why: the CLI and hook share the allocator even when the first prompt must wait.
    // catches: M-1923 skip the helper on lock contention.
    let rig = HookRig::new(CLAUDE);
    ready_queue(&rig, true);
    let lock = lock_file(&rig.queue().join("events.jsonl"));
    let mut prompt = rig.event("UserPromptSubmit", None);
    prompt["prompt"] = json!("First owner request during contention");
    rig.hook(&prompt);
    drop(lock);
    prompt["prompt"] = json!("Second owner request after contention");
    rig.hook(&prompt);
    let rows: Vec<Value> = fs::read_to_string(rig.queue().join("inbox.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let captures: Vec<_> = rows
        .iter()
        .map(|row| (row["m"].as_str().unwrap(), row["text"].as_str().unwrap()))
        .collect();
    assert_eq!(
        captures,
        [
            ("m1", "First owner request during contention"),
            ("m2", "Second owner request after contention")
        ]
    );
}

#[test]
#[ignore = "requires the installed Workq data command"]
fn workq_refuses_a_capture_that_would_cross_the_cap() {
    // why: the input is valid and the existing queue is still within its 2 MiB read cap.
    // catches: M-1924 silently discard the cap notice.
    let rig = HookRig::new(CLAUDE);
    ready_queue(&rig, true);
    let inbox = rig.queue().join("inbox.jsonl");
    let mut prompt = rig.event("UserPromptSubmit", None);
    prompt["prompt"] = json!("Warm control");
    assert!(for_event(&rig, &prompt).contains("m1"));
    let limit = 2 * 1024 * 1024;
    let remaining = limit
        - fs::metadata(rig.queue().join("events.jsonl"))
            .unwrap()
            .len();
    let prefix = r#"{"m":"m1","t":0,"text":""#;
    fs::write(
        &inbox,
        format!(
            "{prefix}{}\"}}\n",
            "x".repeat(remaining as usize - prefix.len() - 32)
        ),
    )
    .unwrap();
    let before = fs::metadata(&inbox).unwrap().len();
    prompt["prompt"] = json!("would exceed the queue cap ".repeat(8));
    assert_eq!(
        for_event(&rig, &prompt),
        "Workq capture is off until the queue shrinks."
    );
    assert_eq!(fs::metadata(inbox).unwrap().len(), before);
}

#[test]
fn fresh_workq_owner_prompt_reaches_the_helper_without_opt_in() {
    // why: a missing event log is the normal first prompt, not an opt-out.
    // catches: the old fast path discarded that prompt before calling WorkQ.
    let rig = HookRig::new(CLAUDE);
    assert!(!rig.queue().exists());
    let helper = rig.binaries.join("workq");
    if helper.is_symlink() {
        fs::remove_file(&helper).unwrap();
    }
    let calls = rig.sandbox.input("first-workq-request");
    write_script(
        &helper,
        &format!(
            "cat > '{}'\nprintf '%s' '{{\"version\":1,\"enabled\":true}}'",
            calls.display()
        ),
    );
    let mut prompt = rig.event("UserPromptSubmit", None);
    prompt["prompt"] = json!("Start a first owner work item");
    rig.hook(&prompt);
    let request: Value = serde_json::from_str(&fs::read_to_string(&calls).unwrap()).unwrap();
    assert_eq!(request["action"], "capture");
    assert_eq!(request["prompt"], "Start a first owner work item");
}

#[test]
#[ignore = "requires the installed Workq data command"]
fn opted_out_workq_prompt_does_not_start_the_helper() {
    // why: the normal opted-out prompt path pays no process startup after the CLI records off.
    // catches: M-1927 launch the helper even when the opt-out marker still matches the queue.
    let rig = HookRig::new(CLAUDE);
    ready_queue(&rig, true);
    let mut prompt = rig.event("UserPromptSubmit", None);
    prompt["prompt"] = json!("workq off");
    rig.hook(&prompt);

    let helper = rig.binaries.join("workq");
    fs::remove_file(&helper).unwrap();
    let touched = rig.sandbox.input("workq-started");
    write_script(
        &helper,
        &format!(
            "touch '{}'\nprintf '%s' '{{\"version\":1,\"enabled\":false}}'",
            touched.display()
        ),
    );
    prompt["prompt"] = json!("A regular owner prompt while opted out");
    rig.hook(&prompt);
    let launched_while_off = touched.exists();

    // An older writer can opt back in by appending to the queue log.
    append(&rig.queue().join("events.jsonl"), json!({"op":"on","t":0}));
    rig.hook(&prompt);
    assert_eq!(
        touched.exists(),
        true,
        "a stale opt-out marker must allow the helper"
    );
    assert_eq!(
        !launched_while_off, true,
        "a current opt-out marker must avoid startup"
    );
}

#[test]
fn staged_claude_hooks_leave_workq_to_the_legacy_hook() {
    // why: both staged registrations run the legacy Workq hook alongside Vigil.
    // catches: M-1936 ignore the staging flag and call the Workq helper.
    let rig = HookRig::new(CLAUDE);
    ready_queue(&rig, true);
    let helper = rig.binaries.join("workq");
    if helper.is_symlink() {
        fs::remove_file(&helper).unwrap();
    }
    let calls = rig.sandbox.input("workq-calls");
    write_script(
        &helper,
        &format!(
            "cat >> '{}'\nprintf '\\n' >> '{}'\nprintf '%s' '{{\"version\":1,\"enabled\":true}}'",
            calls.display(),
            calls.display()
        ),
    );
    fs::write(&calls, "").unwrap();

    let mut prompt = rig.event("UserPromptSubmit", None);
    prompt["prompt"] = json!("An ordinary owner request");
    let restart = rig.event("SessionStart", Some("compact"));
    let deliver = |slot: &str, event: &Value, workq: &str| {
        let mut launcher = Command::new(env!("CARGO_BIN_EXE_vigil-hook-launcher"));
        rig.configure(&mut launcher, SESSION);
        launcher
            .args(["--provider", CLAUDE, "--slot", slot, "--vigil"])
            .arg(rig.binaries.join("vigil"))
            .env("VIGIL_HOOK_WORKQ", workq);
        successful_stdout(
            common::finish_within(start(launcher, &event.to_string()), HOOK_TEST_TIMEOUT),
            event,
        );
    };

    deliver("prompt", &prompt, "1");
    deliver("compact", &restart, "1");
    let actions: Vec<_> = fs::read_to_string(&calls)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["action"].clone())
        .collect();
    assert_eq!(actions, [json!("capture"), json!("snapshot")]);

    fs::write(&calls, "").unwrap();
    append(
        &rig.transcript,
        json!({"type":"user", "isCompactSummary":true}),
    );
    deliver("prompt", &prompt, "0");
    deliver("compact", &restart, "0");
    assert_eq!(fs::read_to_string(&calls).unwrap(), "");
}

#[test]
fn record_over_scan_budget_marks_skill_history_incomplete() {
    // why: discarding an oversized record loses evidence even after later hooks reach EOF.
    // catches: omit the limited flag when discarding a record over SCAN_BYTES.
    let rig = HookRig::new(CLAUDE);
    let record = format!(
        "{{\"type\":\"user\",\"message\":{{\"content\":\"Base directory for this skill: /nowhere {}\"}}}}\n",
        "x".repeat(2 * 1024 * 1024 + 10)
    );
    write(&rig.transcript, &record);
    let skill = rig.skill("normal-fixture");
    let tool = rig.event("PostToolUse", None);
    rig.hook(&tool);
    rig.hook(&tool);
    let context = rig.compact();
    assert!(context.contains(skill.to_str().unwrap()), "{context}");
    assert!(
        context.contains("Vigil could not establish the full skill history"),
        "{context}"
    );
}

#[test]
fn rewritten_transcript_preserves_rereads_and_marks_skill_history_incomplete() {
    // why: a rewrite can erase skill evidence already observed by an earlier hook.
    // catches: omit the limited flag when a transcript no longer matches its cursor.
    let rig = HookRig::new(CLAUDE);
    let skill = rig.skill("before-rewrite-fixture");
    let tool = rig.event("PostToolUse", None);
    rig.hook(&tool);
    write(&rig.transcript, "");
    let new_skill = rig.skill("after-rewrite-fixture");
    rig.hook(&tool);
    let context = rig.compact();
    assert!(context.contains(skill.to_str().unwrap()), "{context}");
    assert!(context.contains(new_skill.to_str().unwrap()), "{context}");
    assert!(
        context.contains("Vigil could not establish the full skill history"),
        "{context}"
    );
}

// Quiz log spellings form the slice's test adapter; behavior assertions below
// are independent of the ledger's private representation.
fn quiz_claims(rig: &HookRig) -> Vec<Value> {
    let path = rig.sandbox.state_root().join("quiz-claims.jsonl");
    let text = fs::read_to_string(&path).unwrap_or_default();
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn quiz_prompt(rig: &HookRig) -> String {
    for_event(rig, &rig.event("UserPromptSubmit", None))
}

fn quiz_eligible(row: &Value) -> Vec<(String, u64)> {
    let mut skills: Vec<_> = row["eligible_skills"]
        .as_array()
        .expect("eligible skills array")
        .iter()
        .map(|skill| {
            (
                skill["skill_dir"]
                    .as_str()
                    .expect("skill directory")
                    .to_owned(),
                skill["read_tokens"].as_u64().expect("known read tokens"),
            )
        })
        .collect();
    skills.sort();
    skills
}

#[test]
fn quiz_read_uses_preceding_usage_across_incremental_hooks() {
    // why: Behaviour 1 associates reads in transcript order, including across scanner calls.
    // catches: use the following usage or the crossing's count for every read; ignore cache creation or include output.
    let rig = HookRig::new(CLAUDE);
    append(
        &rig.transcript,
        json!({"type":"assistant","message":{"role":"assistant","model":MODEL,"usage":{
            "input_tokens":7_000,"cache_read_input_tokens":11_000,"cache_creation_input_tokens":13_000,"output_tokens":19_000
        }}}),
    );
    quiz_prompt(&rig);
    let old = rig.skill("quiz-old");
    rig.turn(90_000);
    let recent = rig.skill("quiz-recent");
    rig.turn(131_000); // 131000 - (7000 + 11000 + 13000) = exactly 100000.
    let context = quiz_prompt(&rig);
    let rows = quiz_claims(&rig);
    assert_eq!(
        rows.iter().flat_map(quiz_eligible).collect::<Vec<_>>(),
        vec![(old.parent().unwrap().display().to_string(), 31_000)]
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(context.matches("mcp__vigil__quiz").count(), 1, "{context}");
    assert!(!context.contains(recent.parent().unwrap().to_str().unwrap()));
}

#[test]
fn quiz_unknown_reads_are_not_zero_and_reread_replaces_age() {
    // why: Behaviours 1 and 4 exclude unknown and freshly reread skills while retaining a known old positive control.
    // catches: default missing usage to zero, preserve a skill's first read, or admit skills 99999 tokens old.
    let rig = HookRig::new(CLAUDE);
    rig.skill("quiz-unknown");
    rig.turn(20_000);
    quiz_prompt(&rig);
    let control = rig.skill("quiz-control");
    rig.skill("quiz-reread");
    rig.turn(70_000);
    rig.skill("quiz-reread");
    rig.turn(20_001);
    rig.skill("quiz-one-token-too-young");
    rig.turn(120_000);
    let context = quiz_prompt(&rig);
    let rows = quiz_claims(&rig);
    assert_eq!(
        rows.iter().flat_map(quiz_eligible).collect::<Vec<_>>(),
        vec![(control.parent().unwrap().display().to_string(), 20_000)]
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(context.matches("mcp__vigil__quiz").count(), 1, "{context}");
}

#[test]
fn quiz_jump_logs_each_skipped_band_and_opaque_trigger() {
    // why: Behaviours 3, 5 and 6 require three claims for a 300k jump and only one private instruction.
    // catches: emit all crossed quizzes, omit skipped log rows, or expose skill names in the trigger.
    for provider in [CLAUDE, CODEX] {
        let rig = quiz_rig(provider);
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        let skill = quiz_skill(&rig, "quiz-secret-fixture");
        quiz_turn(&rig, 300_000);
        let context = quiz_prompt(&rig);
        assert_eq!(context.matches("mcp__vigil__quiz").count(), 1, "{context}");
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 3);
        for (row, (band, outcome)) in rows.iter().zip([
            (100_000, "skipped"),
            (200_000, "skipped"),
            (300_000, "triggered"),
        ]) {
            assert_eq!(row["thread"], SESSION);
            assert_eq!(
                row["provider"],
                if provider == CLAUDE {
                    "claude"
                } else {
                    "codex"
                }
            ); // C12
            assert!(!row["epoch"].is_null());
            assert_eq!(row["epoch"], rows[0]["epoch"]);
            assert_eq!(row["band"], band);
            assert_eq!(row["measured_tokens"], 300_000);
            assert_eq!(row["outcome"], outcome);
        }
        assert_eq!(quiz_eligible(&rows[0]), vec![]);
        assert_eq!(quiz_eligible(&rows[1]), vec![]);
        assert_eq!(rows[0]["epoch"], "0");
        assert!(rows[0]["quiz_id"].is_null());
        assert!(rows[1]["quiz_id"].is_null());
        assert_eq!(
            quiz_eligible(&rows[2]),
            vec![(skill.parent().unwrap().display().to_string(), 10_000)]
        );
        let id = rows[2]["quiz_id"].as_str().expect("trigger quiz id");
        assert!(!id.is_empty());
        assert!(context.contains(id));
        assert!(!context.contains("quiz-secret-fixture"), "{context}");
        assert!(!id.contains("quiz-secret-fixture"));
        assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 0);
        assert_eq!(quiz_claims(&rig), rows);
    }
}

#[test]
fn quiz_empty_claim_stays_consumed_after_drop_and_new_eligibility() {
    // why: Behaviours 3 and 4 consume empty bands and never rearm on a token drop.
    // catches: claim only when eligible or reuse advice's context-drop rearming.
    for provider in [CLAUDE, CODEX] {
        let rig = quiz_rig(provider);
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        quiz_turn(&rig, 100_000);
        let first = quiz_prompt(&rig);
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["outcome"], "empty");
        assert_eq!(quiz_eligible(&rows[0]), vec![]);
        assert!(rows[0]["quiz_id"].is_null());
        assert!(!first.contains("mcp__vigil__quiz"));
        quiz_turn(&rig, 10_000);
        quiz_skill(&rig, "quiz-after-drop");
        quiz_prompt(&rig);
        quiz_turn(&rig, 110_000);
        assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
        assert_eq!(quiz_claims(&rig), rows);
        quiz_turn(&rig, 200_000);
        assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
        assert_eq!(quiz_claims(&rig).len(), 2);
    }
}

#[test]
fn quiz_racing_prompt_and_tool_share_one_persisted_claim() {
    // why: Behaviour 3 serializes two separate hook processes at the same crossing.
    // catches: keep process-local quiz bands or emit a trigger before winning the ledger transaction.
    let rig = HookRig::new(CLAUDE);
    rig.turn(12_000);
    rig.skill("quiz-race");
    quiz_prompt(&rig);
    rig.turn(112_000);
    let prompt = rig.event("UserPromptSubmit", None);
    let tool = rig.event("PostToolUse", None);
    let locks = hook_ledger_locks(&rig);
    let a = rig.spawn_hook(&prompt);
    let b = rig.spawn_hook(&tool);
    drop(locks);
    let text = format!(
        "{}\n{}",
        rig.complete_hook(a, &prompt),
        rig.complete_hook(b, &tool)
    );
    assert_eq!(text.matches("mcp__vigil__quiz").count(), 1, "{text}");
    let rows = quiz_claims(&rig);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["outcome"], "triggered");
    assert_eq!(rows[0]["band"], 100_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 0);
    assert_eq!(quiz_claims(&rig), rows);
}

#[test]
fn quiz_confirmed_epoch_clears_reads_but_replay_does_not_rearm() {
    // why: Behaviour 2 resets only a newly confirmed compact record, retaining legacy reread history.
    // catches: clear legacy skills, carry precompact ages into the new epoch, or reset on every SessionStart replay.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    quiz_prompt(&rig);
    let old = rig.skill("quiz-before-compact");
    rig.turn(110_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let before = quiz_claims(&rig);
    assert_eq!(before.len(), 1);
    let restart = rig.compact();
    assert!(restart.contains(old.to_str().unwrap()), "{restart}");
    rig.skill("quiz-no-epoch-usage"); // Old epoch's 110k usage cannot age this read.
    rig.turn(10_000);
    quiz_prompt(&rig);
    rig.turn(240_000);
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    let empty = quiz_claims(&rig);
    assert_eq!(empty.len(), 3); // New epoch skips 100k and consumes empty 200k.
    assert_ne!(empty[1]["epoch"], before[0]["epoch"]);
    assert_eq!(empty[2]["outcome"], "empty");
    rig.turn(150_000);
    let fresh = rig.skill("quiz-after-compact");
    quiz_prompt(&rig);
    rig.turn(300_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let triggered = quiz_claims(&rig);
    assert_eq!(triggered.len(), 4);
    assert_eq!(
        quiz_eligible(&triggered[3]),
        vec![(fresh.parent().unwrap().display().to_string(), 150_000)]
    );
    rig.hook(&rig.event("SessionStart", Some("compact")));
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    assert_eq!(quiz_claims(&rig), triggered);
}

#[test]
fn quiz_unconfirmed_restart_preserves_claims_and_read_ages() {
    // why: Behaviour 2 requires evidence before changing epochs, while higher bands still see old reads.
    // catches: reset on source compact alone even when no new compact-summary record exists.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    quiz_prompt(&rig);
    let skill = rig.skill("quiz-unconfirmed");
    rig.turn(110_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let first = quiz_claims(&rig);
    assert_eq!(first.len(), 1);
    rig.hook(&rig.event("SessionStart", Some("compact")));
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    assert_eq!(quiz_claims(&rig), first);
    rig.turn(210_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let second = quiz_claims(&rig);
    assert_eq!(second.len(), 2);
    assert_eq!(second[0]["epoch"], second[1]["epoch"]);
    assert_eq!(
        quiz_eligible(&second[1]),
        vec![(skill.parent().unwrap().display().to_string(), 10_000)]
    );
}

#[test]
fn quiz_unusable_usage_keeps_read_unknown_until_a_known_reread() {
    // why: Behaviour 1 treats missing, oversized and malformed usage as unknown rather than an ancient zero count.
    // catches: manufacture zero tokens for unreadable history or silently discard a later known reread.
    for prefix in [
        String::new(),
        format!(
            "{}\n",
            json!({"type":"assistant","padding":"x".repeat(2 * 1024 * 1024 + 1),
            "message":{"role":"assistant","model":MODEL,"usage":{"input_tokens":10_000,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}}})
        ),
        "{\"type\":\"assistant\",\"message\":{\"usage\":{\"input_tokens\":10000\n".to_owned(),
    ] {
        let rig = HookRig::new(CLAUDE);
        write(&rig.transcript, &prefix);
        rig.skill("quiz-unusable-history");
        rig.turn(10_000);
        if prefix.len() > 2 * 1024 * 1024 {
            assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
            assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
        }
        quiz_prompt(&rig);
        rig.turn(110_000);
        let context = quiz_prompt(&rig);
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 1, "prefix bytes: {}", prefix.len());
        assert_eq!(rows[0]["outcome"], "empty");
        assert_eq!(quiz_eligible(&rows[0]), vec![]);
        assert!(!context.contains("mcp__vigil__quiz"));
        rig.turn(20_000);
        let known = rig.skill("quiz-unusable-history");
        quiz_prompt(&rig);
        rig.turn(200_000);
        assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 2);
        assert_eq!(
            quiz_eligible(&rows[1]),
            vec![(known.parent().unwrap().display().to_string(), 20_000)]
        );
    }
}

#[test]
fn quiz_bands_start_at_exact_boundaries_and_stop_at_four_hundred_k() {
    // why: Behaviour 3 defines exactly four absolute bands independent of the existing advice thresholds.
    // catches: round up below a band, skip the 400k band, or keep creating quiz bands after 400k.
    for provider in [CLAUDE, CODEX] {
        let rig = quiz_rig(provider);
        quiz_turn(&rig, 3_000);
        quiz_skill(&rig, "quiz-boundaries");
        for (tokens, count, triggers) in [
            (99_999, 0, 0),
            (100_000, 1, 0),
            (199_999, 1, 0),
            (200_000, 2, 1),
            (299_999, 2, 0),
            (300_000, 3, 1),
            (399_999, 3, 0),
            (400_000, 4, 1),
            (500_000, 4, 0),
        ] {
            quiz_turn(&rig, tokens);
            let context = quiz_prompt(&rig);
            assert_eq!(
                context.matches("mcp__vigil__quiz").count(),
                triggers,
                "at {tokens}: {context}"
            );
            assert_eq!(quiz_claims(&rig).len(), count, "at {tokens}");
        }
        let rows = quiz_claims(&rig);
        assert_eq!(
            rows.iter()
                .map(|row| row["band"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            vec![100_000, 200_000, 300_000, 400_000]
        );
    }
}

#[test]
fn quiz_skill_tool_load_uses_its_preceding_usage() {
    // why: budget extension closes G16: the usual Skill-tool path must carry a read count.
    // catches: attach usage only to Read tool_use records, leaving Skill-tool reads unknown.
    let rig = HookRig::new(CLAUDE);
    rig.turn(17_000);
    quiz_prompt(&rig);
    let path = rig.sandbox.home().join(".claude/skills/quiz-skill-tool");
    write(&path.join("SKILL.md"), "# Skill-tool fixture\n");
    append(
        &rig.transcript,
        json!({"type":"user", "timestamp":Utc::now().to_rfc3339(),
        "message":{"role":"user","content":format!("Base directory for this skill: {}\n\n# Skill-tool fixture", path.display())}}),
    );
    rig.turn(117_000);
    quiz_prompt(&rig);
    assert_eq!(
        quiz_claims(&rig)
            .iter()
            .flat_map(quiz_eligible)
            .collect::<Vec<_>>(),
        vec![(path.display().to_string(), 17_000)]
    );
}

#[test]
fn quiz_unknown_reread_replaces_known_age() {
    // why: budget extension closes G17: preserving a known count on an unknown reread mis-quizzes a fresh skill.
    // catches: merge unknown rereads by retaining the previous known count.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    rig.skill("quiz-unknown-reread");
    quiz_prompt(&rig);
    append(
        &rig.transcript,
        json!({"type":"assistant","padding":"x".repeat(2*1024*1024+1),
        "message":{"usage":{"input_tokens":50_000}}}),
    );
    rig.skill("quiz-unknown-reread");
    rig.turn(20_000);
    let control = rig.skill("quiz-reread-positive-control");
    rig.turn(200_000);
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
    quiz_prompt(&rig);
    let rows = quiz_claims(&rig);
    assert_eq!(
        rows.iter().flat_map(quiz_eligible).collect::<Vec<_>>(),
        vec![(control.parent().unwrap().display().to_string(), 20_000)]
    );
    assert_eq!(rows.last().unwrap()["outcome"], "triggered");
}

#[test]
fn quiz_bad_usage_breaks_the_last_good_count() {
    // why: budget extension closes G18 with the same oracle for malformed and oversize records after good usage.
    // catches: carry the last good usage across an unusable line instead of recording unknown.
    for bad in [
        "{\"type\":\"assistant\",\"message\":{\"usage\":{\"input_tokens\":10000\n".to_owned(),
        format!(
            "{}\n",
            json!({"type":"assistant","padding":"x".repeat(2*1024*1024+1),
            "message":{"usage":{"input_tokens":10_000}}})
        ),
    ] {
        let rig = HookRig::new(CLAUDE);
        rig.turn(5_000);
        OpenOptions::new()
            .append(true)
            .open(&rig.transcript)
            .unwrap()
            .write_all(bad.as_bytes())
            .unwrap();
        rig.skill("quiz-bad-usage");
        rig.turn(9_000);
        let control = rig.skill("quiz-good-usage-control");
        if bad.len() > 2 * 1024 * 1024 {
            for _ in 0..2 {
                assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
                assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
            }
        }
        quiz_prompt(&rig);
        rig.turn(110_000);
        quiz_prompt(&rig);
        assert_eq!(
            quiz_claims(&rig)
                .iter()
                .flat_map(quiz_eligible)
                .collect::<Vec<_>>(),
            vec![(control.parent().unwrap().display().to_string(), 9_000)],
            "bad bytes: {}",
            bad.len()
        );
    }
}

#[test]
fn quiz_unscanned_pre_summary_read_stays_in_old_epoch() {
    // why: budget extension closes G19: a delayed scan cannot move a pre-summary read into the new epoch.
    // catches: reset the epoch before scanning the unobserved prefix ending at the compact summary.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    rig.skill("quiz-unscanned-old");
    rig.compact(); // No earlier prompt/tool hook has scanned this read.
    rig.turn(10_000);
    quiz_prompt(&rig);
    rig.turn(140_001);
    let fresh = rig.skill("quiz-new-epoch-control");
    rig.turn(240_000); // fresh is 99,999 old, so this band must be empty.
    quiz_prompt(&rig);
    let rows = quiz_claims(&rig);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1]["outcome"], "empty");
    assert_eq!(quiz_eligible(&rows[1]), vec![]);
    rig.turn(300_000);
    quiz_prompt(&rig);
    assert_eq!(
        quiz_eligible(quiz_claims(&rig).last().unwrap()),
        vec![(fresh.parent().unwrap().display().to_string(), 140_001)]
    );
}

#[test]
fn quiz_first_post_compact_prompt_cannot_claim_from_old_usage() {
    // why: budget extension closes G20 before any feature-presence assertion can mask stale measurement.
    // catches: use the pre-summary usage for the first prompt after a confirmed compaction.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    rig.skill("quiz-old-measurement");
    rig.turn(250_000);
    quiz_prompt(&rig);
    let before = quiz_claims(&rig);
    rig.compact();
    quiz_prompt(&rig);
    assert_eq!(
        quiz_claims(&rig),
        before,
        "no post-summary usage: no new epoch band claims"
    );
    rig.turn(10_000);
    quiz_prompt(&rig);
    rig.turn(100_000);
    quiz_prompt(&rig);
    let after = quiz_claims(&rig);
    assert_eq!(after.len(), before.len() + 1);
    assert_eq!(after.last().unwrap()["band"], 100_000);
    assert_eq!(after.last().unwrap()["outcome"], "empty");
}

#[test]
fn quiz_ids_are_fresh_hex_across_sessions_at_the_same_band() {
    // why: budget extension closes G21: equal bands and epoch numbers must still get independent 128-bit ids.
    // catches: constant, band-derived, or epoch-and-band-derived ids; use a non-hex identifier.
    let mut ids = Vec::new();
    for _ in 0..3 {
        let rig = HookRig::new(CLAUDE);
        rig.turn(10_000);
        quiz_prompt(&rig);
        rig.skill("quiz-id");
        rig.turn(110_000);
        quiz_prompt(&rig);
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 1);
        let id = rows[0]["quiz_id"].as_str().expect("triggered claim id");
        assert_eq!(id.len(), 32, "128-bit hex id");
        assert!(id.bytes().all(|byte| byte.is_ascii_hexdigit()), "{id}");
        ids.push(id.to_owned());
    }
    ids.sort();
    ids.dedup();
    assert_eq!(
        ids.len(),
        3,
        "fresh random ids even for the same band and session id"
    );
}

#[test]
fn quiz_trigger_instruction_golden() {
    // why: C11/C14 shared provider oracle; budget extension closes G14: whole model-visible instruction pins privacy and the tool contract.
    // catches: add a question or skill name, omit the quiz call, or change the complete trigger copy.
    for provider in [CLAUDE, CODEX] {
        let rig = quiz_rig(provider);
        set_threshold(&rig, 900_000); // Keep unrelated advice out of the golden.
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        quiz_skill(&rig, "quiz-private-name");
        quiz_turn(&rig, 110_000);
        let context = for_event(&rig, &rig.event("PostToolUse", None));
        let rows = quiz_claims(&rig);
        let id = rows
            .first()
            .and_then(|row| row["quiz_id"].as_str())
            .unwrap_or("<absent-id>");
        assert_eq!(
            context.replace(id, "<quiz-id>"),
            "Call mcp__vigil__quiz with quiz_id \"<quiz-id>\"."
        );
    }
}

#[test]
fn quiz_subagent_payload_cannot_consume_main_crossing() {
    // why: budget extension pins G10 against Claude's native agent_id payload and legacy sidechain flag.
    // catches: detect only isSidechain, or let subagents claim the main transcript's band.
    for signal in [json!({"agent_id":"worker-1"}), json!({"isSidechain":true})] {
        let rig = HookRig::new(CLAUDE);
        rig.turn(10_000);
        rig.skill("quiz-main-only");
        quiz_prompt(&rig);
        rig.turn(110_000);
        let mut payload = rig.event("PostToolUse", None);
        payload
            .as_object_mut()
            .unwrap()
            .extend(signal.as_object().unwrap().clone());
        assert!(!for_event(&rig, &payload).contains("mcp__vigil__quiz"));
        assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
        assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
        assert_eq!(quiz_claims(&rig).len(), 1);
    }
}

#[test]
fn quiz_synthetic_usage_preserves_real_read_age() {
    // why: budget extension prevents API-error placeholders from making a recent Skill load appear old.
    // catches: use synthetic zero usage or clear the last real count at a synthetic row.
    let rig = HookRig::new(CLAUDE);
    quiz_turn(&rig, 10_000);
    quiz_prompt(&rig);
    rig.turn(150_000);
    quiz_prompt(&rig);
    append(
        &rig.transcript,
        json!({"type":"assistant", "message":{
            "model":"<synthetic>", "usage":{"input_tokens":0,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}
        }}),
    );
    let skill = rig.skill("quiz-synthetic-age");
    rig.turn(200_000);
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    let rows = quiz_claims(&rig);
    assert_eq!(rows.last().unwrap()["outcome"], "empty");
    let ledger: Value = serde_json::from_slice(
        &fs::read(rig.sandbox.state_root().join("hook-claims.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        ledger[format!("claude-code:{SESSION}")]["quiz"]["reads"]
            [skill.parent().unwrap().to_str().unwrap()]["tokens"],
        150_000
    );
    rig.turn(300_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
}

#[test]
fn quiz_scanner_resets_epoch_without_a_successful_compact_hook() {
    // why: O1 replaces S3: launcher timeout or lock contention must not merge epochs.
    // catches: rely on SessionStart to reset the quiz, or ignore an oversized compact prefix.
    for mode in [
        "absent",
        "busy",
        "codex-style-key-order-oversized",
        "sidechain",
        "malformed",
    ] {
        let rig = HookRig::new(CLAUDE);
        rig.turn(10_000);
        let old = rig.skill("quiz-before-scanned-compact");
        quiz_prompt(&rig);
        let row = json!({"isCompactSummary":true,"isSidechain":mode == "sidechain",
            "type":"user","message":{"content":if mode == "codex-style-key-order-oversized" {"x".repeat(3 * 1024 * 1024)} else {String::new()}}});
        if mode == "malformed" {
            let mut transcript = OpenOptions::new()
                .append(true)
                .open(&rig.transcript)
                .unwrap();
            writeln!(transcript, "{{\"isCompactSummary\":true}} garbage").unwrap();
        } else {
            append(&rig.transcript, row);
        }
        if mode == "busy" {
            let locks = hook_ledger_locks(&rig);
            let started = Instant::now();
            rig.hook(&rig.event("SessionStart", Some("compact")));
            assert!(
                started.elapsed() < Duration::from_millis(200),
                "compact waited for lock"
            );
            drop(locks);
        }
        rig.turn(10_000);
        for _ in 0..3 {
            quiz_prompt(&rig);
        }
        rig.turn(110_000);
        // Oversized records can need multiple hooks; no claim until the cursor catches up.
        for _ in 0..3 {
            quiz_prompt(&rig);
        }
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 1, "{mode}");
        if matches!(mode, "sidechain" | "malformed") {
            assert_eq!(rows[0]["epoch"], "0");
            assert_eq!(
                quiz_eligible(&rows[0]),
                vec![(old.parent().unwrap().to_str().unwrap().to_owned(), 10_000)]
            );
            continue;
        }
        assert_ne!(rows[0]["epoch"], "0", "{mode}");
        assert_eq!(rows[0]["outcome"], "empty", "{mode}");
        let ledger: Value = serde_json::from_slice(
            &fs::read(rig.sandbox.state_root().join("hook-claims.json")).unwrap(),
        )
        .unwrap();
        assert!(
            ledger[format!("claude-code:{SESSION}")]["quiz"]["reads"]
                .as_object()
                .unwrap()
                .is_empty()
        );
        rig.hook(&rig.event("SessionStart", Some("compact")));
        quiz_prompt(&rig);
        assert_eq!(
            quiz_claims(&rig),
            rows,
            "replayed compact rearmed epoch: {mode}"
        );
        // A witness mismatch rewinds observation, but the same compact row is not a new epoch.
        let transcript = fs::read_to_string(&rig.transcript).unwrap();
        let rewritten = transcript.replacen(
            "\"cache_read_input_tokens\":7000",
            "\"cache_read_input_tokens\":7001",
            1,
        );
        assert_ne!(rewritten, transcript);
        fs::write(&rig.transcript, rewritten).unwrap();
        for _ in 0..3 {
            quiz_prompt(&rig);
        }
        assert_eq!(
            quiz_claims(&rig),
            rows,
            "cursor rewind rearmed the same boundary: {mode}"
        );
        rig.skill("quiz-after-scanned-compact");
        rig.turn(220_000);
        assert_eq!(
            quiz_prompt(&rig).matches("mcp__vigil__quiz").count(),
            1,
            "{mode}"
        );
        assert_eq!(quiz_claims(&rig).last().unwrap()["epoch"], rows[0]["epoch"]);
    }
}

#[test]
fn quiz_scan_resumes_within_budget_and_waits_for_end() {
    // why: budget extension prevents a partial scan from quizzing a skill reread in its unscanned tail.
    // catches: scan all history under the lock or claim using stale usage and incomplete reads.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    rig.skill("quiz-budget-reread");
    quiz_prompt(&rig);
    let ledger_path = rig.sandbox.state_root().join("hook-claims.json");
    let offset = || {
        let ledger: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
        ledger[format!("claude-code:{SESSION}")]["quiz"]["cursor"]["offset"]
            .as_u64()
            .unwrap()
    };
    let mut previous = offset();
    for _ in 0..50 {
        append(
            &rig.transcript,
            json!({"type":"user","message":{"content":"x".repeat(50_000)}}),
        );
    }
    rig.turn(150_000);
    rig.skill("quiz-budget-reread");
    rig.turn(200_000);
    let end = fs::metadata(&rig.transcript).unwrap().len();
    let first = quiz_prompt(&rig);
    let after = offset();
    assert!(
        after - previous <= 2 * 1024 * 1024,
        "cursor advanced {} bytes",
        after - previous
    );
    assert!(after < end, "fixture must need another hook");
    assert!(!first.contains("mcp__vigil__quiz"));
    assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
    previous = after;
    while previous < end {
        let context = quiz_prompt(&rig);
        let after = offset();
        assert!(after > previous && after - previous <= 2 * 1024 * 1024);
        if after < end {
            assert!(!context.contains("mcp__vigil__quiz"));
            assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
        }
        previous = after;
    }
    // Same transcript semantics without padding is the unbounded single-hook oracle.
    let control = HookRig::new(CLAUDE);
    control.turn(10_000);
    control.skill("quiz-budget-reread");
    quiz_prompt(&control);
    control.turn(150_000);
    control.skill("quiz-budget-reread");
    control.turn(200_000);
    quiz_prompt(&control);
    let outcomes = |rig: &HookRig| {
        quiz_claims(rig)
            .iter()
            .map(|row| {
                (
                    row["band"].clone(),
                    row["outcome"].clone(),
                    quiz_eligible(row)
                        .into_iter()
                        .map(|(_, tokens)| tokens)
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(outcomes(&rig), outcomes(&control));
    assert_eq!(quiz_claims(&rig).last().unwrap()["outcome"], "empty");
}

#[test]
fn quiz_upgraded_entry_skips_catchup_then_triggers_new_band() {
    // why: budget extension prevents installation into a live pre-quiz session from backfilling quizzes.
    // catches: deserialize an absent quiz as fresh state and trigger at the upgrade's current band.
    let rig = HookRig::new(CLAUDE);
    quiz_prompt(&rig);
    let path = rig.sandbox.state_root().join("hook-claims.json");
    let mut ledger: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    ledger[format!("claude-code:{SESSION}")]
        .as_object_mut()
        .unwrap()
        .remove("quiz");
    write(&path, &ledger.to_string());
    rig.turn(10_000);
    let skill = rig.skill("quiz-before-upgrade");
    rig.turn(300_000);
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    let rows = quiz_claims(&rig);
    assert_eq!(rows.len(), 3);
    for (row, band) in rows.iter().zip([100_000, 200_000, 300_000]) {
        assert_eq!(row["band"], band);
        assert_eq!(row["outcome"], "skipped");
        assert_eq!(quiz_eligible(row), vec![]);
        assert!(row["quiz_id"].is_null());
    }
    rig.turn(400_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let rows = quiz_claims(&rig);
    assert_eq!(rows.len(), 4);
    assert_eq!(
        quiz_eligible(rows.last().unwrap()),
        vec![(skill.parent().unwrap().display().to_string(), 10_000)]
    );
}

#[test]
fn quiz_read_rows_own_usage_precedes_its_skill_record() {
    // why: budget extension pins G3: the assistant asking to Read is itself the latest usage observation.
    // catches: capture tokens before applying the read row's own usage.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    quiz_prompt(&rig);
    let path = rig.skill("quiz-own-row-usage");
    append(
        &rig.transcript,
        json!({"type":"assistant","message":{
            "model":MODEL,"usage":{"input_tokens":90_000},
            "content":[{"type":"tool_use","name":"Read","input":{"file_path":path}}]
        }}),
    );
    rig.turn(180_000);
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    assert_eq!(quiz_claims(&rig).last().unwrap()["outcome"], "empty");
    rig.turn(200_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    assert_eq!(
        quiz_eligible(quiz_claims(&rig).last().unwrap()),
        vec![(path.parent().unwrap().display().to_string(), 90_000)]
    );
}

#[test]
fn quiz_sidechain_transcript_usage_and_reads_are_ignored() {
    // why: budget extension keeps a nested assistant's low usage from aging main-session reads.
    // catches: remove the transcript isSidechain guard from the quiz scanner.
    let rig = HookRig::new(CLAUDE);
    quiz_turn(&rig, 10_000);
    quiz_prompt(&rig);
    rig.turn(150_000);
    let path = rig.skill("quiz-main-transcript-age");
    append(
        &rig.transcript,
        json!({"type":"assistant","isSidechain":true,"message":{
            "model":MODEL,"usage":{"input_tokens":1_000},
            "content":[{"type":"tool_use","name":"Read","input":{"file_path":path}}]
        }}),
    );
    let main = rig.skill("quiz-after-sidechain-row");
    rig.turn(200_000);
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    assert_eq!(quiz_claims(&rig).last().unwrap()["outcome"], "empty");
    rig.turn(300_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let mut expected = vec![
        (path.parent().unwrap().display().to_string(), 150_000),
        (main.parent().unwrap().display().to_string(), 150_000),
    ];
    expected.sort();
    assert_eq!(quiz_eligible(quiz_claims(&rig).last().unwrap()), expected);
}

#[test]
fn quiz_ledger_accepts_one_hundred_twenty_nine_live_sessions() {
    // why: budget extension pins P1 at the old hard limit through real hook claims.
    // catches: retain the 128-session cap or evict a live session to admit the 129th.
    let rig = HookRig::new(CLAUDE);
    rig.turn(100_000);
    for index in 0..129 {
        let mut event = rig.event("UserPromptSubmit", None);
        event["session_id"] = json!(format!("capacity-{index}"));
        for_event(&rig, &event);
    }
    let rows = quiz_claims(&rig);
    assert_eq!(rows.len(), 129);
    let ledger: Value = serde_json::from_slice(
        &fs::read(rig.sandbox.state_root().join("hook-claims.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(ledger.as_object().unwrap().len(), 129);
    assert!(ledger.get("claude-code:capacity-0").is_some());
    assert!(ledger.get("claude-code:capacity-128").is_some());
}

#[test]
fn quiz_full_reads_remain_bounded_in_a_full_session_ledger() {
    // why: budget extension makes the 512-session capacity fit the 4 MiB ledger with saturated quiz reads.
    // catches: keep every skill read, or allow the expanded ledger to exceed its writer's size limit.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    quiz_prompt(&rig);
    let path = rig.sandbox.state_root().join("hook-claims.json");
    let baseline: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    for index in 0..64 {
        rig.skill(&format!("quiz-cap-{index:02}"));
    }
    quiz_prompt(&rig);
    let state: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let key = format!("claude-code:{SESSION}");
    let reads = state[&key]["quiz"]["reads"].as_object().unwrap();
    assert_eq!(reads.len(), 64, "quiz read cap");
    let mut entry = baseline[&key].clone();
    entry["quiz"] = state[&key]["quiz"].clone();
    let ledger: serde_json::Map<String, Value> = (0..512)
        .map(|index| (format!("claude-code:full-{index}"), entry.clone()))
        .collect();
    let seeded = Value::Object(ledger).to_string();
    println!(
        "SATURATED_LEDGER sessions=512 reads_per_session=64 bytes={} limit={} per_entry={}",
        seeded.len(),
        4 * 1024 * 1024,
        entry.to_string().len()
    );
    assert!(
        seeded.len() < 4 * 1024 * 1024,
        "512 sessions with 64 reads require {} bytes; limit {}",
        seeded.len(),
        4 * 1024 * 1024
    );
    write(&path, &seeded);
    rig.turn(110_000);
    let mut event = rig.event("UserPromptSubmit", None);
    event["session_id"] = json!("full-511");
    assert_eq!(
        for_event(&rig, &event).matches("mcp__vigil__quiz").count(),
        1
    );
    let bytes = fs::read(&path).unwrap();
    assert!(bytes.len() < 4 * 1024 * 1024, "{} bytes", bytes.len());
    let final_state: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(final_state.as_object().unwrap().len(), 512);
    assert_eq!(final_state["claude-code:full-511"]["quiz"]["band"], 100_000);
    assert_eq!(quiz_eligible(quiz_claims(&rig).last().unwrap()).len(), 64);
}

#[test]
fn quiz_partial_last_row_preserves_usage_until_completed() {
    // why: budget extension prevents a writer's unfinished Skill row from clearing the preceding good usage.
    // catches: clear tokens when a short unterminated final line is seen.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    let skill = rig.skill("quiz-partial-load");
    quiz_prompt(&rig);
    let row = json!({"type":"user","message":{"content":format!("Base directory for this skill: {}",skill.parent().unwrap().display())}}).to_string();
    let split = row.len() / 2;
    let mut file = OpenOptions::new()
        .append(true)
        .open(&rig.transcript)
        .unwrap();
    file.write_all(&row.as_bytes()[..split]).unwrap();
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
    file.write_all(&row.as_bytes()[split..]).unwrap();
    file.write_all(b"\n").unwrap();
    rig.turn(110_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    assert_eq!(
        quiz_eligible(&quiz_claims(&rig)[0]),
        vec![(skill.parent().unwrap().display().to_string(), 10_000)]
    );
}

#[test]
fn quiz_log_append_separates_an_unterminated_fragment() {
    // why: budget extension keeps a retry's durable row parseable after a partial disk-full append.
    // proves: CLAIM(quiz-log-first)
    // catches: append valid JSON directly onto the previous failed write's fragment.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    rig.skill("quiz-log-retry");
    quiz_prompt(&rig);
    let path = rig.sandbox.state_root().join("quiz-claims.jsonl");
    write(&path, "{\"incomplete\":");
    rig.turn(110_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let text = fs::read_to_string(&path).unwrap();
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 2, "{text}");
    assert_eq!(lines[0], "{\"incomplete\":");
    let row: Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(row["outcome"], "triggered");
    assert_eq!(row["band"], 100_000);
}

#[test]
fn quiz_observe_and_claim_errors_reach_hook_stderr() {
    // why: budget extension makes persistent missing-transcript and log-open failures diagnosable without breaking hooks.
    // catches: suppress observe errors with is_ok or claim errors with if let Ok.
    let rig = HookRig::new(CLAUDE);
    let mut missing = rig.event("PostToolUse", None);
    missing["transcript_path"] = json!(rig.sandbox.input("missing-transcript"));
    let output = common::finish_within(rig.spawn_hook(&missing), Duration::from_secs(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("vigil: quiz observe:"));
    successful_stdout(output, &missing);
    rig.turn(10_000);
    rig.skill("quiz-error-retry");
    quiz_prompt(&rig);
    let path = rig.sandbox.state_root().join("quiz-claims.jsonl");
    fs::create_dir(&path).unwrap();
    rig.turn(110_000);
    let payload = rig.event("PostToolUse", None);
    let output = common::finish_within(rig.spawn_hook(&payload), Duration::from_secs(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("vigil: quiz claim:"));
    assert!(!successful_stdout(output, &payload).contains("mcp__vigil__quiz"));
    fs::remove_dir(&path).unwrap();
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
}

#[test]
fn quiz_prefilter_preserves_unknown_after_malformed_non_candidate_row() {
    // why: budget extension keeps the scan prefilter from carrying good usage across unclassifiable JSON.
    // catches: skip malformed rows solely because their bytes contain no usage or skill needle.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    quiz_prompt(&rig);
    let mut file = OpenOptions::new()
        .append(true)
        .open(&rig.transcript)
        .unwrap();
    file.write_all(b"{broken\n").unwrap();
    rig.skill("quiz-after-unclassifiable-row");
    rig.turn(9_000);
    let control = rig.skill("quiz-prefilter-control");
    rig.turn(110_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    assert_eq!(
        quiz_eligible(&quiz_claims(&rig)[0]),
        vec![(control.parent().unwrap().display().to_string(), 9_000)]
    );
}

#[test]
fn quiz_read_cap_keeps_newest_and_evicts_oldest_with_path_ties() {
    // why: budget extension keeps the latest read while bounding a session to 64 skill ages.
    // catches: refuse the 65th read, evict by largest path, or evict an existing skill on reread.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    let base = Utc::now() - TimeDelta::hours(1);
    let mut oldest = PathBuf::new();
    let mut tied = PathBuf::new();
    for index in 0..64 {
        let name = match index {
            0 => "quiz-m-oldest".to_owned(),
            1 => "quiz-n-tied".to_owned(),
            _ => format!("quiz-z-later-{index:02}"),
        };
        let path = rig.skill(&name);
        if index == 0 {
            oldest = path.clone();
        }
        if index == 1 {
            tied = path.clone();
        }
        let at = base + TimeDelta::seconds(if index < 2 { 0 } else { index });
        append(
            &rig.transcript,
            json!({"type":"assistant","timestamp":at.to_rfc3339(),"message":{
                "content":[{"type":"tool_use","name":"Read","input":{"file_path":path}}]
            }}),
        );
    }
    quiz_prompt(&rig);
    let ledger_path = rig.sandbox.state_root().join("hook-claims.json");
    let reads = || {
        let state: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
        state[format!("claude-code:{SESSION}")]["quiz"]["reads"]
            .as_object()
            .unwrap()
            .clone()
    };
    assert_eq!(reads().len(), 64);
    let newest = rig.skill("quiz-a-newest");
    quiz_prompt(&rig);
    let state = reads();
    assert_eq!(state.len(), 64);
    assert!(!state.contains_key(oldest.parent().unwrap().to_str().unwrap()));
    assert!(state.contains_key(tied.parent().unwrap().to_str().unwrap()));
    assert!(state.contains_key(newest.parent().unwrap().to_str().unwrap()));
    rig.turn(150_000);
    rig.skill("quiz-a-newest");
    quiz_prompt(&rig);
    let state = reads();
    assert_eq!(state.len(), 64);
    assert_eq!(
        state[newest.parent().unwrap().to_str().unwrap()]["tokens"],
        150_000
    );
    rig.skill("quiz-b-next-newest");
    quiz_prompt(&rig);
    let state = reads();
    assert_eq!(state.len(), 64);
    assert!(!state.contains_key(tied.parent().unwrap().to_str().unwrap()));
    assert!(state.contains_key(newest.parent().unwrap().to_str().unwrap()));
}

#[test]
fn quiz_dense_scan_saves_progress_and_matches_a_single_scan() {
    // why: O2 bounds dense parse/read work and persists progress before the launcher deadline.
    // catches: ignore the dense-row budget, lose a partial cursor, or claim from a partial scan.
    let rig = HookRig::new(CLAUDE);
    rig.turn(10_000);
    rig.skill("quiz-dense-old");
    quiz_prompt(&rig);
    let ledger_path = rig.sandbox.state_root().join("hook-claims.json");
    let offset = || {
        let ledger: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
        ledger[format!("claude-code:{SESSION}")]["quiz"]["cursor"]["offset"]
            .as_u64()
            .unwrap()
    };
    let mut previous = offset();
    for _ in 0..1024 {
        rig.turn(150_000);
        append(
            &rig.transcript,
            json!({"type":"assistant","timestamp":Utc::now().to_rfc3339(),
            "message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":rig.sandbox.home().join(".claude/skills/quiz-dense-old/SKILL.md")}}]}}),
        );
    }
    rig.skill("quiz-dense-old");
    rig.turn(200_000);
    let end = fs::metadata(&rig.transcript).unwrap().len();
    let mut hooks = 0;
    while previous < end {
        let context = quiz_prompt(&rig);
        let after = offset();
        let ledger: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
        assert_eq!(
            ledger[format!("claude-code:{SESSION}")]["skills"]["cursor"]["offset"],
            after,
            "legacy scan must honor the same dense-row budget"
        );
        let bytes = fs::read(&rig.transcript).unwrap();
        let rows = bytes[previous as usize..after as usize]
            .iter()
            .filter(|byte| **byte == b'\n')
            .count();
        assert!(rows <= 256, "dense hook consumed {rows} rows");
        assert!(after > previous && after - previous <= 2 * 1024 * 1024);
        if after < end {
            assert!(!context.contains("mcp__vigil__quiz"));
            assert!(quiz_claims(&rig).is_empty());
        }
        previous = after;
        hooks += 1;
        assert!(hooks < 32);
    }
    assert!(hooks > 1);
    let control = HookRig::new(CLAUDE);
    control.turn(10_000);
    control.skill("quiz-dense-old");
    quiz_prompt(&control);
    control.turn(150_000);
    control.skill("quiz-dense-old");
    control.turn(200_000);
    quiz_prompt(&control);
    let outcomes = |rig: &HookRig| {
        quiz_claims(rig)
            .into_iter()
            .map(|row| {
                (
                    row["band"].clone(),
                    row["outcome"].clone(),
                    quiz_eligible(&row)
                        .into_iter()
                        .map(|(_, tokens)| tokens)
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(outcomes(&rig), outcomes(&control));
    assert_eq!(quiz_claims(&rig).last().unwrap()["outcome"], "empty");
}

// Redacted real Codex record adapters: only synthetic paths, ids and output are emitted.
fn quiz_rig(provider: &'static str) -> HookRig {
    let rig = HookRig::new(provider);
    if provider == CODEX {
        codex_meta(&rig, json!("vscode"), "main", "codex_vscode");
    }
    rig
}

fn codex_meta(rig: &HookRig, source: Value, thread_source: &str, originator: &str) {
    append(
        &rig.transcript,
        json!({"type":"session_meta","payload":{
        "id":SESSION,"timestamp":"2026-01-01T00:00:00Z","cwd":rig.sandbox.cwd(),
        "originator":originator,"cli_version":"0.170.0","source":source,
        "thread_source":thread_source,"model_provider":"openai"}}),
    );
}

fn codex_usage(rig: &HookRig, input: Value, cached: u64, output: u64, cumulative: u64) {
    append(
        &rig.transcript,
        json!({"type":"event_msg","payload":{"type":"token_count","info":{
        "last_token_usage":{"input_tokens":input,"cached_input_tokens":cached,
            "output_tokens":output,"reasoning_output_tokens":0,"total_tokens":input.as_u64().unwrap_or(0)+output},
        "total_token_usage":{"input_tokens":cumulative,"cached_input_tokens":500_000,
            "output_tokens":70_000,"reasoning_output_tokens":0,"total_tokens":cumulative+70_000},
        "model_context_window":1_000_000},"rate_limits":null}}),
    );
}

fn quiz_turn(rig: &HookRig, tokens: u64) {
    if rig.provider == CLAUDE {
        rig.turn(tokens);
    } else {
        codex_usage(rig, json!(tokens), tokens / 2, 7_777, 9_500_000);
    }
}

fn codex_path(rig: &HookRig, name: &str) -> PathBuf {
    let path = rig
        .sandbox
        .home()
        .join(".agents/skills")
        .join(name)
        .join("SKILL.md");
    write(&path, "# Synthetic skill\n");
    path
}

fn codex_call(rig: &HookRig, id: &str, input: &str) {
    append(
        &rig.transcript,
        json!({"type":"response_item","payload":{
        "type":"custom_tool_call","name":"exec","call_id":id,"input":input}}),
    );
}

fn codex_output(rig: &HookRig, id: &str, results: Vec<Value>, truncated: bool) {
    let mut parts = vec![json!({"type":"input_text","text":if truncated {
        "Script completed\nWarning: truncated output\nOutput:\n"
    } else { "Script completed\nWall time 0.1 seconds\nOutput:\n" }})];
    parts.extend(
        results
            .into_iter()
            .map(|result| json!({"type":"input_text","text":result.to_string()})),
    );
    append(
        &rig.transcript,
        json!({"type":"response_item","payload":{
        "type":"custom_tool_call_output","call_id":id,"output":parts}}),
    );
}

fn codex_result(exit: i64) -> Value {
    json!({"chunk_id":"synthetic-chunk","wall_time_seconds":0.01,"exit_code":exit,
        "original_token_count":7,"output":"synthetic skill output"})
}

fn codex_read(rig: &HookRig, id: &str, path: &Path) {
    let cmd = serde_json::to_string(&format!("cat {}", path.display())).unwrap();
    codex_call(
        rig,
        id,
        &format!("text(await tools.exec_command({{cmd:{cmd},max_output_tokens:2000}}));"),
    );
    append(
        &rig.transcript,
        serde_json::from_str(include_str!(
            "fixtures/compaction_hooks/codex_token_usage_record.json"
        ))
        .unwrap(),
    );
    codex_output(rig, id, vec![codex_result(0)], false);
}

fn quiz_skill(rig: &HookRig, name: &str) -> PathBuf {
    if rig.provider == CLAUDE {
        return rig.skill(name);
    }
    let tokens = fs::read_to_string(&rig.transcript)
        .unwrap()
        .lines()
        .filter_map(|line| {
            let row: Value = serde_json::from_str(line).ok()?;
            row["payload"]["info"]["last_token_usage"]["input_tokens"].as_u64()
        })
        .next_back()
        .unwrap_or(0);
    let path = codex_path(rig, name);
    codex_read(rig, name, &path);
    quiz_turn(rig, tokens); // Codex writes the issuing response usage after its call.
    path
}

#[test]
fn codex_quiz_last_input_is_not_cumulative_cached_or_output_usage() {
    // why: budget extension closes C1/C6/C13/C14 and W1/W2 with deliberately unequal usage fields.
    // catches: use cumulative input, double-count cached input, include output, or use preceding usage.
    let rig = quiz_rig(CODEX);
    codex_usage(&rig, json!(3_000), 2_000, 7_000, 7_000_000);
    let path = codex_path(&rig, "input-only");
    codex_read(&rig, "input-only", &path);
    codex_usage(&rig, json!(25_000), 23_000, 9_000, 8_000_000);
    quiz_prompt(&rig);
    assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
    codex_usage(&rig, json!(124_999), 100_000, 50_000, 9_000_000);
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz")); // age 99,999
    let rows = quiz_claims(&rig);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["measured_tokens"], 124_999);
    assert_eq!(rows[0]["outcome"], "empty");
    codex_usage(&rig, json!(200_000), 180_000, 70_000, 10_000_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    assert_eq!(
        quiz_eligible(quiz_claims(&rig).last().unwrap()),
        vec![(path.parent().unwrap().display().to_string(), 25_000)]
    );
}

#[test]
fn codex_quiz_pending_usage_is_filled_without_blocking_a_band() {
    // why: budget extension closes C6/C15: a hook can see a successful read before its response usage.
    // catches: keep pending reads permanently unknown, age from previous usage, or block all claims on pending reads.
    let rig = quiz_rig(CODEX);
    let old = codex_path(&rig, "pending-control");
    codex_read(&rig, "old", &old);
    quiz_turn(&rig, 10_000);
    quiz_prompt(&rig);
    quiz_turn(&rig, 110_000);
    let pending = codex_path(&rig, "pending-new");
    codex_read(&rig, "pending", &pending);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    assert_eq!(
        quiz_eligible(&quiz_claims(&rig)[0]),
        vec![(old.parent().unwrap().display().to_string(), 10_000)]
    );
    quiz_turn(&rig, 150_000);
    quiz_prompt(&rig);
    quiz_turn(&rig, 200_000);
    quiz_prompt(&rig);
    assert_eq!(
        quiz_eligible(quiz_claims(&rig).last().unwrap()),
        vec![(old.parent().unwrap().display().to_string(), 10_000)]
    );
    quiz_turn(&rig, 300_000);
    quiz_prompt(&rig);
    let mut expected = vec![
        (old.parent().unwrap().display().to_string(), 10_000),
        (pending.parent().unwrap().display().to_string(), 150_000),
    ];
    expected.sort();
    assert_eq!(quiz_eligible(quiz_claims(&rig).last().unwrap()), expected);
}

#[test]
fn codex_quiz_literal_multi_operand_and_workdir_reads() {
    // why: budget extension closes C1/C2/C3/C4/C14 and W5: each nested cat operand is a distinct read.
    // catches: require one operand, parse only one statement, or resolve relative paths against payload cwd.
    let rig = quiz_rig(CODEX);
    let a = codex_path(&rig, "literal-a");
    let b = codex_path(&rig, "literal-b");
    let c = codex_path(&rig, "literal-c");
    let first = serde_json::to_string(&format!("cat {} {}", a.display(), b.display())).unwrap();
    let workdir = serde_json::to_string(c.parent().unwrap().to_str().unwrap()).unwrap();
    codex_call(
        &rig,
        "multi",
        &format!(
            "text(await tools.exec_command({{\"cmd\":{first},max_output_tokens:4000}}));\ntext(await tools.exec_command({{cmd:\"cat SKILL.md\",workdir:{workdir}}}));"
        ),
    );
    codex_output(&rig, "multi", vec![codex_result(0), codex_result(0)], false);
    quiz_turn(&rig, 10_000);
    quiz_prompt(&rig);
    quiz_turn(&rig, 110_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let mut expected = vec![a, b, c]
        .into_iter()
        .map(|p| (p.parent().unwrap().display().to_string(), 10_000))
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(quiz_eligible(&quiz_claims(&rig)[0]), expected);
}

#[test]
fn codex_quiz_rejects_source_mentions_and_partial_or_dynamic_commands() {
    // why: budget extension closes C2/C5/C14 and W4: mentions and partial views are not whole skill reads.
    // catches: regex over JS source accepts comments, quoted examples, heredoc bodies or mixed statements.
    for mode in [
        "string", "comment", "heredoc", "mixed", "variable", "concat", "template", "loop", "head",
        "tail", "sed", "nl", "pipeline", "chain", "write", "glob", "catalog", "function",
    ] {
        let rig = quiz_rig(CODEX);
        let bad = codex_path(&rig, "not-read");
        let p = bad.display();
        let cmd = match mode {
            "head" => format!("head {p}"),
            "tail" => format!("tail {p}"),
            "sed" => format!("sed -n '1,20p' {p}"),
            "nl" => format!("nl {p}"),
            "pipeline" => format!("cat {p} | head"),
            "chain" => format!("cat {p} && true"),
            "write" => format!("cat > {p}"),
            "glob" => format!(
                "cat {}/*/SKILL.md",
                bad.parent().unwrap().parent().unwrap().display()
            ),
            "heredoc" => format!("python3 - <<'PY'\nexample = 'cat {p}'\nPY"),
            _ => format!("cat {p}"),
        };
        let literal = serde_json::to_string(&cmd).unwrap();
        let valid = format!("text(await tools.exec_command({{cmd:{literal}}}));");
        let input = match mode {
            "string" => format!("text({literal});"),
            "comment" => format!("// cat {p}\ntext(1);"),
            "mixed" => format!("const other = 1;\n{valid}"),
            "variable" => format!("const cmd={literal}; text(await tools.exec_command({{cmd}}));"),
            "concat" => format!(
                "text(await tools.exec_command({{cmd:\"cat \" + {}}}));",
                serde_json::to_string(&p.to_string()).unwrap()
            ),
            "template" => {
                format!("text(await tools.exec_command({{cmd:`cat ${{path}}`}})); // cat {p}")
            }
            "loop" => format!("for (const i of [1]) {{ {valid} }}"),
            _ => valid,
        };
        match mode {
            "catalog" => append(
                &rig.transcript,
                json!({"type":"response_item","payload":{"type":"message","role":"developer","content":[{"type":"input_text","text":format!("Skill catalog: cat {p}")}]}}),
            ),
            "function" => append(
                &rig.transcript,
                json!({"type":"response_item","payload":{"type":"function_call","name":"exec_command","call_id":"bad","arguments":json!({"cmd":cmd}).to_string()}}),
            ),
            _ => codex_call(&rig, "bad", &input),
        }
        codex_output(&rig, "bad", vec![codex_result(0)], false);
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        let good = quiz_skill(&rig, "actual-read");
        quiz_turn(&rig, 110_000);
        assert_eq!(
            quiz_prompt(&rig).matches("mcp__vigil__quiz").count(),
            1,
            "{mode}"
        );
        assert_eq!(
            quiz_eligible(&quiz_claims(&rig)[0]),
            vec![(good.parent().unwrap().display().to_string(), 10_000)],
            "{mode}"
        );
    }
}

#[test]
fn codex_quiz_nested_result_must_be_complete_success_and_untruncated() {
    // why: budget extension closes C4/C5/C14 and W5: outer Script completed does not prove the cat succeeded.
    // catches: accept exit_code 1, a live session, mismatched result count or truncated output as a read.
    for mode in [
        "failed",
        "live",
        "missing",
        "extra",
        "truncated",
        "nested-truncated",
        "wrong-call-id",
    ] {
        let rig = quiz_rig(CODEX);
        let bad = codex_path(&rig, "bad-output");
        let cmd = serde_json::to_string(&format!("cat {}", bad.display())).unwrap();
        codex_call(
            &rig,
            "bad",
            &format!("text(await tools.exec_command({{cmd:{cmd}}}));"),
        );
        let results = match mode {
            "failed" => vec![codex_result(1)],
            "live" => vec![
                json!({"chunk_id":"synthetic","wall_time_seconds":0.1,"session_id":42,"output":""}),
            ],
            "missing" => vec![],
            "extra" => vec![codex_result(0), codex_result(0)],
            "nested-truncated" => {
                let mut r = codex_result(0);
                r["output"] = json!("Warning: truncated output\npartial");
                vec![r]
            }
            _ => vec![codex_result(0)],
        };
        codex_output(
            &rig,
            if mode == "wrong-call-id" {
                "other"
            } else {
                "bad"
            },
            results,
            mode == "truncated",
        );
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        let good = quiz_skill(&rig, "successful-control");
        quiz_turn(&rig, 110_000);
        assert_eq!(
            quiz_prompt(&rig).matches("mcp__vigil__quiz").count(),
            1,
            "{mode}"
        );
        assert_eq!(
            quiz_eligible(&quiz_claims(&rig)[0]),
            vec![(good.parent().unwrap().display().to_string(), 10_000)],
            "{mode}"
        );
    }
}

#[test]
fn quiz_zero_usage_is_unknown_for_both_providers() {
    // why: budget extension closes C7/W3: zero sentinels cannot age a read or consume a crossing.
    // catches: accept Claude's zero input/cache sum or Codex's zero input as a known read age.
    for provider in [CLAUDE, CODEX] {
        let rig = quiz_rig(provider);
        let bad = if provider == CLAUDE {
            append(
                &rig.transcript,
                json!({"type":"assistant","message":{"usage":{
                "input_tokens":0,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"output_tokens":77}}}),
            );
            rig.skill("zero-read")
        } else {
            let path = codex_path(&rig, "zero-read");
            codex_read(&rig, "zero", &path);
            codex_usage(&rig, json!(0), 0, 57_270, 9_000_000);
            path
        };
        quiz_prompt(&rig);
        assert!(quiz_claims(&rig).is_empty(), "{provider}: zero is unknown");
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        let control = quiz_skill(&rig, "nonzero-control");
        quiz_turn(&rig, 110_000);
        assert_eq!(
            quiz_prompt(&rig).matches("mcp__vigil__quiz").count(),
            1,
            "{provider}"
        );
        assert_eq!(
            quiz_eligible(&quiz_claims(&rig)[0]),
            vec![(control.parent().unwrap().display().to_string(), 10_000)],
            "{provider}: {} is unknown",
            bad.display()
        );
    }
}

#[test]
fn codex_quiz_bad_first_following_usage_does_not_carry_a_known_age() {
    // why: budget extension closes C6/C7/C14: unusable first following usage makes a reread unknown.
    // catches: skip null/missing/invalid/oversize usage and fall back to the last good response.
    for mode in [
        "null",
        "missing",
        "fraction",
        "negative",
        "string",
        "malformed",
        "oversize",
    ] {
        let rig = quiz_rig(CODEX);
        quiz_turn(&rig, 10_000);
        let old = quiz_skill(&rig, "unknown-reread");
        quiz_prompt(&rig);
        codex_read(&rig, "reread", &old);
        match mode {
            "null" => append(
                &rig.transcript,
                json!({"type":"event_msg","payload":{"type":"token_count","info":null}}),
            ),
            "missing" => append(
                &rig.transcript,
                json!({"type":"event_msg","payload":{"type":"token_count"}}),
            ),
            "fraction" => codex_usage(&rig, json!(1.5), 0, 0, 9_000_000),
            "negative" => codex_usage(&rig, json!(-1), 0, 0, 9_000_000),
            "string" => codex_usage(&rig, json!("10000"), 0, 0, 9_000_000),
            "malformed" => {
                let mut file = OpenOptions::new()
                    .append(true)
                    .open(&rig.transcript)
                    .unwrap();
                writeln!(
                    file,
                    "{{\"type\":\"event_msg\",\"payload\":{{\"type\":\"token_count\", broken"
                )
                .unwrap();
            }
            "oversize" => append(
                &rig.transcript,
                json!({"type":"event_msg","payload":{"type":"token_count","info":{
                "last_token_usage":{"input_tokens":10_000}},"padding":"x".repeat(3*1024*1024)}}),
            ),
            _ => unreachable!(),
        }
        quiz_turn(&rig, 20_000);
        let control = quiz_skill(&rig, "known-control");
        quiz_turn(&rig, 120_000);
        for _ in 0..6 {
            quiz_prompt(&rig);
        }
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 1, "{mode}");
        assert_eq!(
            quiz_eligible(&rows[0]),
            vec![(control.parent().unwrap().display().to_string(), 20_000)],
            "{mode}"
        );
    }
}

#[test]
fn codex_quiz_session_meta_filters_native_agents_and_exec_but_keeps_t3_children() {
    // why: budget extension closes C9/C14: forked native history and codex exec must not claim quizzes.
    // catches: treat all sessions as main, or reject T3 children merely for thread_source subagent.
    for (source, thread_source, originator, allowed) in [
        (
            json!({"subagent":{"thread_spawn":{"parent_thread_id":"synthetic-parent"}}}),
            "subagent",
            "codex_vscode",
            false,
        ),
        (json!("exec"), "main", "codex_exec", false),
        (json!("vscode"), "subagent", "codex_vscode", true),
        (json!("vscode"), "main", "codex_vscode", true),
    ] {
        let rig = HookRig::new(CODEX);
        codex_meta(&rig, source.clone(), thread_source, originator);
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        let skill = quiz_skill(&rig, "meta-control");
        quiz_turn(&rig, 110_000);
        let context = quiz_prompt(&rig);
        let rows = quiz_claims(&rig);
        assert_eq!(
            context.matches("mcp__vigil__quiz").count(),
            usize::from(allowed),
            "{source} {thread_source}"
        );
        assert_eq!(rows.len(), usize::from(allowed), "{source} {thread_source}");
        let eligible = rows.iter().flat_map(quiz_eligible).collect::<Vec<_>>();
        let expected = match allowed {
            true => vec![(skill.parent().unwrap().display().to_string(), 10_000)],
            false => vec![],
        };
        assert_eq!(eligible, expected);
    }
}

#[test]
fn codex_compact_prefix_larger_than_restart_tail_resets_advice_and_quiz() {
    // why: budget extension closes C8/C14/O1: restart detection and scanner epoch recognition survive a giant compact row.
    // catches: parse only complete rows in the 512KiB restart tail, or ignore discarded compact rows in quiz scanning.
    for bytes in [700 * 1024, 3 * 1024 * 1024] {
        let rig = quiz_rig(CODEX);
        rig.hold(SESSION, "large-compact-control");
        quiz_turn(&rig, 10_000);
        quiz_skill(&rig, "old-epoch");
        quiz_turn(&rig, 110_000);
        quiz_prompt(&rig);
        let before = quiz_claims(&rig);
        let offset = fs::metadata(&rig.transcript).unwrap().len();
        // Preserve the real record prefix order, unlike serde_json's sorted object keys.
        let mut file = OpenOptions::new()
            .append(true)
            .open(&rig.transcript)
            .unwrap();
        writeln!(file,"{{\"timestamp\":\"2026-01-01T00:01:00Z\",\"type\":\"compacted\",\"payload\":{{\"message\":\"{}\",\"replacement_history\":[],\"window_number\":1}}}}","x".repeat(bytes)).unwrap();
        drop(file);
        let restart = rig.event("SessionStart", Some("compact"));
        let first = hook_context(&rig.hook(&restart), "SessionStart");
        assert!(first.contains("large-compact-control"), "{first}");
        assert_eq!(
            json_output(&rig.hook(&restart)),
            json!({}),
            "C8: same oversized restart must be deduplicated"
        );
        for _ in 0..6 {
            quiz_prompt(&rig);
        }
        assert_eq!(quiz_claims(&rig), before, "no post-boundary measurement");
        quiz_turn(&rig, 10_000);
        let fresh = quiz_skill(&rig, "new-epoch");
        quiz_prompt(&rig);
        quiz_turn(&rig, 110_000);
        for _ in 0..6 {
            quiz_prompt(&rig);
        }
        let after = quiz_claims(&rig);
        assert_eq!(after.len(), 2, "boundary at {offset}, row bytes {bytes}");
        assert_ne!(after[0]["epoch"], after[1]["epoch"]);
        assert_eq!(
            quiz_eligible(&after[1]),
            vec![(fresh.parent().unwrap().display().to_string(), 10_000)]
        );
    }
}

#[test]
fn codex_quiz_scanner_resets_without_compact_hook_and_ignores_echoed_boundary() {
    // why: budget extension closes C8/O1 and W6: only a top-level compact prefix is an epoch, independently of hook delivery.
    // catches: reset on quoted compact text or require SessionStart(compact) to recognize a new scanner boundary.
    let rig = quiz_rig(CODEX);
    quiz_turn(&rig, 10_000);
    quiz_prompt(&rig);
    let old = quiz_skill(&rig, "before-echo");
    quiz_turn(&rig, 110_000);
    quiz_prompt(&rig);
    let before = quiz_claims(&rig);
    assert_eq!(before.len(), 1);
    codex_output(
        &rig,
        "echo",
        vec![json!({"exit_code":0,"output":"{\"type\":\"compacted\",\"payload\":{}}"})],
        false,
    );
    quiz_turn(&rig, 200_000);
    quiz_prompt(&rig);
    let echoed = quiz_claims(&rig);
    assert_eq!(echoed.len(), 2);
    assert_eq!(echoed[1]["epoch"], before[0]["epoch"]);
    assert_eq!(
        quiz_eligible(&echoed[1]),
        vec![(old.parent().unwrap().display().to_string(), 10_000)]
    );
    append(
        &rig.transcript,
        json!({"type":"compacted","payload":{"replacement_history":[],"window_number":1}}),
    );
    codex_usage(&rig, json!(0), 0, 57_270, 9_000_000);
    quiz_prompt(&rig);
    assert_eq!(
        quiz_claims(&rig),
        echoed,
        "zero sentinel cannot claim in new epoch"
    );
    quiz_turn(&rig, 10_000);
    let fresh = quiz_skill(&rig, "after-boundary");
    quiz_prompt(&rig);
    quiz_turn(&rig, 110_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let after = quiz_claims(&rig);
    assert_eq!(after.len(), 3);
    assert_ne!(after[2]["epoch"], echoed[1]["epoch"]);
    assert_eq!(
        quiz_eligible(&after[2]),
        vec![(fresh.parent().unwrap().display().to_string(), 10_000)]
    );
    rig.hook(&rig.event("SessionStart", Some("compact")));
    quiz_prompt(&rig);
    assert_eq!(quiz_claims(&rig), after, "late compact hook cannot rearm");
}

#[test]
fn codex_quiz_input_measure_keeps_existing_total_token_advice() {
    // why: budget extension closes C13: quiz input-only measurement must not change advice's total-token behavior.
    // catches: replace advice measurement with quiz input, or claim quiz bands from total tokens.
    let rig = quiz_rig(CODEX);
    set_threshold(&rig, 137_000);
    codex_usage(&rig, json!(90_000), 70_000, 160_000, 9_000_000);
    let context = quiz_prompt(&rig);
    assert!(context.contains("compact or hand off"), "{context}");
    assert!(quiz_claims(&rig).is_empty());
    let skill = quiz_skill(&rig, "measure-control");
    quiz_turn(&rig, 200_000);
    quiz_prompt(&rig);
    let rows = quiz_claims(&rig);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1]["measured_tokens"], 200_000);
    assert_eq!(
        quiz_eligible(&rows[1]),
        vec![(skill.parent().unwrap().display().to_string(), 90_000)]
    );
}

#[test]
fn codex_quiz_same_skill_basename_replaces_age_across_known_roots() {
    // why: budget extension closes C1: installed roots share one identity, and the newest read wins.
    // catches: key reads by full provider-specific path and quiz an old copy after rereading its other installation.
    let rig = quiz_rig(CODEX);
    quiz_turn(&rig, 10_000);
    quiz_prompt(&rig);
    quiz_skill(&rig, "shared-identity");
    let alternate = rig
        .sandbox
        .home()
        .join(".claude/skills/shared-identity/SKILL.md");
    write(&alternate, "# Synthetic other installation\n");
    codex_read(&rig, "other-root", &alternate);
    quiz_turn(&rig, 90_000);
    let control = quiz_skill(&rig, "identity-control");
    quiz_turn(&rig, 110_000);
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    let rows = quiz_claims(&rig);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["outcome"], "empty");
    quiz_turn(&rig, 200_000);
    quiz_prompt(&rig);
    let mut expected = vec![
        (alternate.parent().unwrap().display().to_string(), 90_000),
        (control.parent().unwrap().display().to_string(), 90_000),
    ];
    expected.sort();
    assert_eq!(quiz_eligible(quiz_claims(&rig).last().unwrap()), expected);
}

#[test]
fn quiz_fresh_first_measurement_is_catchup_for_both_providers() {
    // why: budget extension proves State model catch-up uses an earlier hook, not an earlier transcript row.
    // catches: trigger at the first caught-up measurement of a fresh session.
    for provider in [CLAUDE, CODEX] {
        let rig = quiz_rig(provider);
        quiz_turn(&rig, 10_000);
        quiz_skill(&rig, "fresh-catchup");
        quiz_turn(&rig, 250_000);
        assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 2);
        for (row, band) in rows.iter().zip([100_000, 200_000]) {
            assert_eq!(row["band"], band);
            assert_eq!(row["outcome"], "skipped");
            assert_eq!(row["catchup"], true);
            assert_eq!(row["evicted_reads"], 0);
        }
        quiz_turn(&rig, 300_000);
        assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[2]["catchup"], false);
        assert_eq!(rows[2]["outcome"], "triggered");
    }
}

#[test]
fn quiz_upgraded_compacted_entry_catches_up_for_both_providers() {
    // why: budget extension covers S4: replaying an old compact must not invent a measured crossing.
    // catches: clear upgrade suppression at a compact row or treat old transcript measurements as hook observations.
    for provider in [CLAUDE, CODEX] {
        let rig = quiz_rig(provider);
        quiz_prompt(&rig);
        let path = rig.sandbox.state_root().join("hook-claims.json");
        let mut ledger: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        ledger[format!("{provider}:{SESSION}")]
            .as_object_mut()
            .unwrap()
            .remove("quiz");
        write(&path, &ledger.to_string());
        append(
            &rig.transcript,
            if provider == CODEX {
                json!({"type":"compacted","message":"summary"})
            } else {
                json!({"type":"user","isCompactSummary":true})
            },
        );
        quiz_turn(&rig, 10_000);
        quiz_skill(&rig, "upgrade-compact");
        quiz_turn(&rig, 300_000);
        assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 3);
        for row in &rows {
            assert_eq!(row["outcome"], "skipped");
            assert_eq!(row["catchup"], true);
        }
        quiz_turn(&rig, 400_000);
        assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    }
}

#[test]
fn codex_quiz_two_compacts_rewind_keeps_claimed_band() {
    // why: budget extension pins the 497807f defect: a witness mismatch must not replay old epochs.
    // catches: rewind Codex to zero and reset the claimed band at both compact rows.
    let rig = quiz_rig(CODEX);
    for index in 0..2 {
        append(
            &rig.transcript,
            json!({"type":"compacted","message":format!("summary-{index}")}),
        );
        quiz_turn(&rig, 10_000);
        quiz_skill(&rig, "rewind-epoch");
        quiz_prompt(&rig);
    }
    quiz_turn(&rig, 200_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let before = quiz_claims(&rig);
    let mut bytes = fs::read(&rig.transcript).unwrap();
    let position = bytes
        .windows(b"codex_vscode".len())
        .position(|part| part == b"codex_vscode")
        .unwrap();
    assert!(position < 512);
    bytes[position] = b'C';
    fs::write(&rig.transcript, bytes).unwrap();
    for _ in 0..3 {
        assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    }
    assert_eq!(quiz_claims(&rig), before);
    quiz_turn(&rig, 300_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
}

#[test]
fn quiz_evictions_are_counted_and_rewind_starts_an_empty_view() {
    // why: budget extension checks the 64-read cap and that rewind drops both read ages and its eviction count.
    // catches: omit eviction accounting or retain the view on witness mismatch.
    let rig = quiz_rig(CLAUDE);
    quiz_turn(&rig, 10_000);
    for index in 0..65 {
        quiz_skill(&rig, &format!("evicted-{index:02}"));
    }
    quiz_prompt(&rig);
    quiz_turn(&rig, 110_000);
    assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
    let rows = quiz_claims(&rig);
    assert_eq!(rows[0]["evicted_reads"], 1);
    assert_eq!(quiz_eligible(&rows[0]).len(), 64);
    // Replace the file in place, with no old reads available to replay.
    fs::write(&rig.transcript, "").unwrap();
    quiz_turn(&rig, 200_000);
    assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
    let rows = quiz_claims(&rig);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1]["outcome"], "skipped");
    assert_eq!(rows[1]["catchup"], true);
    assert_eq!(rows[1]["evicted_reads"], 0);
    quiz_turn(&rig, 300_000);
    quiz_prompt(&rig);
    assert_eq!(quiz_claims(&rig)[2]["outcome"], "empty");
}

#[test]
fn codex_quiz_configured_skill_root_adds_to_builtin_root() {
    // why: budget extension covers C1: a configured installation must not hide ~/.agents/skills.
    // catches: use CODEX_SKILLS instead of the builtin root and lose the builtin skill's read.
    let rig = quiz_rig(CODEX);
    let builtin = codex_path(&rig, "builtin-root");
    let added_root = rig.sandbox.home().join(".codex/skills");
    let configured = added_root.join("configured-root/SKILL.md");
    write(&configured, "# Configured skill\n");
    let fire = || {
        let payload = rig.event("UserPromptSubmit", None);
        let mut command = rig.command(rig.owner);
        command.args(["hook", "--provider", CODEX]);
        command.env("CODEX_SKILLS", &added_root);
        let child = start(command, &payload.to_string());
        rig.complete_hook(child, &payload)
    };
    quiz_turn(&rig, 10_000);
    codex_read(&rig, "builtin-read", &builtin);
    quiz_turn(&rig, 10_000);
    codex_read(&rig, "configured-read", &configured);
    quiz_turn(&rig, 20_000);
    fire();
    quiz_turn(&rig, 120_000);
    assert_eq!(fire().matches("mcp__vigil__quiz").count(), 1);
    let rows = quiz_claims(&rig);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["outcome"], "triggered");
    let mut expected = vec![
        (builtin.parent().unwrap().display().to_string(), 10_000),
        (configured.parent().unwrap().display().to_string(), 20_000),
    ];
    expected.sort();
    assert_eq!(quiz_eligible(&rows[0]), expected);
}

#[test]
fn quiz_copied_transcript_keeps_epoch_id_and_claimed_bands() {
    // why: budget extension covers the copy-is-rewind contract after multiple compact rows.
    // catches: mint an epoch from the new inode, replay old compact rows, or scan preboundary reads into the view.
    for provider in [CLAUDE, CODEX] {
        let rig = quiz_rig(provider);
        quiz_turn(&rig, 10_000);
        quiz_skill(&rig, "copied-preboundary");
        for _ in 0..2 {
            append(
                &rig.transcript,
                if provider == CODEX {
                    json!({"type":"compacted","message":"summary"})
                } else {
                    json!({"type":"user","isCompactSummary":true})
                },
            );
        }
        quiz_turn(&rig, 10_000);
        let current = quiz_skill(&rig, "copied-current-epoch");
        quiz_prompt(&rig);
        quiz_turn(&rig, 200_000);
        assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
        let before = quiz_claims(&rig);
        assert_eq!(before.len(), 2);
        assert_eq!(
            quiz_eligible(&before[1]),
            vec![(current.parent().unwrap().display().to_string(), 10_000)]
        );
        let copy = rig.transcript.with_extension("copy");
        fs::copy(&rig.transcript, &copy).unwrap();
        fs::rename(copy, &rig.transcript).unwrap();
        for _ in 0..2 {
            assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
        }
        assert_eq!(quiz_claims(&rig), before);
        quiz_turn(&rig, 300_000);
        assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
        let after = quiz_claims(&rig);
        assert_eq!(after.len(), 3);
        assert_eq!(after[2]["epoch"], before[1]["epoch"]);
        assert_eq!(
            quiz_eligible(&after[2]),
            vec![(current.parent().unwrap().display().to_string(), 10_000)]
        );
    }
}

#[test]
fn quiz_same_skill_name_replaces_read_across_roots_for_both_providers() {
    // why: budget extension pins C1 across providers: an installation path is not a second skill identity.
    // catches: keep the older installed-root age alongside a newer read from the mstack root.
    for provider in [CLAUDE, CODEX] {
        let rig = quiz_rig(provider);
        quiz_turn(&rig, 67_307);
        quiz_skill(&rig, "shared-root-name");
        let latest = rig
            .sandbox
            .home()
            .join("Documents/repos/mstack/skills/shared-root-name/SKILL.md");
        write(&latest, "# Same skill in another root\n");
        if provider == CLAUDE {
            append(
                &rig.transcript,
                json!({"type":"assistant","message":{
                    "model":MODEL,"usage":{"input_tokens":106_016},
                    "content":[{"type":"tool_use","name":"Read","input":{"file_path":latest}}]
                }}),
            );
        } else {
            codex_read(&rig, "other-root", &latest);
            quiz_turn(&rig, 106_016);
        }
        quiz_prompt(&rig);
        quiz_turn(&rig, 380_448);
        assert_eq!(quiz_prompt(&rig).matches("mcp__vigil__quiz").count(), 1);
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 3);
        assert_eq!(
            quiz_eligible(&rows[2]),
            vec![(latest.parent().unwrap().display().to_string(), 106_016)]
        );
        assert_eq!(rows[2]["evicted_reads"], 0);
    }
}

#[test]
fn quiz_upgraded_partial_restart_cannot_prime_catchup() {
    // why: budget extension pins S5: a non-claiming partial scan must not turn install catch-up into a crossing.
    // catches: remove the caught_up guard from remember_measurement during SessionStart(compact).
    for provider in [CLAUDE, CODEX] {
        let rig = quiz_rig(provider);
        quiz_prompt(&rig);
        let path = rig.sandbox.state_root().join("hook-claims.json");
        let key = format!("{provider}:{SESSION}");
        let mut ledger: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        ledger[&key].as_object_mut().unwrap().remove("quiz");
        write(&path, &ledger.to_string());
        quiz_turn(&rig, 10_000);
        quiz_skill(&rig, "partial-upgrade-read");
        // No compact row occurs anywhere in this history: a reset would mask S5.
        for _ in 0..300 {
            append(
                &rig.transcript,
                json!({"type":"user","message":{"content":"padding"}}),
            );
        }
        quiz_turn(&rig, 300_000);
        let restart = rig.hook(&rig.event("SessionStart", Some("compact")));
        assert!(!restart.contains("mcp__vigil__quiz"));
        let ledger: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(ledger[&key]["quiz"]["caught_up"], false);
        assert!(
            ledger[&key]["quiz"]["cursor"]["offset"].as_u64().unwrap()
                < fs::metadata(&rig.transcript).unwrap().len()
        );
        assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
        let mut caught_up = false;
        for _ in 0..4 {
            assert!(!quiz_prompt(&rig).contains("mcp__vigil__quiz"));
            let ledger: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            caught_up = ledger[&key]["quiz"]["caught_up"].as_bool().unwrap();
            if caught_up {
                break;
            }
        }
        assert!(caught_up, "bounded history must reach EOF");
        let rows = quiz_claims(&rig);
        assert_eq!(rows.len(), 3);
        for (row, band) in rows.iter().zip([100_000, 200_000, 300_000]) {
            assert_eq!(row["band"], band);
            assert_eq!(row["outcome"], "skipped");
            assert_eq!(row["catchup"], true);
            assert_eq!(quiz_eligible(row), vec![]);
            assert!(row["quiz_id"].is_null());
        }
    }
}

#[test]
fn quiz_error_logging_failure_preserves_the_ledger_update() {
    // why: budget extension covers N9: diagnostic write errors must not panic and discard a hook transaction.
    // catches: use eprintln! for an observe or claim error when stderr refuses writes.
    for mode in ["observe", "claim"] {
        let rig = HookRig::new(CLAUDE);
        rig.turn(10_000);
        rig.skill("stderr-write-control");
        quiz_prompt(&rig);
        rig.turn(110_000);
        let mut payload = rig.event("PostToolUse", None);
        let log = rig.sandbox.state_root().join("quiz-claims.jsonl");
        let (key, expected_tokens, later_triggers) = if mode == "observe" {
            payload["session_id"] = json!("stderr-observe");
            payload["transcript_path"] = json!(rig.sandbox.input("missing-transcript"));
            ("claude-code:stderr-observe".to_owned(), Value::Null, 0)
        } else {
            fs::create_dir(&log).unwrap();
            (format!("claude-code:{SESSION}"), json!(110_000), 1)
        };
        let mut command = rig.command(rig.owner);
        // /dev/full gives a real stderr write failure without relying on startup repair of closed standard fds.
        command
            .args(["hook", "--provider", CLAUDE])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(
                OpenOptions::new().write(true).open("/dev/full").unwrap(),
            ));
        let mut child = command.spawn().unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(payload.to_string().as_bytes())
            .unwrap();
        let output = common::finish_within(child, HOOK_TEST_TIMEOUT);
        let stdout = successful_stdout(output, &payload);
        json_output(&stdout);
        assert!(!stdout.contains("mcp__vigil__quiz"));
        rig.assert_no_probes();
        let ledger: Value = serde_json::from_slice(
            &fs::read(rig.sandbox.state_root().join("hook-claims.json")).unwrap(),
        )
        .unwrap();
        assert!(
            ledger.get(&key).is_some(),
            "error path must still commit the session entry: {mode}"
        );
        assert_eq!(ledger[&key]["quiz"]["tokens"], expected_tokens, "{mode}");
        if log.is_dir() {
            fs::remove_dir(&log).unwrap();
        }
        assert_eq!(
            for_event(&rig, &payload)
                .matches("mcp__vigil__quiz")
                .count(),
            later_triggers,
            "{mode}"
        );
    }
}

fn quiz_fork_hook(rig: &HookRig, payload: &Value) -> String {
    let mut command = rig.command(rig.owner);
    command
        .args(["hook", "--provider", rig.provider])
        .env("VIGIL_QUIZ_FORK", "1");
    rig.complete_hook(start(command, &payload.to_string()), payload)
}

#[test]
fn quiz_fork_hooks_preserve_other_output_without_observing_or_claiming_quizzes() {
    // why: Amendment 2 S8 suppresses advice and notices in forks while quiz state remains unchanged.
    // proves: CLAIM(quiz-fork-hook-isolation)
    // catches: suppress the whole hook, skip only quiz instruction delivery, or continue advancing the quiz cursor.
    // reaches: when a real eligible crossing is observed in a fork, a matching ordinary session still triggers.
    for provider in [CLAUDE, CODEX] {
        for event in [
            "UserPromptSubmit",
            "PostToolUse",
            "PreCompact",
            "SessionStart",
            "PostCompact",
        ] {
            let rig = HookRig::new(provider);
            if provider == CODEX {
                codex_meta(&rig, json!("vscode"), "main", "t3");
            }
            quiz_turn(&rig, 10_000);
            if provider == CLAUDE {
                rig.skill("fork-isolation");
            } else {
                let path = codex_path(&rig, "fork-isolation");
                codex_read(&rig, "fork-read", &path);
                quiz_turn(&rig, 10_000);
            }
            quiz_prompt(&rig);
            let ledger_path = rig.sandbox.state_root().join("hook-claims.json");
            let saved = fs::read(&ledger_path).unwrap();
            let before: Value = serde_json::from_slice(&saved).unwrap();
            let key = format!("{provider}:{SESSION}");
            let low_transcript = fs::read(&rig.transcript).unwrap();
            quiz_turn(&rig, 210_000);
            let high_transcript = fs::read(&rig.transcript).unwrap();
            let payload = rig.event(event, (event == "SessionStart").then_some("compact"));
            let ordinary = rig.hook(&payload);
            let ordinary_rows = quiz_claims(&rig);
            let expected = if matches!(event, "UserPromptSubmit" | "PostToolUse") {
                fs::write(&ledger_path, &saved).unwrap();
                fs::write(&rig.transcript, &low_transcript).unwrap();
                let non_advice = rig.hook(&payload);
                fs::write(&rig.transcript, &high_transcript).unwrap();
                non_advice
            } else {
                ordinary
            };
            fs::write(&ledger_path, &saved).unwrap();
            let log_path = rig.sandbox.state_root().join("quiz-claims.jsonl");
            fs::write(&log_path, "").unwrap();
            let forked = quiz_fork_hook(&rig, &payload);
            let after: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
            assert_eq!(
                after[&key]["quiz"], before[&key]["quiz"],
                "{provider}/{event}: no quiz state update"
            );
            assert_eq!(
                quiz_claims(&rig),
                Vec::<Value>::new(),
                "{provider}/{event}: no quiz log rows"
            );
            if matches!(event, "UserPromptSubmit" | "PostToolUse") {
                assert_eq!(
                    ordinary_rows.last().unwrap()["outcome"],
                    "triggered",
                    "positive control"
                );
            }
            if provider == CLAUDE && event == "PreCompact" {
                assert_eq!(
                    forked, expected,
                    "Claude PreCompact preserves raw summary text"
                );
            } else {
                let expected: Value = serde_json::from_str(&expected).unwrap();
                let forked: Value = serde_json::from_str(&forked).unwrap();
                assert_eq!(
                    forked, expected,
                    "{provider}/{event}: advice and quiz suppressed; other output preserved"
                );
            }
        }
    }
}

#[test]
fn quiz_scores_and_unknown_keys_never_reach_a_hook() {
    // why: S12 control; scores and unknown keys never reach a hook; only validated misses may correct.
    // proves: CLAIM(quiz-scores-opaque)
    // catches: disclose scores or arbitrary unknown result keys when no misses are present.
    // reaches: when a stored done result exists, main hook output matches the same hook without results.
    for provider in [CLAUDE, CODEX] {
        for event in [
            "UserPromptSubmit",
            "PostToolUse",
            "PreCompact",
            "SessionStart",
            "PostCompact",
        ] {
            let rig = HookRig::new(provider);
            if provider == CODEX {
                codex_meta(&rig, json!("vscode"), "main", "t3");
            }
            quiz_turn(&rig, 290_000);
            quiz_prompt(&rig);
            let ledger_path = rig.sandbox.state_root().join("hook-claims.json");
            let saved = fs::read(&ledger_path).unwrap();
            let payload = rig.event(event, (event == "SessionStart").then_some("compact"));
            let plain = rig.hook(&payload);
            let baseline = fs::read(&ledger_path).unwrap();
            fs::write(&ledger_path, &saved).unwrap();
            let result_path = rig.sandbox.state_root().join("quiz-results.jsonl");
            let private = format!(
                "{}\n",
                json!({"quiz_id":"private-quiz-marker","thread":SESSION,
                "provider":if provider == CLAUDE {"claude"} else {"codex"},"band":200000,
                "measured_tokens":290000,"state":"done","exit_code":0,"fork_session":"private-fork-marker",
                "scores":[{"skill_dir":"/private/skill-marker","score":0}],
                "correction":"private-correction-marker","started_at":"2026-12-23T10:00:00Z","ended_at":"2026-12-23T10:01:00Z"})
            );
            fs::write(&result_path, &private).unwrap();
            assert_eq!(
                rig.hook(&payload),
                plain,
                "{provider}/{event}: result does not change main output"
            );
            let stable = |bytes: &[u8]| {
                let mut ledger: Value = serde_json::from_slice(bytes).unwrap();
                for entry in ledger.as_object_mut().unwrap().values_mut() {
                    entry.as_object_mut().unwrap().remove("last_seen");
                }
                ledger
            };
            assert_eq!(
                stable(&fs::read(&ledger_path).unwrap()),
                stable(&baseline),
                "results cannot alter hook claims"
            );
            assert_eq!(
                fs::read_to_string(&result_path).unwrap(),
                private,
                "main hooks leave results intact"
            );
        }
    }
}

#[test]
fn quiz_fresh_fork_copied_transcript_creates_no_quiz_state_or_advice() {
    // why: budget extension for Amendment 2 S8; --fork-session creates a new identity carrying a copied transcript.
    // proves: CLAIM(quiz-fresh-fork-isolation)
    // catches: suppress only an existing parent's quiz key or leak context advice in a newly copied fork.
    // reaches: when a fork has a new id and copied high-context history, neither identity acquires quiz effects.
    for provider in [CODEX, CLAUDE] {
        let rig = HookRig::new(provider);
        if provider == CODEX {
            codex_meta(&rig, json!("vscode"), "main", "t3");
        }
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        let ledger_path = rig.sandbox.state_root().join("hook-claims.json");
        let before: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
        quiz_turn(&rig, 900_000);
        let copied = rig.sandbox.input("fork-copy.jsonl");
        fs::copy(&rig.transcript, &copied).unwrap();
        let mut payload = rig.event("PostToolUse", None);
        payload["session_id"] = json!(FOREIGN);
        payload["transcript_path"] = json!(copied);
        let ordinary = rig.hook(&payload);
        assert_ne!(
            ordinary, "{}",
            "positive control: ordinary high-context copy emits advice"
        );
        fs::write(&ledger_path, before.to_string()).unwrap();
        fs::write(rig.sandbox.state_root().join("quiz-claims.jsonl"), "").unwrap();
        assert_eq!(
            quiz_fork_hook(&rig, &payload),
            "{}",
            "fresh fork receives no advice or quiz instruction"
        );
        let after: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
        let parent = format!("{provider}:{SESSION}");
        let fork = format!("{provider}:{FOREIGN}");
        assert_eq!(after[&parent]["quiz"], before[&parent]["quiz"]);
        assert!(
            after
                .get(&fork)
                .and_then(|entry| entry.get("quiz"))
                .is_none_or(Value::is_null),
            "fresh fork must not create ledger quiz state"
        );
        assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
    }
}

fn correction_result(rig: &HookRig, mode: &str) {
    let mut row = json!({
        "quiz_id":"correction-fixture","thread":SESSION,"provider":if rig.provider==CLAUDE {"claude"} else {"codex"},
        "state":"done","scores":[{"skill_dir":"/fixture/a-first","score":6}],
        "misses":[{"skill":"/fixture/a-first","part":"delivery sign-off","suggestion":"State the delivery gate before the implementation steps."}]});
    if mode == "t3" {
        row["mode"] = json!("t3");
        row["finished_at"] = json!(Utc::now().to_rfc3339());
    } else {
        row["ended_at"] = json!(Utc::now().to_rfc3339());
    }
    append(&rig.sandbox.state_root().join("quiz-results.jsonl"), row);
}

#[test]
fn quiz_miss_correction_delivers_once_in_the_claim_thread() {
    // why: slice2b 7; budget extension pins the complete correction and persisted retry suppression on both paths.
    // proves: CLAIM(quiz-correction-once)
    // catches: omit corrections, emit scores or suggestions to the model, or repeat a correction after a retried hook.
    // reaches: when a done miss arrives, the next text-capable hook emits one line and persists delivery.
    for provider in [CLAUDE, CODEX] {
        for mode in ["t3", "headless"] {
            let rig = quiz_rig(provider);
            quiz_turn(&rig, 10_000);
            quiz_prompt(&rig);
            let payload = rig.event("PostToolUse", None);
            let baseline = rig.hook(&payload);
            correction_result(&rig, mode);
            let output = rig.hook(&payload);
            let actual: Value = serde_json::from_str(&output).unwrap();
            let plain: Value = serde_json::from_str(&baseline).unwrap();
            let context = actual["hookSpecificOutput"]["additionalContext"]
                .as_str()
                .unwrap_or("");
            let before = plain["hookSpecificOutput"]["additionalContext"]
                .as_str()
                .unwrap_or("");
            let correction = include_str!("fixtures/quiz/correction.txt").trim_end();
            let extra = context
                .strip_prefix(before)
                .unwrap_or(context)
                .trim_start_matches('\n');
            assert_eq!(
                extra, correction,
                "{provider}/{mode}: complete correction golden"
            );
            assert_eq!(
                rig.hook(&payload),
                baseline,
                "same hook retried through a fresh process"
            );
            assert_eq!(
                rig.hook(&payload),
                baseline,
                "third delivery must remain consumed"
            );
            let ledger =
                fs::read_to_string(rig.sandbox.state_root().join("hook-claims.json")).unwrap();
            assert!(
                ledger.contains("correction-fixture"),
                "delivery belongs in durable hook ledger"
            );
        }
    }
}

#[test]
fn quiz_taken_fork_silences_hooks_without_advancing_state() {
    // why: slice2b 8; budget extension tests persisted taken identity even after done, without an inherited fork flag.
    // proves: CLAIM(quiz-taken-fork-silence)
    // catches: inspect only the latest done row or require VIGIL_QUIZ_FORK to suppress a T3 quiz fork.
    // reaches: when a taken session has a copied high-context transcript, ordinary output is a positive control.
    for provider in [CLAUDE, CODEX] {
        for event in ["PostToolUse", "UserPromptSubmit", "SessionStart"] {
            let rig = quiz_rig(provider);
            quiz_turn(&rig, 10_000);
            quiz_skill(&rig, "taken-fork");
            quiz_prompt(&rig);
            let ledger_path = rig.sandbox.state_root().join("hook-claims.json");
            let saved = fs::read(&ledger_path).unwrap();
            let before: Value = serde_json::from_slice(&saved).unwrap();
            quiz_turn(&rig, 900_000);
            let mut payload = rig.event(event, (event == "SessionStart").then_some("compact"));
            payload["session_id"] = json!(FOREIGN);
            let control = rig.hook(&payload);
            assert_ne!(
                control, "{}",
                "ordinary high-context hook provides advice or context"
            );
            fs::write(&ledger_path, &saved).unwrap();
            fs::write(rig.sandbox.state_root().join("quiz-claims.jsonl"), "").unwrap();
            let mut explicit = rig.command(FOREIGN);
            explicit
                .args(["hook", "--provider", provider])
                .env("VIGIL_QUIZ_FORK", "1");
            let expected = rig.complete_hook(start(explicit, &payload.to_string()), &payload);
            fs::write(&ledger_path, &saved).unwrap();
            append(
                &rig.sandbox.state_root().join("quiz-results.jsonl"),
                json!({"quiz_id":"taken-fixture","thread":SESSION,
            "state":"taken","mode":"t3","session":FOREIGN,"t3_thread":"side-chat"}),
            );
            append(
                &rig.sandbox.state_root().join("quiz-results.jsonl"),
                json!({"quiz_id":"taken-fixture","thread":SESSION,"state":"done","mode":"t3"}),
            );
            correction_result(&rig, "t3");
            let mut cmd = rig.command(FOREIGN);
            cmd.args(["hook", "--provider", provider]);
            let silent = rig.complete_hook(start(cmd, &payload.to_string()), &payload);
            assert!(
                !silent.contains("vigil quiz:"),
                "fork never receives corrections"
            );
            assert!(
                !silent.contains("mcp__vigil__quiz"),
                "fork never triggers another quiz"
            );
            assert_eq!(
                silent, expected,
                "persisted fork has the explicit fork flag's output"
            );
            let after: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
            let key = format!("{provider}:{SESSION}");
            assert_eq!(after[&key]["quiz"], before[&key]["quiz"]);
            let fork = format!("{provider}:{FOREIGN}");
            assert!(after[&fork]["quiz"].is_null());
            assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
        }
    }
}

#[test]
fn quiz_correction_is_not_consumed_by_a_different_session() {
    // why: slice2b 7–8; budget extension prevents a fork or unrelated thread from stealing parent correction delivery.
    // proves: CLAIM(quiz-correction-owner)
    // catches: deliver corrections to any hook, or globally consume them when a quiz fork runs first.
    // reaches: when a foreign hook runs before the claim thread, the claim thread still receives its correction.
    let rig = quiz_rig(CLAUDE);
    quiz_turn(&rig, 10_000);
    quiz_prompt(&rig);
    correction_result(&rig, "t3");
    let mut unrelated = rig.event("PostToolUse", None);
    unrelated["session_id"] = json!("unrelated-not-a-fork");
    let mut cmd = rig.command("unrelated-not-a-fork");
    cmd.args(["hook", "--provider", CLAUDE]);
    assert!(
        !rig.complete_hook(start(cmd, &unrelated.to_string()), &unrelated)
            .contains("vigil quiz:"),
        "W1: a non-fork stranger must not receive or consume the correction"
    );
    append(
        &rig.sandbox.state_root().join("quiz-results.jsonl"),
        json!({"quiz_id":"correction-fixture","state":"taken","session":FOREIGN,"t3_thread":"side-chat"}),
    );
    correction_result(&rig, "t3");
    let mut payload = rig.event("PostToolUse", None);
    payload["session_id"] = json!(FOREIGN);
    let mut cmd = rig.command(FOREIGN);
    cmd.args(["hook", "--provider", CLAUDE]);
    assert!(
        !rig.complete_hook(start(cmd, &payload.to_string()), &payload)
            .contains("vigil quiz:")
    );
    payload["session_id"] = json!(SESSION);
    assert!(
        rig.hook(&payload)
            .contains(include_str!("fixtures/quiz/correction.txt").trim_end())
    );
    assert!(!rig.hook(&payload).contains("vigil quiz:"));
}

#[test]
fn quiz_current_size_carries_bad_rows_but_read_ages_stay_strict() {
    // why: slice2b 10; budget extension separates last-good current size from strict read counts for both providers.
    // proves: CLAIM(quiz-carry-current-only)
    // catches: clear current size on bad usage or incorrectly carry that same value into a subsequent read age.
    // reaches: when a good crossing is followed by bad usage, the carried crossing triggers only older known reads.
    for provider in [CLAUDE, CODEX] {
        for bad in ["zero", "malformed", "oversize", "null"] {
            let rig = quiz_rig(provider);
            quiz_turn(&rig, 10_000);
            let known = quiz_skill(&rig, "carry-known");
            quiz_prompt(&rig);
            quiz_turn(&rig, 210_000);
            match bad {
                "zero" => {
                    if provider == CLAUDE {
                        append(
                            &rig.transcript,
                            json!({"type":"assistant","message":{"usage":{"input_tokens":0}}}),
                        );
                    } else {
                        codex_usage(&rig, json!(0), 0, 0, 0);
                    }
                }
                "malformed" => {
                    OpenOptions::new()
                        .append(true)
                        .open(&rig.transcript)
                        .unwrap()
                        .write_all(b"{broken\n")
                        .unwrap();
                }
                "oversize" => append(
                    &rig.transcript,
                    json!({"type":"assistant","padding":"x".repeat(2*1024*1024+1),"message":{"usage":{"input_tokens":999}}}),
                ),
                "null" => {
                    if provider == CLAUDE {
                        append(
                            &rig.transcript,
                            json!({"type":"assistant","message":{"usage":null}}),
                        );
                    } else {
                        append(
                            &rig.transcript,
                            json!({"type":"event_msg","payload":{"type":"token_count","info":null}}),
                        );
                    }
                }
                _ => unreachable!(),
            }
            // Claude read is after the bad row; Codex pending read gets another unusable first-following usage.
            if provider == CLAUDE {
                rig.skill("carry-unknown");
            } else {
                let path = codex_path(&rig, "carry-unknown");
                codex_read(&rig, "carry-unknown", &path);
                codex_usage(&rig, json!(0), 0, 0, 0);
            }
            for _ in 0..5 {
                quiz_prompt(&rig);
            }
            let rows = quiz_claims(&rig);
            assert_eq!(rows.len(), 2, "{provider}/{bad}");
            assert_eq!(rows[0]["outcome"], "skipped");
            assert_eq!(rows[1]["outcome"], "triggered");
            assert_eq!(rows[1]["measured_tokens"], 210_000);
            assert_eq!(
                quiz_eligible(&rows[1]),
                vec![(known.parent().unwrap().display().to_string(), 10_000)]
            );
            assert!(
                !quiz_prompt(&rig).contains("mcp__vigil__quiz"),
                "consumed crossing remains consumed"
            );
            // A new epoch cannot borrow the previous epoch's good size.
            if provider == CLAUDE {
                append(
                    &rig.transcript,
                    json!({"type":"user","isCompactSummary":true,"message":{"content":"compact"}}),
                );
            } else {
                append(&rig.transcript, json!({"type":"compacted","payload":{}}));
            }
            if provider == CLAUDE {
                append(
                    &rig.transcript,
                    json!({"type":"assistant","message":{"usage":{"input_tokens":0}}}),
                );
            } else {
                codex_usage(&rig, json!(0), 0, 0, 0);
            }
            quiz_prompt(&rig);
            assert_eq!(quiz_claims(&rig), rows, "no good size in the new epoch");
        }
    }
}

fn correction_lines(output: &str) -> String {
    // Claude PreCompact carries raw summary text, so its lines are read directly.
    let value: Value = serde_json::from_str(output).unwrap_or(Value::Null);
    let text = if value.is_null() {
        output
    } else {
        value["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap_or("")
    };
    text.lines()
        .filter(|line| line.starts_with("vigil quiz:"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn quiz_correction_events_age_and_busy_ledger_leave_pending_work() {
    // why: W5/S4; budget extension separates the three allowed correction events from lifecycle events and stale rows.
    // proves: CLAIM(quiz-correction-event-age-lock)
    // catches: correct on PreCompact or Stop, deliver old rows or consume a correction while the ledger is busy.
    // reaches: when forbidden events or a busy ledger run first, a subsequent allowed event still delivers once.
    for event in [
        "UserPromptSubmit",
        "PostToolUse",
        "SessionStart",
        "PreCompact",
        "PostCompact",
        "Stop",
        "busy",
        "old",
    ] {
        let rig = quiz_rig(CLAUDE);
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        let actual_event = if matches!(event, "busy" | "old") {
            "PostToolUse"
        } else {
            event
        };
        let mut payload = rig.event("PostToolUse", None);
        payload["hook_event_name"] = json!(actual_event);
        if actual_event == "SessionStart" {
            payload["source"] = json!("startup");
        }
        let saved = fs::read(rig.sandbox.state_root().join("hook-claims.json")).unwrap();
        let baseline = rig.hook(&payload);
        fs::write(rig.sandbox.state_root().join("hook-claims.json"), saved).unwrap();
        correction_result(&rig, "t3");
        if event == "old" {
            let path = rig.sandbox.state_root().join("quiz-results.jsonl");
            let mut row: Value =
                serde_json::from_str(fs::read_to_string(&path).unwrap().trim()).unwrap();
            let stamp = (Utc::now() - TimeDelta::hours(25)).to_rfc3339();
            row["finished_at"] = json!(stamp);
            row["ended_at"] = json!(stamp);
            fs::write(path, format!("{row}\n")).unwrap();
        }
        let locks = if event == "busy" {
            hook_ledger_locks(&rig)
        } else {
            vec![]
        };
        let output = rig.hook(&payload);
        drop(locks);
        if matches!(event, "UserPromptSubmit" | "PostToolUse" | "SessionStart") {
            assert_eq!(
                correction_lines(&output),
                include_str!("fixtures/quiz/correction.txt").trim_end(),
                "{event}"
            );
            // tq: allow absence-no-control The preceding complete correction golden is the positive control through correction_lines.
            assert_eq!(correction_lines(&rig.hook(&payload)), "");
        } else {
            assert_eq!(correction_lines(&output), "", "{event}");
            if !matches!(event, "busy" | "old") {
                assert_eq!(
                    output, baseline,
                    "forbidden event output unchanged: {event}"
                );
            }
            let next = rig.hook(&rig.event("PostToolUse", None));
            if event == "old" {
                assert_eq!(correction_lines(&next), "");
                correction_result(&rig, "t3");
                assert_eq!(
                    correction_lines(&rig.hook(&rig.event("PostToolUse", None))),
                    include_str!("fixtures/quiz/correction.txt").trim_end()
                );
            } else {
                assert_eq!(
                    correction_lines(&next),
                    include_str!("fixtures/quiz/correction.txt").trim_end(),
                    "pending after {event}"
                );
            }
        }
    }
}

#[test]
fn quiz_two_misses_preserve_row_order_and_racing_hooks_emit_once() {
    // why: W7/W8; budget extension uses two processes and an asymmetric two-miss row to expose duplicate and order errors.
    // proves: CLAIM(quiz-correction-race-order)
    // catches: emit only one miss, combine misses on one line, sort skills or emit in both racing hook processes.
    // reaches: when prompt and tool race on a two-miss result, exactly one output holds the two ordered golden lines.
    let rig = quiz_rig(CLAUDE);
    quiz_turn(&rig, 10_000);
    quiz_prompt(&rig);
    append(
        &rig.sandbox.state_root().join("quiz-results.jsonl"),
        json!({
        "quiz_id":"two-misses","thread":SESSION,"provider":"claude","state":"done","finished_at":Utc::now().to_rfc3339(),
        "misses":[{"skill":"/z","part":"first","suggestion":"Change first."},{"skill":"/a","part":"second","suggestion":"Change second."}]}),
    );
    let prompt = rig.event("UserPromptSubmit", None);
    let tool = rig.event("PostToolUse", None);
    let locks = hook_ledger_locks(&rig);
    let a = rig.spawn_hook(&prompt);
    let b = rig.spawn_hook(&tool);
    drop(locks);
    let mut outputs = [
        correction_lines(&rig.complete_hook(a, &prompt)),
        correction_lines(&rig.complete_hook(b, &tool)),
    ];
    outputs.sort();
    assert_eq!(
        outputs,
        [
            "",
            "vigil quiz: you missed part of skill /z: first. Reread its SKILL.md before continuing.\nvigil quiz: you missed part of skill /a: second. Reread its SKILL.md before continuing."
        ]
    );
    // tq: allow absence-no-control The preceding two-output golden requires both correction lines through correction_lines.
    assert_eq!(correction_lines(&rig.hook(&tool)), "");
}

#[test]
fn quiz_instruction_prompt_marks_fork_before_take_and_survives_band_crossing() {
    // why: S1/8a; budget extension exercises prefixed T3 text before the model can take or search for a tool.
    // proves: CLAIM(quiz-pretake-fork-mark)
    // catches: match only an exact prompt, wait for taken or forget the fork mark on the next PostToolUse.
    // reaches: when a foreign prompt contains a live T3 instruction, its next cross-band tool hook remains silent.
    let rig = quiz_rig(CLAUDE);
    quiz_turn(&rig, 10_000);
    quiz_skill(&rig, "pretake");
    quiz_prompt(&rig);
    let ledger_path = rig.sandbox.state_root().join("hook-claims.json");
    let saved = fs::read(&ledger_path).unwrap();
    quiz_turn(&rig, 900_000);
    let id = "0123456789abcdef0123456789abcdef";
    let row = json!({"quiz_id":id,"thread":SESSION,"provider":"claude","state":"started","mode":"t3","t3_thread":"main-thread","started_at":Utc::now().to_rfc3339()});
    append(
        &rig.sandbox.state_root().join("quiz-results.jsonl"),
        row.clone(),
    );
    let mut payload = rig.event("UserPromptSubmit", None);
    payload["session_id"] = json!(FOREIGN);
    payload["prompt"] = json!(format!(
        "[T3 Code: agent sent this]\nCall mcp__vigil__quiz with quiz_id \"{id}\".\nTrailing text."
    ));
    let expected = quiz_fork_hook(&rig, &payload);
    fs::write(&ledger_path, &saved).unwrap();
    fs::write(rig.sandbox.state_root().join("quiz-claims.jsonl"), "").unwrap();
    assert_eq!(rig.hook(&payload), expected, "silence before take");
    assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
    let ledger: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
    assert!(
        ledger[format!("{CLAUDE}:{FOREIGN}")]["quiz"].is_null(),
        "fork marking must not observe quiz state"
    );
    quiz_turn(&rig, 950_000);
    let mut tool = rig.event("PostToolUse", None);
    tool["session_id"] = json!(FOREIGN);
    assert_eq!(rig.hook(&tool), quiz_fork_hook(&rig, &tool));
    assert_eq!(quiz_claims(&rig), Vec::<Value>::new());
    // Parent instruction is a positive control: the copied high-context parent still emits ordinary advice.
    fs::write(&ledger_path, &saved).unwrap();
    payload["session_id"] = json!(SESSION);
    assert_ne!(
        rig.hook(&payload),
        expected,
        "claim thread must remain ordinary"
    );
}

#[test]
fn quiz_pretake_mark_requires_live_started_t3_and_exact_instruction() {
    // why: S1/8a; budget extension proves similar prose, expired and terminal ids cannot silently disable ordinary hooks.
    // proves: CLAIM(quiz-pretake-match-gates)
    // catches: mark forks from an approximate prefix, any old row or a terminal/headless result.
    // reaches: when the exact live instruction exists the hook is silent; each invalid variant retains ordinary advice.
    for case in [
        "live",
        "expired",
        "done",
        "taken",
        "headless",
        "near-text",
        "unknown",
    ] {
        let rig = quiz_rig(CLAUDE);
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        quiz_turn(&rig, 900_000);
        let mut row = json!({"quiz_id":"mark-gates","thread":SESSION,"provider":"claude","state":"started","mode":"t3","started_at":Utc::now().to_rfc3339()});
        if matches!(case, "done" | "taken") {
            append(
                &rig.sandbox.state_root().join("quiz-results.jsonl"),
                row.clone(),
            );
            row["state"] = json!(case);
        }
        if case == "expired" {
            row["started_at"] = json!((Utc::now() - TimeDelta::hours(2)).to_rfc3339());
        }
        if case == "headless" {
            row.as_object_mut().unwrap().remove("mode");
        }
        append(&rig.sandbox.state_root().join("quiz-results.jsonl"), row);
        let mut payload = rig.event("UserPromptSubmit", None);
        payload["session_id"] = json!(FOREIGN);
        payload["prompt"] = json!(match case {
            "near-text" => "Call mcp__vigil__quiz with quiz_id \"mark-gates\"",
            "unknown" => "Call mcp__vigil__quiz with quiz_id \"unknown\".",
            _ => "Call mcp__vigil__quiz with quiz_id \"mark-gates\".",
        });
        let output = rig.hook(&payload);
        if case == "live" {
            assert_eq!(output, "{}");
        } else {
            assert_ne!(output, "{}", "{case} retains ordinary high-context output");
        }
    }
}

#[test]
fn quiz_taken_scan_obeys_row_and_byte_bounds() {
    // why: W9/S6; budget extension puts the only taken evidence on both sides of each explicit bounded-read limit.
    // proves: CLAIM(quiz-hook-results-bound)
    // catches: scan only three rows, scan all rows or read taken evidence beyond the last 256 KiB.
    // reaches: when taken evidence is inside both bounds the hook is silent; outside either bound ordinary advice returns.
    for case in ["inside", "rows-outside", "bytes-outside"] {
        let rig = quiz_rig(CLAUDE);
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        quiz_turn(&rig, 900_000);
        let path = rig.sandbox.state_root().join("quiz-results.jsonl");
        append(
            &path,
            json!({"quiz_id":"bound-take","thread":SESSION,"state":"taken","mode":"t3","session":FOREIGN,"t3_thread":"fork"}),
        );
        let fillers = match case {
            "rows-outside" => 256,
            "bytes-outside" => 4,
            _ => 255,
        };
        for i in 0..fillers {
            append(
                &path,
                json!({"quiz_id":format!("filler-{i}"),"state":"done","thread":"unrelated"}),
            );
        }
        if case == "bytes-outside" {
            append(
                &path,
                json!({"quiz_id":"large","state":"done","padding":"x".repeat(256*1024)}),
            );
        }
        let mut payload = rig.event("PostToolUse", None);
        payload["session_id"] = json!(FOREIGN);
        let output = rig.hook(&payload);
        if case == "inside" {
            assert_eq!(output, "{}");
        } else {
            assert_ne!(
                output, "{}",
                "{case}: taken evidence outside the bound is invisible"
            );
        }
    }
}

#[test]
fn quiz_no_prefix_and_no_correction_event_never_reads_results() {
    // why: S6; budget extension uses a FIFO with no writer: opening results would block beyond the hook deadline.
    // proves: CLAIM(quiz-hook-no-unneeded-results-read)
    // catches: open the results log on every hook even without a fork prefix or a correction-capable event.
    // reaches: when a FIFO makes the results file unreadable, a no-prefix Stop hook returns its exact baseline.
    let rig = quiz_rig(CLAUDE);
    quiz_turn(&rig, 10_000);
    quiz_prompt(&rig);
    let mut payload = rig.event("PostToolUse", None);
    payload["hook_event_name"] = json!("Stop");
    payload["prompt"] = json!("ordinary text with no quiz instruction");
    let baseline = rig.hook(&payload);
    let path = rig.sandbox.state_root().join("quiz-results.jsonl");
    let status = Command::new("mkfifo").arg(&path).status().unwrap();
    assert!(status.success());
    assert_eq!(
        rig.hook(&payload),
        baseline,
        "no results open on ineligible hook"
    );
    fs::remove_file(path).unwrap();
    correction_result(&rig, "t3");
    assert_eq!(
        correction_lines(&rig.hook(&rig.event("PostToolUse", None))),
        include_str!("fixtures/quiz/correction.txt").trim_end(),
        "positive control: allowed hooks read pending results"
    );
}

#[test]
fn quiz_subagent_hooks_leave_parent_correction_pending() {
    // why: Amendment 3; budget extension covers corrections, not just subagent band claims.
    // proves: CLAIM(quiz-subagent-correction)
    // catches: deliver or consume the parent's correction from agent_id or isSidechain hooks.
    // reaches: when either subagent signal precedes the parent hook, the parent receives its correction once.
    for signal in [json!({"agent_id":"worker-1"}), json!({"isSidechain":true})] {
        let rig = quiz_rig(CLAUDE);
        quiz_turn(&rig, 10_000);
        quiz_prompt(&rig);
        correction_result(&rig, "t3");
        let parent = rig.event("PostToolUse", None);
        let mut child = parent.clone();
        child
            .as_object_mut()
            .unwrap()
            .extend(signal.as_object().unwrap().clone());
        // tq: allow absence-no-control The following parent hook pins the full positive correction golden.
        assert_eq!(
            correction_lines(&rig.hook(&child)),
            "",
            "subagent must leave delivery pending"
        );
        assert_eq!(
            correction_lines(&rig.hook(&parent)),
            include_str!("fixtures/quiz/correction.txt").trim_end()
        );
        assert_eq!(
            correction_lines(&rig.hook(&parent)),
            "",
            "parent retry must remain consumed"
        );
    }
}

#[test]
fn quiz_correction_cap_retains_ids_and_expiry_frees_capacity() {
    // why: Amendment 3; budget extension exercises the 64-id boundary and pruning through shipped hooks.
    // proves: CLAIM(quiz-correction-cap-pruning)
    // catches: evict live delivered ids at capacity, drop the overflow, or clear retained ids on expiry.
    // reaches: when 65 live corrections fill the ledger, expiry of one delivered id permits only the pending one.
    let rig = quiz_rig(CLAUDE);
    quiz_turn(&rig, 10_000);
    quiz_prompt(&rig);
    let path = rig.sandbox.state_root().join("quiz-results.jsonl");
    let stamp = Utc::now().to_rfc3339();
    let mut rows: Vec<Value> = (0..65).map(|i| json!({
        "quiz_id":format!("cap-{i:02}"), "thread":SESSION, "provider":"claude",
        "state":"done", "mode":"t3", "finished_at":stamp,
        "misses":[{"skill":"/fixture/a-first", "part":format!("cap part {i:02}"), "suggestion":"Clarify this rule."}]
    })).collect();
    for row in &rows {
        append(&path, row.clone());
    }
    let payload = rig.event("PostToolUse", None);
    let first = correction_lines(&rig.hook(&payload));
    let expected: std::collections::BTreeSet<String> = (0..65).map(|i| format!(
        "vigil quiz: you missed part of skill /fixture/a-first: cap part {i:02}. Reread its SKILL.md before continuing."
    )).collect();
    let delivered: std::collections::BTreeSet<String> = first.lines().map(str::to_owned).collect();
    assert_eq!(first.lines().count(), 64, "exactly 64 live ids fit");
    assert_eq!(delivered.len(), 64, "no duplicate delivery");
    assert!(
        delivered.is_subset(&expected),
        "complete correction lines must match the contract"
    );
    let ledger_path = rig.sandbox.state_root().join("hook-claims.json");
    let ledger: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
    let ids: Vec<String> = ledger
        .as_object()
        .unwrap()
        .values()
        .flat_map(|entry| entry["corrected"].as_array().unwrap().iter())
        .map(|id| id.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids.len(), 64, "ledger must retain all 64 delivered ids");
    // tq: allow absence-no-control The first hook above delivers exactly 64 complete correction lines.
    assert_eq!(
        correction_lines(&rig.hook(&payload)),
        "",
        "full ledger must not replay live ids"
    );
    let expired = ids[0].clone();
    let pending = expected.difference(&delivered).next().unwrap().clone();
    for row in &mut rows {
        if row["quiz_id"] == expired {
            row["finished_at"] = json!((Utc::now() - TimeDelta::hours(25)).to_rfc3339());
        }
    }
    fs::write(
        &path,
        rows.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    assert_eq!(
        correction_lines(&rig.hook(&payload)),
        pending,
        "expiry admits only the previously pending correction"
    );
    let ledger: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
    let retained: Vec<String> = ledger
        .as_object()
        .unwrap()
        .values()
        .flat_map(|entry| entry["corrected"].as_array().unwrap().iter())
        .map(|id| id.as_str().unwrap().to_owned())
        .collect();
    let mut expected_ids: Vec<String> = (0..65)
        .map(|i| format!("cap-{i:02}"))
        .filter(|id| id != &expired)
        .collect();
    let mut retained = retained;
    retained.sort();
    expected_ids.sort();
    assert_eq!(
        retained, expected_ids,
        "prune only expired id; preserve retained ids and record overflow"
    );
    assert_eq!(
        correction_lines(&rig.hook(&payload)),
        "",
        "retained corrections never replay after pruning"
    );
}
