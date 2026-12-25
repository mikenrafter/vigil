//! Role/cap policy through the shipped CLI and MCP, independent of quota readings.
mod common;

use common::*;
use rmcp::{ServiceExt, model::CallToolRequestParams, transport::TokioChildProcess};
use serde_json::{Value, json};
use std::{fs, path::PathBuf, time::Duration};

struct Rig(Sandbox);

impl Rig {
    fn new() -> Self {
        let rig = Self(Sandbox::new());
        rig.config(&policy());
        fs::write(rig.advisories(), "").unwrap();
        rig.run(&["hold", "--id", "first", "--orchestrator", "false"]);
        rig.run(&["hold", "--id", "second", "--orchestrator", "false"]);
        rig
    }

    fn advisories(&self) -> PathBuf {
        self.0.dir.path().join("config/vigil/advisories.toml")
    }

    fn command(&self) -> std::process::Command {
        let mut command = self.0.command();
        command.env("VIGIL_ADVISORIES_FILE", self.advisories());
        command
    }

    fn path(&self) -> PathBuf {
        self.0.dir.path().join("config/vigil/dispatch-roles.json")
    }

    fn config(&self, value: &Value) {
        fs::create_dir_all(self.path().parent().unwrap()).unwrap();
        fs::write(self.path(), value.to_string()).unwrap();
    }

    fn run(&self, args: &[&str]) -> Value {
        let mut command = self.command();
        command.args(args);
        let output = output_within(command, Duration::from_secs(20));
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        stdout_json(&output)
    }

    fn add(&self, hold: &str, label: &str, meta: &[&str]) -> Value {
        let mut args = vec!["hold", "add", "--no-estimate", "fixture: estimate outside this test", hold, "--for", "none", "--label", label];
        for entry in meta {
            args.extend(["--meta", *entry]);
        }
        self.run(&args)
    }

    fn snapshot(&self) -> Value {
        self.run(&["advice", "--json"])
    }
}

fn policy() -> Value {
    json!({"roles": {
        "implementation": ["sonnet", "sol"], "red": ["sol", "sonnet"],
        "green": ["sonnet", "sol"], "fix": ["sonnet", "sol"],
        "review": ["opus", "fable", "neon", "sol"]
    }, "caps": {"claude-worker": 1, "claude-reviewer": 1}})
}

// Ignore timestamps and label-list order: neither is part of the dispatch policy contract.
fn entries(report: &Value) -> Vec<(String, String)> {
    let mut entries: Vec<_> = report["advice"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|entry| {
            let id = entry["id"].as_str().unwrap().to_owned();
            let mut message = entry["message"].as_str().unwrap().to_owned();
            if id.starts_with("cap-") {
                let (prefix, rest) = message.split_once(" are live (").unwrap();
                let (labels, suffix) = rest.split_once("), cap ").unwrap();
                let mut labels: Vec<_> = labels.split(", ").collect();
                labels.sort();
                message = format!("{prefix} are live ({}), cap {suffix}", labels.join(", "));
            }
            (id, message)
        })
        .collect();
    entries.sort();
    entries
}

fn ids(report: &Value) -> Vec<String> {
    entries(report).into_iter().map(|(id, _)| id).collect()
}

fn role(label: &str, model: &str, kind: &str, allowed: &str) -> (String, String) {
    (
        format!("role-{label}"),
        format!(
            "{label}: {kind} runs go to {allowed} here, not {model}. Stop the run and hand it to one of those, or record the owner's exception."
        ),
    )
}

#[test]
fn owners_two_opus_workers_warn_across_holds_without_refusing_dispatch() {
    // why: reproduces pilot12-implement plus vigil-calibrator; a local-hold count misses the incident.
    // proves: CLAIM(dispatch-role-cap)
    // catches: checking only the candidate's hold, or refusing instead of returning advice.
    let rig = Rig::new();
    rig.add(
        "first",
        "pilot12-implement",
        &["model=opus", "kind=implementation"],
    );
    let added = rig.add(
        "second",
        "vigil-calibrator",
        &["model=opus", "kind=implementation"],
    );
    assert_eq!(entries(&added), vec![
        ("cap-claude-worker".into(), "vigil-calibrator: 2 Claude workers are live (pilot12-implement, vigil-calibrator), cap 1. Queue this run or stop one.".into()),
        role("vigil-calibrator", "opus", "implementation", "sonnet, sol"),
    ]);
    assert_eq!(
        rig.run(&["status", "second"])["items"][0]["label"],
        "vigil-calibrator"
    );
}

#[test]
fn role_rules_use_config_and_case_insensitive_model_families() {
    // why: model aliases must obey the configured table, including an edited table rather than hardcoded roles.
    // proves: CLAIM(dispatch-role-cap)
    // catches: exact-model matching, case-sensitive matching, or hardcoding Opus as forbidden.
    for model in ["opus", "ClAuDe-OpUs-5-5"] {
        let rig = Rig::new();
        let meta = format!("model={model}");
        let denied = rig.add("first", "candidate", &[&meta, "kind=implementation"]);
        assert_eq!(
            entries(&denied),
            vec![role("candidate", model, "implementation", "sonnet, sol")]
        );
        rig.run(&["hold", "done", "first", "candidate"]);
        let mut config = policy();
        config["roles"]["implementation"] = json!(["opus"]);
        rig.config(&config);
        assert_eq!(
            entries(&rig.add("first", "allowed", &[&meta, "kind=implementation"])),
            vec![]
        );
        let rejected = rig.add(
            "second",
            "sol-worker",
            &["model=GpT-6.1-SoL", "kind=implementation"],
        );
        assert_eq!(
            entries(&rejected),
            vec![role("sol-worker", "GpT-6.1-SoL", "implementation", "opus")]
        );
    }
}

#[test]
fn only_claude_pool_items_consume_claude_caps() {
    // why: counting Codex/Gemini or Claude models hosted on Antigravity causes false alarms.
    // proves: CLAIM(dispatch-role-cap)
    // catches: counting every worker, or assigning the cap pool by model while ignoring harness.
    let rig = Rig::new();
    rig.add("first", "codex", &["model=gpt-6.1-sol", "kind=green"]);
    rig.add("first", "gemini", &["model=gemini-3-pro", "kind=green"]);
    rig.add(
        "first",
        "agy-claude",
        &[
            "model=claude-sonnet-5-5",
            "harness=antigravity",
            "kind=green",
        ],
    );
    let alone = rig.add("second", "first-claude", &["model=sonnet", "kind=green"]);
    let over = rig.add("second", "second-claude", &["model=sonnet", "kind=green"]);
    assert_eq!(entries(&alone), vec![]);
    assert_eq!(entries(&over), vec![("cap-claude-worker".into(), "second-claude: 2 Claude workers are live (first-claude, second-claude), cap 1. Queue this run or stop one.".into())]);
}

#[test]
fn reviewer_cap_is_separate_from_worker_cap() {
    // why: one worker and one reviewer are permitted; two reviewers need their own cap advice.
    // proves: CLAIM(dispatch-role-cap)
    // catches: a single combined Claude counter or classifying review as worker.
    let rig = Rig::new();
    rig.add("first", "worker", &["model=sonnet", "kind=green"]);
    let first = rig.add("second", "review-a", &["model=opus", "kind=review"]);
    let second = rig.add("first", "review-b", &["model=fable", "kind=review"]);
    assert_eq!(entries(&first), vec![]);
    assert_eq!(entries(&second), vec![("cap-claude-reviewer".into(), "review-b: 2 Claude reviewers are live (review-a, review-b), cap 1. Queue this run or stop one.".into())]);
}

#[test]
fn every_configured_nonreview_kind_is_a_worker() {
    // why: red/green/fix must not bypass a cap limited accidentally to implementation.
    // proves: CLAIM(dispatch-role-cap)
    // catches: counting only implementation items as workers.
    for kind in ["implementation", "red", "green", "fix", "research"] {
        let rig = Rig::new();
        let mut config = policy();
        config["roles"]["research"] = json!(["sonnet"]);
        rig.config(&config);
        rig.add(
            "first",
            "existing",
            &["model=sonnet", "kind=implementation"],
        );
        let meta = format!("kind={kind}");
        let added = rig.add("second", "candidate", &["model=sonnet", &meta]);
        assert_eq!(
            ids(&added),
            vec!["cap-claude-worker"],
            "kind={kind}: {added}"
        );
    }
}

#[test]
fn completed_items_stop_counting_immediately() {
    // why: hold done must release capacity without waiting for a poll or process restart.
    // proves: CLAIM(dispatch-role-cap)
    // catches: counting done items or retaining a stale cap snapshot.
    let rig = Rig::new();
    rig.add("first", "old", &["model=sonnet", "kind=green"]);
    let over = rig.add("second", "live", &["model=sonnet", "kind=green"]);
    rig.run(&["hold", "done", "first", "old"]);
    let after_done = rig.snapshot();
    let over_again = rig.add("first", "next", &["model=sonnet", "kind=green"]);
    assert_eq!(ids(&over), vec!["cap-claude-worker"]);
    assert_eq!(entries(&after_done), vec![]);
    assert_eq!(
        entries(&over_again),
        vec![(
            "cap-claude-worker".into(),
            "next: 2 Claude workers are live (live, next), cap 1. Queue this run or stop one."
                .into()
        )]
    );
}

#[test]
fn explicit_owner_exception_skips_both_checks_and_echoes_reason_once() {
    // why: the owner's exception must be explicit, visible, and local to the new run.
    // proves: CLAIM(dispatch-role-cap)
    // catches: ignoring the exception, suppressing only role advice, or echoing the reason twice.
    let rig = Rig::new();
    rig.add(
        "first",
        "pilot12-implement",
        &["model=opus", "kind=implementation"],
    );
    let normal = rig.add("second", "normal", &["model=opus", "kind=implementation"]);
    rig.run(&["hold", "done", "second", "normal"]);
    let excepted = rig.add(
        "second",
        "vigil-calibrator",
        &[
            "model=opus",
            "kind=implementation",
            "role-exception=owner-Q-20",
        ],
    );
    assert_eq!(ids(&normal), vec!["cap-claude-worker", "role-normal"]);
    let advice = entries(&excepted);
    assert_eq!(advice.len(), 1, "one exception acknowledgement: {excepted}");
    assert_eq!(
        advice
            .iter()
            .filter(|(id, _)| id == "role-vigil-calibrator" || id.starts_with("cap-"))
            .count(),
        0,
        "{excepted}"
    );
    assert_eq!(
        advice
            .iter()
            .map(|(_, message)| message.matches("owner-Q-20").count())
            .sum::<usize>(),
        1,
        "{excepted}"
    );
}

#[test]
fn missing_config_or_unknown_metadata_is_silent() {
    // why: absent knowledge must not guess a role or count an unclassifiable run.
    // proves: CLAIM(dispatch-role-cap)
    // catches: defaulting missing model/kind to Claude implementation, or guessing unknown names.
    for meta in [
        vec![],
        vec!["model=opus"],
        vec!["kind=implementation"],
        vec!["model=mystery-9000", "kind=implementation"],
        vec!["model=opus", "kind=unlisted"],
    ] {
        let rig = Rig::new();
        rig.add("first", "existing", &["model=sonnet", "kind=green"]);
        assert_eq!(
            entries(&rig.add("second", "unknown", &meta)),
            vec![],
            "meta={meta:?}"
        );
        let known = rig.add("second", "known", &["model=opus", "kind=implementation"]);
        assert_eq!(
            entries(&known),
            vec![
                ("cap-claude-worker".into(), "known: 2 Claude workers are live (existing, known), cap 1. Queue this run or stop one.".into()),
                role("known", "opus", "implementation", "sonnet, sol"),
            ],
            "unknown item must not count: {known}"
        );
    }
    let rig = Rig::new();
    fs::remove_file(rig.path()).unwrap();
    assert_eq!(
        entries(&rig.add("first", "no-config", &["model=opus", "kind=implementation"])),
        vec![]
    );
    assert_eq!(
        entries(&rig.add(
            "second",
            "no-config-peer",
            &["model=opus", "kind=implementation"]
        )),
        vec![]
    );
    rig.config(&policy());
    assert_eq!(
        ids(&rig.add(
            "second",
            "configured",
            &["model=opus", "kind=implementation"]
        )),
        vec!["cap-claude-worker", "role-configured"]
    );
}

#[test]
fn broken_config_reports_one_unavailable_entry_and_still_adds_item() {
    // why: parse, schema, and type failures must be visible once instead of silent policy loss.
    // proves: CLAIM(dispatch-role-cap)
    // catches: silently ignoring invalid config or accepting unknown top-level fields.
    for broken in [
        "{",
        r#"{"roles":{},"caps":{},"typo":true}"#,
        r#"{"roles":{"implementation":"sol"},"caps":{}}"#,
        r#"{"roles":{},"caps":{"claude-worker":-1}}"#,
    ] {
        let rig = Rig::new();
        fs::write(rig.path(), broken).unwrap();
        let report = rig.add("first", "candidate", &["model=opus", "kind=implementation"]);
        assert!(
            report["advice"].is_array(),
            "broken config must produce advice: {report}"
        );
        let advice = report["advice"].as_array().unwrap();
        assert_eq!(advice.len(), 1, "{report}");
        assert_eq!(advice[0]["kind"], "unavailable", "{report}");
        let message = advice[0]["message"].as_str().unwrap();
        let reason = message
            .split_once("dispatch-roles unavailable: ")
            .expect("named config error")
            .1;
        assert!(!reason.trim().is_empty(), "{report}");
        assert_eq!(
            rig.run(&["status", "first"])["items"][0]["label"],
            "candidate"
        );
    }
}

#[test]
fn advice_snapshot_repeats_role_and_cap_entries_for_all_open_items() {
    // why: hook readers need the same actionable facts as dispatch, with no once-only consumption.
    // proves: CLAIM(dispatch-role-cap)
    // catches: only wiring hold add, snapshotting only one hold, or consuming snapshot advice.
    let rig = Rig::new();
    rig.add("first", "alpha", &["model=opus", "kind=implementation"]);
    rig.add("second", "beta", &["model=opus", "kind=implementation"]);
    let expected = vec![
        (
            "cap-claude-worker".into(),
            "alpha: 2 Claude workers are live (alpha, beta), cap 1. Queue this run or stop one."
                .into(),
        ),
        (
            "cap-claude-worker".into(),
            "beta: 2 Claude workers are live (alpha, beta), cap 1. Queue this run or stop one."
                .into(),
        ),
        role("alpha", "opus", "implementation", "sonnet, sol"),
        role("beta", "opus", "implementation", "sonnet, sol"),
    ];
    assert_eq!(entries(&rig.snapshot()), expected);
    assert_eq!(entries(&rig.snapshot()), expected);
    rig.run(&["hold", "done", "first", "alpha"]);
    assert_eq!(
        entries(&rig.snapshot()),
        vec![role("beta", "opus", "implementation", "sonnet, sol")]
    );
}

#[tokio::test]
async fn cli_and_mcp_dispatch_role_cap_advice_match_literal_contract() {
    // why: both dispatch transports must reach the same policy, anchored to the owner's incident.
    // proves: CLAIM(dispatch-transport-parity), CLAIM(dispatch-role-cap)
    // catches: dropping role/cap advice in either CLI or MCP serialization.
    let rig = Rig::new();
    rig.add("first", "existing", &["model=opus", "kind=implementation"]);
    let cli = rig.add(
        "second",
        "candidate",
        &["model=opus", "kind=implementation"],
    );
    rig.run(&["hold", "done", "second", "candidate"]);
    // Use a fresh destination hold to reuse the same label after its CLI completion.
    rig.run(&["hold", "--id", "third", "--orchestrator", "false"]);
    let transport = TokioChildProcess::new({
        let mut command = rig.0.tokio_command();
        command
            .arg("mcp")
            .env("VIGIL_ADVISORIES_FILE", rig.advisories());
        command
    })
    .unwrap();
    let client = ().serve(transport).await.unwrap();
    let args = json!({"watch_id":"third", "for":"none", "label":"candidate",
        "meta":{"model":"opus", "kind":"implementation"}});
    let reply = client
        .peer()
        .call_tool(
            CallToolRequestParams::new("hold_add")
                .with_arguments(args.as_object().unwrap().clone()),
        )
        .await
        .unwrap();
    client.cancel().await.unwrap();
    assert_ne!(reply.is_error, Some(true), "{reply:?}");
    let mcp: Value = serde_json::from_str(&reply.content[0].as_text().unwrap().text).unwrap();
    let expected = vec![
        ("cap-claude-worker".into(), "candidate: 2 Claude workers are live (candidate, existing), cap 1. Queue this run or stop one.".into()),
        role("candidate", "opus", "implementation", "sonnet, sol"),
    ];
    assert_eq!(entries(&cli), expected);
    assert_eq!(entries(&mcp), expected);
}

#[test]
fn configured_cap_boundary_and_home_fallback_are_respected() {
    // why: the policy is operator-owned; neither cap=1 nor the XDG path may be hardcoded.
    // proves: CLAIM(dispatch-role-cap)
    // catches: hardcoding the cap, advising at equality, or ignoring ~/.config when XDG is absent.
    let rig = Rig::new();
    let mut config = policy();
    config["caps"]["claude-worker"] = json!(2);
    let fallback = rig.0.home().join(".config/vigil/dispatch-roles.json");
    fs::create_dir_all(fallback.parent().unwrap()).unwrap();
    fs::write(fallback, config.to_string()).unwrap();
    // XDG config still has cap=1: it must win over the fallback's cap=2.
    rig.add("first", "alpha", &["model=sonnet", "kind=green"]);
    assert_eq!(
        ids(&rig.add("second", "beta", &["model=sonnet", "kind=green"])),
        vec!["cap-claude-worker"]
    );
    let mut command = rig.command();
    command
        .env_remove("XDG_CONFIG_HOME")
        .args(["advice", "--json"]);
    let at_cap = output_within(command, Duration::from_secs(20));
    assert!(at_cap.status.success());
    assert_eq!(entries(&stdout_json(&at_cap)), vec![]);
    rig.config(&config);
    let above = rig.add("second", "gamma", &["model=sonnet", "kind=green"]);
    assert_eq!(entries(&above), vec![("cap-claude-worker".into(), "gamma: 3 Claude workers are live (alpha, beta, gamma), cap 2. Queue this run or stop one.".into())]);
}
