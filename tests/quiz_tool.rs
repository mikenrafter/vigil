//! Cross-process quiz contracts. Provider executables are fixture scripts only.
mod common;

use common::{Sandbox, finish_within, output_within};
use rmcp::{ServiceExt, model::CallToolRequestParams, transport::TokioChildProcess};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
use vigil::testing::{ScriptedJudge, default_config, write_script};

const ID: &str = "0123456789abcdef0123456789abcdef";
const THREAD: &str = "00000000-0000-4000-8000-000000000042";

fn write(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn rows(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn save_rows(path: &Path, entries: &[Value]) {
    write(
        path,
        &entries
            .iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    );
}

fn claim(provider: &str) -> Value {
    json!({"quiz_id":ID,"thread":THREAD,"provider":provider,"epoch":"0","band":200000,
        "measured_tokens":218765,"outcome":"triggered","catchup":false,"evicted_reads":0,
        "eligible_skills":[{"skill_dir":"/fixture/z-last","read_tokens":9876},
                           {"skill_dir":"/fixture/a-first","read_tokens":17345}]})
}

fn fixture(provider: &str) -> Sandbox {
    let sandbox = Sandbox::new();
    let transcript = sandbox.input("session.jsonl");
    let entries = if provider == "claude" {
        vec![
            json!({"type":"assistant","cwd":sandbox.cwd2(),"message":{"role":"assistant",
            "model":"old-model","usage":{"input_tokens":1000},"content":[]}}),
            json!({"type":"assistant","cwd":sandbox.cwd2(),"message":{"role":"assistant",
            "model":"fixture-latest-model","usage":{"input_tokens":5000},"content":[]}}),
            json!({"type":"user","cwd":sandbox.cwd2(),"message":{"content":"fixture"}}),
        ]
    } else {
        vec![
            json!({"type":"session_meta","payload":{"id":THREAD,"cwd":sandbox.cwd2(),
            "source":"vscode","originator":"t3"}}),
            json!({"type":"event_msg","payload":{"type":"token_count","info":{
                "last_token_usage":{"input_tokens":5000}}}}),
        ]
    };
    save_rows(&transcript, &entries);
    let payload = json!({"session_id":THREAD,"transcript_path":transcript,"cwd":sandbox.cwd2(),
        "hook_event_name":"UserPromptSubmit"});
    let mut command = sandbox.command();
    command
        .args([
            "hook",
            "--provider",
            if provider == "claude" {
                "claude-code"
            } else {
                "codex"
            },
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(payload.to_string().as_bytes())
        .unwrap();
    let output = finish_within(child, Duration::from_secs(5));
    assert!(
        output.status.success(),
        "record real hook session: {output:?}"
    );
    save_rows(
        &sandbox.state_root().join("quiz-claims.jsonl"),
        &[claim(provider)],
    );
    sandbox
}

fn install_stub(sandbox: &Sandbox, mode: &str) {
    let script = r#"
printf '%s\0' "$@" > "$QUIZ_CAPTURE/argv"
printf '%s\n' "$VIGIL_QUIZ_FORK" > "$QUIZ_CAPTURE/fork-env"
pwd > "$QUIZ_CAPTURE/cwd"
printf 'launch\n' >> "$QUIZ_CAPTURE/launches"
ps -o pid=,pgid=,sid= -p $$ > "$QUIZ_CAPTURE/process"
cat "$QUIZ_RESULTS" > "$QUIZ_CAPTURE/before"
if read -r line; then printf 'input\n' > "$QUIZ_CAPTURE/stdin"; else printf 'stdin-eof\n' > "$QUIZ_CAPTURE/stdin"; fi
printf 'fork-stderr\n' >&2
case "$QUIZ_MODE" in
 gate) while ! test -e "$QUIZ_CAPTURE/release"; do sleep 0.05; done; cat "$QUIZ_CAPTURE/canned" ;;
 hang) (sleep 3; printf 'escaped\n' > "$QUIZ_CAPTURE/escaped") &
       printf '%s\n' "$!" > "$QUIZ_CAPTURE/descendant"; sleep 30 ;;
 invalid) cat "$QUIZ_CAPTURE/canned" ;;
 garbage) printf 'not a fenced quiz result\n' ;;
 nonzero) cat "$QUIZ_CAPTURE/canned"; exit 23 ;;
 *) cat "$QUIZ_CAPTURE/canned" ;;
esac
"#;
    write_script(&sandbox.input("provider-stub"), script);
    write(
        &sandbox.input("canned"),
        &format!(
            "{}\n",
            json!({"type":"result","session_id":"fork-private-42",
        "result":"Memory first.\n```json\n{\"skills\":[{\"skill_dir\":\"/fixture/z-last\",\"recalled\":[\"rule z\"],\"graded\":[{\"rule\":\"rule z\",\"verdict\":\"kept\"}],\"score\":9},{\"skill_dir\":\"/fixture/a-first\",\"recalled\":[],\"graded\":[{\"rule\":\"rule a\",\"verdict\":\"missed\"}],\"score\":3}]}\n```"})
        ),
    );
    write(&sandbox.input("mode"), mode);
}

fn command(sandbox: &Sandbox) -> Command {
    let mut command = sandbox.command();
    command
        .env("VIGIL_QUIZ_CLAUDE", sandbox.input("provider-stub"))
        .env("VIGIL_QUIZ_CODEX", sandbox.input("provider-stub"))
        .env("QUIZ_CAPTURE", sandbox.input(""))
        .env(
            "QUIZ_RESULTS",
            sandbox.state_root().join("quiz-results.jsonl"),
        )
        .env(
            "QUIZ_MODE",
            fs::read_to_string(sandbox.input("mode")).unwrap(),
        )
        .env(
            "VIGIL_QUIZ_TIMEOUT_S",
            if fs::read_to_string(sandbox.input("mode")).unwrap() == "hang" {
                "1"
            } else {
                "30"
            },
        );
    command
}

fn run(sandbox: &Sandbox) -> std::process::Output {
    let mut command = command(sandbox);
    command.args(["quiz", "run", ID]);
    output_within(command, Duration::from_secs(8))
}

fn terminal(sandbox: &Sandbox) -> Value {
    let entries = rows(&sandbox.state_root().join("quiz-results.jsonl"));
    assert!(
        !entries.is_empty(),
        "vigil quiz run must append a terminal result row"
    );
    entries.last().cloned().unwrap()
}

async fn call(client: &rmcp::service::RunningService<rmcp::RoleClient, ()>, id: &str) -> String {
    let response = client
        .call_tool(
            CallToolRequestParams::new("quiz")
                .with_arguments(json!({"quiz_id":id}).as_object().unwrap().clone()),
        )
        .await;
    assert!(
        response.is_ok(),
        "quiz must be a registered callable MCP tool: {response:?}"
    );
    let response = response.unwrap();
    assert_eq!(response.is_error, Some(false), "quiz response must succeed");
    assert_eq!(response.content.len(), 1);
    response.content[0]
        .as_text()
        .expect("one text block")
        .text
        .clone()
}

#[tokio::test]
async fn quiz_tool_in_process_uses_latest_claim_and_durable_started_state() {
    // why: Behaviour 1–2; newest outcome and durable started state decide without exposing quiz contents.
    // proves: CLAIM(quiz-admission)
    // catches: accept any older triggered row or forget a persisted started record on server restart.
    // reaches: when a latest claim is invalid or already started, the tool admits no new run.
    for case in ["unknown", "empty", "skipped", "superseded", "already"] {
        let sandbox = fixture("claude");
        let mut claims = vec![claim("claude")];
        if case == "empty" || case == "skipped" {
            claims[0]["outcome"] = json!(case);
        }
        if case == "superseded" {
            let mut row = claim("claude");
            row["outcome"] = json!("empty");
            claims.push(row);
        }
        save_rows(&sandbox.state_root().join("quiz-claims.jsonl"), &claims);
        let started = json!({"quiz_id":ID,"state":"started","started_at":"2026-12-23T10:00:00Z"});
        let saved = if case == "already" {
            vec![started]
        } else {
            vec![]
        };
        save_rows(&sandbox.state_root().join("quiz-results.jsonl"), &saved);
        let mut config = default_config();
        config.home = Some(sandbox.home());
        let vigil = vigil::Vigil::new(
            sandbox.state_root(),
            Arc::new(vigil::SystemClock),
            Arc::new(ScriptedJudge::new()),
            config,
        );
        let (server_io, client_io) = tokio::io::duplex(65536);
        let server = tokio::spawn(async move {
            vigil::mcp::VigilServer::new(Arc::new(vigil))
                .serve(server_io)
                .await
                .unwrap()
        });
        let client = ().serve(client_io).await.unwrap();
        let server = server.await.unwrap();
        let id = if case == "unknown" { "absent-id" } else { ID };
        let suffix = if case == "already" {
            "already started"
        } else {
            "unknown"
        };
        assert_eq!(
            call(&client, id).await,
            format!("quiz {id}: {suffix}"),
            "{case}"
        );
        assert_eq!(
            rows(&sandbox.state_root().join("quiz-results.jsonl")),
            saved
        );
        client.cancel().await.unwrap();
        server.waiting().await.unwrap();
    }
}

async fn connect(sandbox: &Sandbox) -> rmcp::service::RunningService<rmcp::RoleClient, ()> {
    let mut spawn = tokio::process::Command::from(command(sandbox));
    spawn.arg("mcp");
    ().serve(TokioChildProcess::new(spawn).unwrap())
        .await
        .unwrap()
}

async fn wait_for(path: &Path) {
    let until = Instant::now() + Duration::from_secs(5);
    while !path.exists() && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(path.exists(), "expected effect {}", path.display());
}

#[tokio::test]
async fn quiz_tool_two_servers_launch_once_detached_and_return_before_fork_finishes() {
    // why: Behaviour 2–3; real server processes contend while the fork is gated, then survive both disconnects.
    // proves: CLAIM(quiz-detached-once)
    // catches: process-local dedup, record after spawning, inherited process group or wait for provider completion.
    // reaches: when two servers receive one triggered id, exactly one provider runs behind a closed gate.
    let sandbox = fixture("claude");
    install_stub(&sandbox, "gate");
    let first = connect(&sandbox).await;
    let second = connect(&sandbox).await;
    let (a, b) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(call(&first, ID), call(&second, ID))
    })
    .await
    .expect("tool must return while provider gate is closed");
    let mut replies = vec![a, b];
    replies.sort();
    assert_eq!(
        replies,
        vec![
            format!("quiz {ID}: already started"),
            format!("quiz {ID}: started")
        ]
    );
    wait_for(&sandbox.input("launches")).await;
    assert_eq!(
        fs::read_to_string(sandbox.input("launches")).unwrap(),
        "launch\n"
    );
    assert_eq!(
        rows(&sandbox.input("before"))
            .iter()
            .filter(|r| r["quiz_id"] == ID && r["state"] == "started")
            .count(),
        1
    );
    let ids: Vec<u32> = fs::read_to_string(sandbox.input("process"))
        .unwrap()
        .split_whitespace()
        .map(|n| n.parse().unwrap())
        .collect();
    assert_ne!(
        ids[1],
        std::process::id(),
        "fork group differs from harness"
    );
    assert_ne!(ids[2], process_session(), "fork owns a new session");
    first.cancel().await.unwrap();
    second.cancel().await.unwrap();
    write(&sandbox.input("release"), "go");
    let until = Instant::now() + Duration::from_secs(5);
    while terminal(&sandbox)["state"] == "started" && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(terminal(&sandbox)["state"], "done");
    let restarted = connect(&sandbox).await;
    assert_eq!(
        call(&restarted, ID).await,
        format!("quiz {ID}: already started")
    );
    assert_eq!(
        fs::read_to_string(sandbox.input("launches")).unwrap(),
        "launch\n"
    );
    restarted.cancel().await.unwrap();
    let log = fs::read_to_string(sandbox.state_root().join(format!("quiz-runs/{ID}.log"))).unwrap();
    assert_eq!(
        fs::read_to_string(sandbox.input("stdin")).unwrap(),
        "stdin-eof\n"
    );
    let _ = log; // Captured provider stdout may be written only to .out; the runner log still exists.
}

fn process_session() -> u32 {
    String::from_utf8(
        Command::new("ps")
            .args(["-o", "sid=", "-p", &std::process::id().to_string()])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .parse()
    .unwrap()
}

fn prompt_contract(prompt: &str) -> bool {
    let lower = prompt.to_lowercase();
    let before = lower.find("without reading");
    let reread = prompt.find("/fixture/z-last/SKILL.md");
    let second = prompt.find("/fixture/a-first/SKILL.md");
    before
        .zip(reread)
        .zip(second)
        .is_some_and(|((a, b), c)| a < b && b < c)
        && [
            "quiz fork",
            "no other work",
            "no edits",
            "kept",
            "partial",
            "missed",
            "invented",
            "recalled",
            "graded",
            "score",
        ]
        .iter()
        .all(|word| lower.contains(word))
}

#[test]
fn quiz_run_claude_preserves_last_model_and_omits_absent_model() {
    // why: Behaviour 4–5,7; model selection is from the last assistant, independent of the last transcript row.
    // proves: CLAIM(quiz-claude-fork)
    // catches: fork without --fork-session, pick first model, sort skill paths, or omit the read-first grading task.
    // reaches: when a ledger points to a Claude transcript, its last assistant supplies fork model and cwd.
    for has_model in [true, false] {
        let sandbox = fixture("claude");
        install_stub(&sandbox, "done");
        if !has_model {
            let path = sandbox.input("session.jsonl");
            let mut transcript = rows(&path);
            for row in &mut transcript {
                row["message"].as_object_mut().unwrap().remove("model");
            }
            save_rows(&path, &transcript);
        }
        let output = run(&sandbox);
        assert!(output.status.success(), "quiz run must execute: {output:?}");
        let argv: Vec<String> = fs::read_to_string(sandbox.input("argv"))
            .unwrap()
            .split_terminator('\0')
            .map(str::to_owned)
            .collect();
        let mut expected = vec!["-p", "--resume", THREAD, "--fork-session"];
        if has_model {
            expected.extend(["--model", "fixture-latest-model"]);
        }
        expected.extend(["--allowedTools", "Read", "--output-format", "json"]);
        assert_eq!(&argv[..argv.len() - 1], expected.as_slice());
        assert!(
            prompt_contract(argv.last().unwrap()),
            "complete ordered fork prompt: {argv:?}"
        );
        assert_eq!(
            fs::read_to_string(sandbox.input("fork-env")).unwrap(),
            "1\n"
        );
        assert_eq!(
            fs::read_to_string(sandbox.input("cwd")).unwrap().trim(),
            sandbox.cwd2().to_str().unwrap()
        );
        let result = terminal(&sandbox);
        assert_eq!(
            (
                result["quiz_id"].clone(),
                result["thread"].clone(),
                result["provider"].clone(),
                result["band"].clone(),
                result["measured_tokens"].clone()
            ),
            (
                json!(ID),
                json!(THREAD),
                json!("claude"),
                json!(200000),
                json!(218765)
            )
        );
        assert_eq!(
            (
                result["state"].clone(),
                result["exit_code"].clone(),
                result["fork_session"].clone()
            ),
            (json!("done"), json!(0), json!("fork-private-42"))
        );
        assert_eq!(
            result["scores"],
            json!([{"skill_dir":"/fixture/z-last","score":9},{"skill_dir":"/fixture/a-first","score":3}])
        );
        let start =
            chrono::DateTime::parse_from_rfc3339(result["started_at"].as_str().unwrap()).unwrap();
        let end =
            chrono::DateTime::parse_from_rfc3339(result["ended_at"].as_str().unwrap()).unwrap();
        assert!(end >= start);
        let saved =
            fs::read_to_string(sandbox.state_root().join(format!("quiz-runs/{ID}.out"))).unwrap();
        assert!(
            saved.ends_with(&fs::read_to_string(sandbox.input("canned")).unwrap()),
            "full raw output retained"
        );
    }
}

#[test]
fn quiz_run_codex_uses_exec_sandbox_before_fork_and_jsonl_message() {
    // why: Behaviour 4–5,7 and Amendment 1; installed Codex accepts --sandbox only before fork.
    // proves: CLAIM(quiz-codex-fork)
    // catches: spec's original invalid flag order or parse only Claude's single-result envelope.
    // reaches: when Codex's ledger session is resolved, a read-only fork produces scores from agent_message JSONL.
    let sandbox = fixture("codex");
    install_stub(&sandbox, "done");
    let claude: Value =
        serde_json::from_str(&fs::read_to_string(sandbox.input("canned")).unwrap()).unwrap();
    write(
        &sandbox.input("canned"),
        &format!(
            "{}\n{}\n{}\n",
            json!({"type":"thread.started","thread_id":"fork-codex-42"}),
            json!({"type":"item.completed","item":{"type":"agent_message","text":claude["result"]}}),
            json!({"type":"turn.completed","usage":{"input_tokens":42}})
        ),
    );
    let output = run(&sandbox);
    assert!(output.status.success(), "quiz run must execute: {output:?}");
    let argv: Vec<String> = fs::read_to_string(sandbox.input("argv"))
        .unwrap()
        .split_terminator('\0')
        .map(str::to_owned)
        .collect();
    assert_eq!(
        &argv[..argv.len() - 1],
        ["exec", "--sandbox", "read-only", "fork", THREAD, "--json"]
    );
    assert!(prompt_contract(argv.last().unwrap()));
    assert_eq!(
        fs::read_to_string(sandbox.input("fork-env")).unwrap(),
        "1\n"
    );
    assert_eq!(
        fs::read_to_string(sandbox.input("cwd")).unwrap().trim(),
        sandbox.cwd2().to_str().unwrap()
    );
    let result = terminal(&sandbox);
    assert_eq!(
        (result["state"].clone(), result["fork_session"].clone()),
        (json!("done"), json!("fork-codex-42"))
    );
    assert_eq!(
        result["scores"],
        json!([{"skill_dir":"/fixture/z-last","score":9},{"skill_dir":"/fixture/a-first","score":3}])
    );
}

#[test]
fn quiz_run_rejects_missing_session_facts_without_spawning_provider() {
    // why: Amendment 1; failure to resolve the live session must not fork from an unrelated cwd.
    // proves: CLAIM(quiz-session-discovery)
    // catches: search standard transcript paths, use caller cwd, or silently fall back to state root.
    // reaches: quiz_run_claude_preserves_last_model_and_omits_absent_model
    let control = fixture("claude");
    install_stub(&control, "done");
    let _output = run(&control);
    assert_eq!(
        terminal(&control)["state"],
        "done",
        "resolvable session is a positive launch control"
    );
    assert!(control.input("launches").exists());
    for provider in ["claude", "codex"] {
        for missing in ["entry", "transcript", "cwd"] {
            let sandbox = fixture(provider);
            install_stub(&sandbox, "done");
            let ledger_path = sandbox.state_root().join("hook-claims.json");
            let mut ledger: Value =
                serde_json::from_str(&fs::read_to_string(&ledger_path).unwrap()).unwrap();
            let key = format!(
                "{}:{THREAD}",
                if provider == "claude" {
                    "claude-code"
                } else {
                    "codex"
                }
            );
            match missing {
                "entry" => {
                    ledger.as_object_mut().unwrap().remove(&key);
                }
                "transcript" => {
                    fs::remove_file(sandbox.input("session.jsonl")).unwrap();
                }
                "cwd" => {
                    ledger[&key]["quiz"]["session"]["cwd"] = Value::Null;
                    let mut transcript = rows(&sandbox.input("session.jsonl"));
                    for row in &mut transcript {
                        row.as_object_mut().unwrap().remove("cwd");
                        row["payload"].as_object_mut().map(|p| p.remove("cwd"));
                    }
                    save_rows(&sandbox.input("session.jsonl"), &transcript);
                }
                _ => unreachable!(),
            }
            write(&ledger_path, &ledger.to_string());
            let _output = run(&sandbox);
            let result = terminal(&sandbox);
            assert_eq!(result["state"], "failed", "{provider}/{missing}");
            assert!(
                result["reason"]
                    .as_str()
                    .is_some_and(|s| !s.trim().is_empty()),
                "diagnostic reason: {result}"
            );
            assert_eq!(result["scores"], json!([]));
            assert!(
                !sandbox.input("launches").exists(),
                "no provider launch for {missing}"
            );
        }
    }
}

#[test]
fn quiz_run_unparseable_or_unsuccessful_fork_is_failed_with_raw_output() {
    // why: Behaviour 7; successful exit is insufficient without grades, and valid JSON cannot conceal a failed fork.
    // proves: CLAIM(quiz-terminal-failure)
    // catches: treat any zero exit as done, or accept scores from a provider that exited nonzero.
    // reaches: quiz_run_claude_preserves_last_model_and_omits_absent_model
    for mode in ["invalid", "garbage", "nonzero", "done"] {
        let sandbox = fixture("claude");
        install_stub(&sandbox, mode);
        if mode == "invalid" {
            let path = sandbox.input("canned");
            let mut envelope: Value =
                serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
            let recalled = envelope["result"].as_str().unwrap().to_owned();
            envelope["result"] = json!(format!("{recalled}\n```json\nnot valid JSON\n```"));
            write(&path, &format!("{envelope}\n"));
        }
        let _output = run(&sandbox);
        let result = terminal(&sandbox);
        assert_eq!(
            result["state"],
            if mode == "done" { "done" } else { "failed" }
        );
        assert_eq!(
            result["scores"],
            if mode == "done" {
                json!([{"skill_dir":"/fixture/z-last","score":9},{"skill_dir":"/fixture/a-first","score":3}])
            } else {
                json!([])
            }
        );
        assert_eq!(
            result["exit_code"],
            if mode == "nonzero" {
                json!(23)
            } else {
                json!(0)
            }
        );
        let saved =
            fs::read_to_string(sandbox.state_root().join(format!("quiz-runs/{ID}.out"))).unwrap();
        assert!(
            !saved.is_empty(),
            "retain failed provider output for diagnosis"
        );
    }
}

#[test]
fn quiz_timeout_kills_descendants_and_records_terminal_state() {
    // why: Behaviour 4,7; killing only the immediate provider leaves subprocesses running after the deadline.
    // proves: CLAIM(quiz-timeout-group)
    // catches: ignore timeout override, kill parent only, or record timeout as generic failure.
    // reaches: when a provider's descendant outlives a one-second deadline, it cannot write its delayed marker.
    let sandbox = fixture("claude");
    install_stub(&sandbox, "hang");
    let start = Instant::now();
    let _output = run(&sandbox);
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "short deadline honored"
    );
    assert_eq!(terminal(&sandbox)["state"], "timeout");
    assert_eq!(terminal(&sandbox)["scores"], json!([]));
    assert!(
        sandbox.input("descendant").exists(),
        "positive witness: descendant really launched"
    );
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        !sandbox.input("escaped").exists(),
        "process group was killed"
    );
}

#[test]
fn quiz_results_deduplicates_latest_rows_and_prints_owner_summary() {
    // why: Behaviour 8; append-only started/final rows must list as one latest owner-visible row per quiz.
    // proves: CLAIM(quiz-results-latest)
    // catches: print every log row, keep first instead of last, or use a wrong mean score.
    // reaches: when started and terminal rows share an id, listing selects its terminal row.
    let sandbox = fixture("claude");
    let first =
        json!({"quiz_id":ID,"band":200000,"provider":"claude","state":"started","scores":[]});
    let other =
        json!({"quiz_id":"other","band":100000,"provider":"codex","state":"failed","scores":[]});
    let done = json!({"quiz_id":ID,"band":200000,"provider":"claude","state":"done",
        "scores":[{"skill_dir":"z","score":9},{"skill_dir":"a","score":3}]});
    save_rows(
        &sandbox.state_root().join("quiz-results.jsonl"),
        &[first, other.clone(), done.clone()],
    );
    let mut command = sandbox.command();
    command.args(["quiz", "results", "--json"]);
    let output = output_within(command, Duration::from_secs(5));
    assert!(output.status.success(), "results CLI exists: {output:?}");
    let mut actual: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
    actual.sort_by_key(|r| r["quiz_id"].as_str().unwrap().to_owned());
    assert_eq!(actual, vec![done, other]);
    let mut command = sandbox.command();
    command.args(["quiz", "results"]);
    let output = output_within(command, Duration::from_secs(5));
    assert!(output.status.success());
    let mut lines: Vec<String> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    lines.sort();
    assert_eq!(lines.len(), 2);
    let fields: Vec<_> = lines[0].split_whitespace().collect();
    assert_eq!(&fields[..4], [ID, "200000", "claude", "done"]);
    assert_eq!(fields[4].parse::<f64>().unwrap(), 6.0, "(9+3)/2 = 6");
    assert_eq!(
        &lines[1].split_whitespace().collect::<Vec<_>>()[..4],
        ["other", "100000", "codex", "failed"]
    );
}
