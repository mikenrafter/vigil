//! Cross-process quiz contracts. Provider executables are fixture scripts only.
mod common;

use common::{Sandbox, finish_within, output_within};
use rmcp::{ServiceExt, model::CallToolRequestParams, transport::TokioChildProcess};
use serde_json::{Value, json};
use std::os::unix::process::CommandExt;
use std::{
    fs::{self, File},
    io::Write,
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
use vigil::testing::{ScriptedJudge, blocked_flock_waiters, default_config, write_script};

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

fn encode_project(path: &Path) -> String {
    path.to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

fn recorded_transcript(sandbox: &Sandbox) -> std::path::PathBuf {
    let ledger: Value = serde_json::from_str(
        &fs::read_to_string(sandbox.state_root().join("hook-claims.json")).unwrap(),
    )
    .unwrap();
    ledger.as_object().unwrap().values().next().unwrap()["quiz"]["cursor"]["path"]
        .as_str()
        .unwrap()
        .into()
}

fn fixture(provider: &str) -> Sandbox {
    let sandbox = Sandbox::new();
    write(&sandbox.state_root().join("quiz-scope"), "*\n");
    for name in ["first-cwd", "last-cwd", "meta-cwd", "hook-cwd"] {
        fs::create_dir_all(sandbox.input(name)).unwrap();
    }
    let transcript = if provider == "claude" {
        sandbox
            .home()
            .join(".claude/projects")
            .join(encode_project(&sandbox.cwd2()))
            .join(format!("{THREAD}.jsonl"))
    } else {
        sandbox.input("session.jsonl")
    };
    let entries = if provider == "claude" {
        vec![
            json!({"type":"assistant","cwd":sandbox.input("first-cwd"),"message":{"role":"assistant","model":"old-model","usage":{"input_tokens":1000},"content":[]}}),
            json!({"type":"assistant","cwd":sandbox.cwd2(),"message":{"role":"assistant","model":"fixture-latest-model","usage":{"input_tokens":5000},"content":[]}}),
            json!({"type":"user","cwd":sandbox.input("last-cwd"),"message":{"content":"fixture"}}),
            json!({"type":"assistant","isSidechain":true,"cwd":sandbox.input("last-cwd"),"message":{"role":"assistant","model":"sidechain-decoy","content":[]}}),
            json!({"type":"assistant","cwd":sandbox.input("last-cwd"),"message":{"role":"assistant","model":"<synthetic>","content":[]}}),
        ]
    } else {
        write(
            &sandbox.home().join(".codex/config.toml"),
            r#"model = "configured-decoy"
[mcp_servers.zulu]
command = "false"
[mcp_servers.alpha]
command = "false"
"#,
        );
        vec![
            json!({"type":"session_meta","payload":{"id":THREAD,"cwd":sandbox.input("meta-cwd"),"source":"vscode","originator":"t3"}}),
            json!({"type":"turn_context","payload":{"cwd":sandbox.input("last-cwd"),"model":"old-codex-model","effort":"low"}}),
            json!({"type":"turn_context","payload":{"cwd":sandbox.input("last-cwd"),"model":"fixture-codex-last","effort":"high"}}),
            json!({"type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":{"input_tokens":5000}}}}),
        ]
    };
    save_rows(&transcript, &entries);
    let payload = json!({"session_id":THREAD,"transcript_path":transcript,"cwd":sandbox.input("hook-cwd"),"hook_event_name":"UserPromptSubmit"});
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
    if provider == "codex" {
        let path = sandbox.state_root().join("hook-claims.json");
        let mut ledger: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        ledger[format!("codex:{THREAD}")]["quiz"]["session"]["cwd"] = json!(sandbox.cwd2());
        write(&path, &ledger.to_string());
    }
    save_rows(
        &sandbox.state_root().join("quiz-claims.jsonl"),
        &[claim(provider)],
    );
    sandbox
}

fn install_stub(sandbox: &Sandbox, mode: &str) {
    let bin = sandbox.input("bin");
    fs::create_dir_all(&bin).unwrap();
    let readlink = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join("readlink"))
        .find(|path| path.is_file())
        .expect("host readlink");
    std::os::unix::fs::symlink(readlink, bin.join("readlink")).unwrap();
    let script = r#"
printf '%s\0' "$@" > "$QUIZ_CAPTURE/argv"
printf '%s\n' "$VIGIL_QUIZ_FORK" > "$QUIZ_CAPTURE/fork-env"
pwd > "$QUIZ_CAPTURE/cwd"
printf 'launch\n' >> "$QUIZ_CAPTURE/launches"
ps -o pid=,pgid=,sid= -p $$ > "$QUIZ_CAPTURE/process"
ps -o pid=,pgid=,sid= -p "$PPID" > "$QUIZ_CAPTURE/runner-process"
for fd in 0 1 2; do
    provider_link=$(readlink "/proc/$$/fd/$fd")
    runner_link=$(readlink "/proc/$PPID/fd/$fd")
    printf '%s\n' "$provider_link" > "$QUIZ_CAPTURE/provider-fd$fd"
    printf '%s\n' "$runner_link" > "$QUIZ_CAPTURE/runner-fd$fd"
done
env > "$QUIZ_CAPTURE/environment"
cat "$QUIZ_RESULTS" > "$QUIZ_CAPTURE/before"
printf 'captured\n' > "$QUIZ_CAPTURE/ready"
if read -r line; then printf 'input\n' > "$QUIZ_CAPTURE/stdin"; else printf 'stdin-eof\n' > "$QUIZ_CAPTURE/stdin"; fi
printf 'fork-stderr\n' >&2
case "$QUIZ_MODE" in
 gate) while ! test -e "$QUIZ_CAPTURE/release"; do sleep 0.05; done; cat "$QUIZ_CAPTURE/canned" ;;
 hang) (trap 'date +%s%N > "$QUIZ_CAPTURE/descendant-term-at"' TERM
       trap 'printf "term-descendant\n" >> "$QUIZ_CAPTURE/descendant-terms"' USR1
       printf 'ready\n' > "$QUIZ_CAPTURE/descendant-ready"
       while :; do sleep 0.05; done) &
       printf '%s\n' "$!" > "$QUIZ_CAPTURE/descendant"
       trap 'date +%s%N > "$QUIZ_CAPTURE/term-at"' TERM
       while :; do sleep 0.05; done ;;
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
            json!({"type":"result","num_turns":2,"session_id":"fork-private-42",
        "result":"Memory first.\n```json\n{\"skills\":[{\"skill_dir\":\"/fixture/z-last\",\"recalled\":[\"rule z\"],\"graded\":[{\"rule\":\"rule z\",\"verdict\":\"kept\"}],\"score\":9},{\"skill_dir\":\"/fixture/a-first\",\"recalled\":[],\"graded\":[{\"rule\":\"rule a\",\"verdict\":\"missed\"}],\"score\":3}]}\n```"})
        ),
    );
    write(&sandbox.input("mode"), mode);
}

fn command(sandbox: &Sandbox) -> Command {
    let mut command = sandbox.command();
    for name in IDENTITY_ENV {
        command.env(name, format!("parent-{name}"));
    }
    command.env("QUIZ_KEEP", "keep-me").env(
        "PATH",
        format!(
            "{}:{}",
            sandbox.input("bin").display(),
            common::sandbox_path()
        ),
    );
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
    output_within(command, Duration::from_secs(12))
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

type Client = rmcp::service::RunningService<rmcp::RoleClient, ()>;

async fn connect_command(mut command: Command) -> (Client, u32) {
    command.arg("mcp").process_group(0);
    let transport = TokioChildProcess::new(tokio::process::Command::from(command)).unwrap();
    let pid = transport.id().unwrap();
    (().serve(transport).await.unwrap(), pid)
}

async fn connect(sandbox: &Sandbox) -> Client {
    connect_command(command(sandbox)).await.0
}

fn process_ids(pid: u32) -> Vec<u32> {
    String::from_utf8(
        Command::new("ps")
            .args(["-o", "pid=,pgid=,sid=", "-p", &pid.to_string()])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .split_whitespace()
    .map(|n| n.parse().unwrap())
    .collect()
}

async fn wait_for_lock(path: &Path, pids: &[u32]) {
    let until = Instant::now() + Duration::from_secs(2);
    loop {
        let waiters = blocked_flock_waiters(path);
        if pids.iter().all(|pid| waiters.contains(pid)) {
            return;
        }
        assert!(
            Instant::now() < until,
            "W4: both owners must block on {}: expected {pids:?}, saw {waiters:?}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

fn results_lock(sandbox: &Sandbox) -> (File, std::path::PathBuf) {
    let path = sandbox.state_root().join("quiz-results.jsonl.lock");
    let lock = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    lock.lock().unwrap();
    (lock, path)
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
    // why: Amendment 2 W1–W5; prove actual lock contention, runner detachment and fd confinement before releasing the provider.
    // proves: CLAIM(quiz-detached-once)
    // catches: W1 detach only provider; W2 inherit protocol stdin; W3 touch log but inherit fds; W4 unlocked append; W5 spawn before durable write.
    // reaches: when two server processes block on the named results lock, releasing it admits exactly one run.
    let sandbox = fixture("claude");
    install_stub(&sandbox, "gate");
    let (first, first_pid) = connect_command(command(&sandbox)).await;
    let (second, second_pid) = connect_command(command(&sandbox)).await;
    let first_ids = process_ids(first_pid);
    let (lock, lock_path) = results_lock(&sandbox);
    let (a, b) = {
        let owners = [first_pid, second_pid];
        let calls = async { tokio::join!(call(&first, ID), call(&second, ID)) };
        tokio::pin!(calls);
        tokio::select! {
            () = wait_for_lock(&lock_path, &owners) => {},
            _ = &mut calls => panic!("W4: calls must wait for the held named lock"),
        }
        assert!(
            !sandbox.input("launches").exists(),
            "W5: no launch before claim is durable"
        );
        lock.unlock().unwrap();
        drop(lock);
        tokio::time::timeout(Duration::from_secs(3), calls)
            .await
            .expect("tool returns while provider gate remains closed")
    };
    let mut replies = vec![a, b];
    replies.sort();
    assert_eq!(
        replies,
        vec![
            format!("quiz {ID}: already started"),
            format!("quiz {ID}: started")
        ]
    );
    wait_for(&sandbox.input("ready")).await;
    assert_eq!(
        fs::read_to_string(sandbox.input("launches")).unwrap(),
        "launch\n"
    );
    let before = rows(&sandbox.input("before"));
    assert_eq!(before.len(), 1);
    let started = &before[0];
    assert_eq!(
        (
            started["quiz_id"].clone(),
            started["state"].clone(),
            started["thread"].clone(),
            started["provider"].clone(),
            started["band"].clone(),
            started["measured_tokens"].clone()
        ),
        (
            json!(ID),
            json!("started"),
            json!(THREAD),
            json!("claude"),
            json!(200000),
            json!(218765)
        )
    );
    assert!(chrono::DateTime::parse_from_rfc3339(started["started_at"].as_str().unwrap()).is_ok());
    let mut listing = sandbox.command();
    listing.args(["quiz", "results", "--json"]);
    let listed = output_within(listing, Duration::from_secs(5));
    assert!(listed.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&listed.stdout).unwrap(),
        json!([started]),
        "S10: owner lists the exact in-progress row written by the tool"
    );
    let runner: Vec<u32> = fs::read_to_string(sandbox.input("runner-process"))
        .unwrap()
        .split_whitespace()
        .map(|n| n.parse().unwrap())
        .collect();
    let provider: Vec<u32> = fs::read_to_string(sandbox.input("process"))
        .unwrap()
        .split_whitespace()
        .map(|n| n.parse().unwrap())
        .collect();
    assert_eq!(runner[0], runner[1], "W1: runner leads its process group");
    assert_eq!(runner[0], runner[2], "W1: runner leads its session");
    assert_ne!(
        runner[2], first_ids[2],
        "W1: runner detached from MCP session"
    );
    assert_eq!(
        provider[0], provider[1],
        "provider leads its own timeout group"
    );
    assert_ne!(
        provider[1], runner[1],
        "provider kill group excludes runner"
    );
    for who in ["runner", "provider"] {
        assert_eq!(
            fs::read_to_string(sandbox.input(&format!("{who}-fd0")))
                .unwrap()
                .trim(),
            "/dev/null",
            "W2: {who} stdin"
        );
    }
    let log = sandbox.state_root().join(format!("quiz-runs/{ID}.log"));
    let out = sandbox.state_root().join(format!("quiz-runs/{ID}.out"));
    for (who, fd, target) in [
        ("runner", 1, &log),
        ("runner", 2, &log),
        ("provider", 1, &out),
        ("provider", 2, &log),
    ] {
        assert_eq!(
            fs::read_to_string(sandbox.input(&format!("{who}-fd{fd}")))
                .unwrap()
                .trim(),
            target.to_str().unwrap(),
            "W3: {who} fd {fd}"
        );
    }
    assert_fork_environment(&sandbox);
    for pid in [first_pid, second_pid] {
        let status = Command::new("kill")
            .args(["-KILL", "--", &format!("-{pid}")])
            .status()
            .unwrap();
        assert!(status.success(), "kill isolated server process group");
    }
    // S4 also applies to the runner's terminal append, after both servers are gone.
    let (terminal_lock, _) = results_lock(&sandbox);
    write(&sandbox.input("release"), "go");
    wait_for_lock(&lock_path, &[runner[0]]).await;
    assert_eq!(
        terminal(&sandbox)["state"],
        "started",
        "terminal append cannot bypass lock"
    );
    terminal_lock.unlock().unwrap();
    drop(terminal_lock);
    let until = Instant::now() + Duration::from_secs(5);
    while terminal(&sandbox)["state"] == "started" && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        terminal(&sandbox)["state"],
        "done",
        "runner survives MCP group kill"
    );
    assert!(
        fs::read_to_string(&log).unwrap().contains("fork-stderr"),
        "provider stderr goes to runner log"
    );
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
    let _ = first.cancel().await;
    let _ = second.cancel().await;
}

const IDENTITY_ENV: &[&str] = &[
    "CLAUDE_CODE_SESSION_ID",
    "CODEX_THREAD_ID",
    "CODEX_SESSION_ID",
    "T3CODE_THREAD_ID",
    "T3_THREAD_ID",
    "ANTIGRAVITY_CONVERSATION_ID",
];

fn assert_fork_environment(sandbox: &Sandbox) {
    let env = fs::read_to_string(sandbox.input("environment")).unwrap();
    let names: Vec<_> = env
        .lines()
        .filter_map(|line| line.split_once('='))
        .map(|(name, _)| name)
        .collect();
    assert!(
        names.contains(&"QUIZ_KEEP"),
        "positive control: unrelated environment survives"
    );
    assert!(
        IDENTITY_ENV.iter().all(|name| !names.contains(name)),
        "parent identity removed: {names:?}"
    );
    assert!(env.lines().any(|line| line == "VIGIL_QUIZ_FORK=1"));
}

fn assert_prompt(prompt: &str) {
    assert_eq!(
        prompt,
        include_str!("fixtures/quiz/prompt.txt"),
        "W10: complete prompt golden, including schema literal"
    );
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
            let path = recorded_transcript(&sandbox);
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
        let mut expected = vec![
            "-p",
            "--resume",
            THREAD,
            "--fork-session",
            "--no-session-persistence",
            "--permission-mode",
            "dontAsk",
        ];
        if has_model {
            expected.extend(["--model", "fixture-latest-model"]);
        }
        expected.extend(["--allowedTools", "Read", "--output-format", "json"]);
        assert_eq!(&argv[..argv.len() - 1], expected.as_slice());
        assert!(
            argv.last().unwrap() == include_str!("fixtures/quiz/prompt.txt"),
            "complete ordered fork prompt golden: {argv:?}"
        );
        assert_eq!(
            fs::read_to_string(sandbox.input("fork-env")).unwrap(),
            "1\n"
        );
        assert_eq!(
            fs::read_to_string(sandbox.input("cwd")).unwrap().trim(),
            sandbox.cwd2().to_str().unwrap()
        );
        assert_fork_environment(&sandbox);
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
            saved == fs::read_to_string(sandbox.input("canned")).unwrap(),
            "full raw output retained"
        );
    }
}

#[test]
fn quiz_run_codex_uses_exec_sandbox_before_fork_and_jsonl_message() {
    // why: Amendment 2 W7–W8 and S1/S6/S7; final message, ledger cwd precedence, model/effort and MCP isolation must all survive forking.
    // proves: CLAIM(quiz-codex-fork)
    // catches: W7 first valid agent_message; W8 meta/caller cwd always; ignore model/effort; leave an MCP server enabled.
    // reaches: when the Codex ledger lacks cwd, session_meta alone supplies the fallback.
    for ledger_cwd in [true, false] {
        let sandbox = fixture("codex");
        install_stub(&sandbox, "done");
        if !ledger_cwd {
            let path = sandbox.state_root().join("hook-claims.json");
            let mut ledger: Value =
                serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
            ledger[format!("codex:{THREAD}")]["quiz"]["session"]["cwd"] = Value::Null;
            write(&path, &ledger.to_string());
        }
        let claude: Value =
            serde_json::from_str(&fs::read_to_string(sandbox.input("canned")).unwrap()).unwrap();
        let final_text = format!(
            "{}\nTrailing prose is allowed.",
            claude["result"].as_str().unwrap()
        );
        let decoy = claude["result"]
            .as_str()
            .unwrap()
            .replace("\"score\":9", "\"score\":1")
            .replace("\"score\":3", "\"score\":2");
        save_rows(
            &sandbox.input("canned"),
            &[
                json!({"type":"thread.started","thread_id":"fork-codex-42"}),
                json!({"type":"item.completed","item":{"type":"agent_message","text":decoy}}),
                json!({"type":"item.completed","item":{"type":"command_execution","command":"Read fixture","exit_code":0}}),
                json!({"type":"item.completed","item":{"type":"agent_message","text":final_text}}),
                json!({"type":"turn.completed","usage":{"input_tokens":42}}),
            ],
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
            [
                "exec",
                "--sandbox",
                "read-only",
                "-c",
                "mcp_servers.alpha.enabled=false",
                "-c",
                "mcp_servers.zulu.enabled=false",
                "fork",
                THREAD,
                "--ephemeral",
                "-m",
                "fixture-codex-last",
                "-c",
                "model_reasoning_effort=high",
                "--json"
            ]
        );
        assert_prompt(argv.last().unwrap());
        assert_fork_environment(&sandbox);
        let expected = if ledger_cwd {
            sandbox.cwd2()
        } else {
            sandbox.input("meta-cwd")
        };
        assert_eq!(
            fs::read_to_string(sandbox.input("cwd")).unwrap().trim(),
            expected.to_str().unwrap()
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
                    fs::remove_file(recorded_transcript(&sandbox)).unwrap();
                }
                "cwd" => {
                    ledger[&key]["quiz"]["session"]["cwd"] = Value::Null;
                    let mut transcript = rows(&recorded_transcript(&sandbox));
                    for row in &mut transcript {
                        row.as_object_mut().unwrap().remove("cwd");
                        row["payload"].as_object_mut().map(|p| p.remove("cwd"));
                    }
                    save_rows(&recorded_transcript(&sandbox), &transcript);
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
    for mode in [
        "invalid", "garbage", "nonzero", "is-error", "trailing", "done",
    ] {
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
        if mode == "is-error" || mode == "trailing" {
            let path = sandbox.input("canned");
            let mut envelope: Value =
                serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
            envelope["is_error"] = json!(mode == "is-error");
            if mode == "trailing" {
                envelope["result"] = json!(format!(
                    "{}\nTrailing prose.",
                    envelope["result"].as_str().unwrap()
                ));
            }
            write(&path, &format!("{envelope}\n"));
        }
        let _output = run(&sandbox);
        let result = terminal(&sandbox);
        assert_eq!(
            result["state"],
            if mode == "done" || mode == "trailing" {
                "done"
            } else {
                "failed"
            }
        );
        assert_eq!(
            result["scores"],
            if mode == "done" || mode == "trailing" {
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
    // why: Amendment 2 W11; TERM-ignoring descendants require KILL after the specified five-second grace.
    // proves: CLAIM(quiz-timeout-group)
    // catches: W11 TERM without escalation, skip the grace, or kill only the immediate provider.
    // reaches: when a TERM-ignoring descendant is alive at the deadline, the whole group is gone after grace.
    let sandbox = fixture("claude");
    install_stub(&sandbox, "hang");
    let start = Instant::now();
    let _output = run(&sandbox);
    assert_eq!(terminal(&sandbox)["state"], "timeout");
    assert_eq!(terminal(&sandbox)["scores"], json!([]));
    assert!(
        sandbox.input("descendant-ready").exists(),
        "positive witness: TERM-ignoring descendant actually ran"
    );
    assert!(
        sandbox.input("descendant-term-at").exists(),
        "group member must record TERM, not just the group leader"
    );
    let term_ns: u128 = fs::read_to_string(sandbox.input("term-at"))
        .expect("provider witnessed TERM")
        .trim()
        .parse()
        .unwrap();
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    assert!(
        now_ns - term_ns >= 4_900_000_000,
        "five-second grace (100 ms allowance for trap dispatch before timestamp capture)"
    );
    assert!(
        start.elapsed() >= Duration::from_secs(6) && start.elapsed() < Duration::from_secs(10),
        "one-second deadline plus five-second grace: {:?}",
        start.elapsed()
    );
    let descendant: u32 = fs::read_to_string(sandbox.input("descendant"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        common::proc_is_dead(descendant),
        "TERM-ignoring descendant must be killed, pid={descendant}"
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

#[tokio::test]
async fn quiz_admission_refuses_write_lock_and_spawn_failures_without_launching() {
    // why: budget extension for Amendment 2 S4/S9; fault the final durable write and the actual executable spawn.
    // proves: CLAIM(quiz-admission-failure)
    // catches: W5 spawn despite a failed append; ignore lock timeout; strand started after a missing runner executable.
    // reaches: when results cannot be committed or runner spawn fails, no provider effect occurs.
    for fault in ["unwritable", "lock-timeout", "missing-executable"] {
        let sandbox = fixture("claude");
        install_stub(&sandbox, "done");
        let mut spawn = command(&sandbox);
        if fault == "missing-executable" {
            let path = sandbox.input("vigil-copy");
            fs::copy(common::vigil_bin(), &path).unwrap();
            spawn = Command::new(&path);
            sandbox.configure(&mut spawn);
            spawn
                .env("VIGIL_QUIZ_CLAUDE", sandbox.input("provider-stub"))
                .env("QUIZ_CAPTURE", sandbox.input(""));
        }
        let (client, pid) = connect_command(spawn).await;
        if fault == "unwritable" {
            fs::create_dir(sandbox.state_root().join("quiz-results.jsonl")).unwrap();
        }
        if fault == "missing-executable" {
            fs::remove_file(sandbox.input("vigil-copy")).unwrap();
        }
        let reply = if fault == "lock-timeout" {
            let (lock, path) = results_lock(&sandbox);
            let owners = [pid];
            let call = call(&client, ID);
            tokio::pin!(call);
            tokio::select! { ()=wait_for_lock(&path,&owners)=>{}, _=&mut call=>panic!("must contend on held lock before timing out") }
            let reply = tokio::time::timeout(Duration::from_secs(4), &mut call)
                .await
                .expect("bounded lock wait");
            lock.unlock().unwrap();
            drop(lock);
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                rows(&sandbox.state_root().join("quiz-results.jsonl")),
                Vec::<Value>::new(),
                "timed-out waiter cannot append later"
            );
            reply
        } else {
            call(&client, ID).await
        };
        assert_eq!(reply, format!("quiz {ID}: not started"), "{fault}");
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(
            !sandbox.input("launches").exists(),
            "no provider launch after {fault}"
        );
        if fault == "missing-executable" {
            let result = terminal(&sandbox);
            assert_eq!(result["state"], "failed");
            assert!(result["reason"].as_str().is_some_and(|s| !s.is_empty()));
            assert_eq!(
                rows(&sandbox.state_root().join("quiz-results.jsonl"))[0]["state"],
                "started"
            );
        }
        client.cancel().await.unwrap();
    }
}

#[tokio::test]
async fn quiz_fork_flag_refuses_the_tool_and_the_listing_is_opaque() {
    // why: budget extension for Amendment 2 W6/W12; resumed triggers must not recurse and tool metadata must reveal no skills.
    // proves: CLAIM(quiz-fork-tool-isolation), CLAIM(quiz-tool-schema)
    // catches: W6 allow quiz from a fork; W12 describe recall, grades, or the fork in list_tools.
    // reaches: when a fork has a valid triggered id, the tool returns unknown without committing a start.
    let sandbox = fixture("claude");
    install_stub(&sandbox, "done");
    let mut command = command(&sandbox);
    command.env("VIGIL_QUIZ_FORK", "1");
    let (client, _) = connect_command(command).await;
    let tools = client.list_all_tools().await.unwrap();
    let quiz = tools.iter().find(|tool| tool.name == "quiz");
    assert!(quiz.is_some(), "quiz tool must be listed");
    let quiz = quiz.unwrap();
    let schema = serde_json::to_value(&quiz.input_schema).unwrap();
    let actual = json!({"name":quiz.name,"description":quiz.description,"inputSchema":schema});
    let expected: Value = serde_json::from_str(include_str!("fixtures/quiz/tool.json")).unwrap();
    assert_eq!(actual, expected, "W12: complete tool contract golden");
    assert_eq!(call(&client, ID).await, format!("quiz {ID}: unknown"));
    assert_eq!(
        rows(&sandbox.state_root().join("quiz-results.jsonl")),
        Vec::<Value>::new()
    );
    assert!(!sandbox.input("launches").exists());
    client.cancel().await.unwrap();
}

#[test]
fn quiz_fork_notices_from_hook_do_not_deliver_or_consume_notices() {
    // why: budget extension for Amendment 2 S8; recall must not be contaminated by notices received in a fresh fork session.
    // proves: CLAIM(quiz-fork-notices)
    // catches: emit or consume notices in fork hooks despite suppressing quiz instructions.
    // reaches: when a fork hook suppresses a notice, an ordinary hook for that same identity can still receive it.
    let sandbox = fixture("claude");
    let output = sandbox.run(&[
        "notice",
        "add",
        "quiz-notice",
        "--message",
        "fixture notice",
    ]);
    assert!(output.status.success());
    let fire = |fork: bool, id: &str| {
        let mut command = sandbox.command();
        command
            .args(["notices", "--from-hook"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if fork {
            command.env("VIGIL_QUIZ_FORK", "1");
        }
        let mut child = command.spawn().unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(
                json!({"session_id":id,"cwd":sandbox.cwd()})
                    .to_string()
                    .as_bytes(),
            )
            .unwrap();
        let output = finish_within(child, Duration::from_secs(5));
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap()
    };
    assert_eq!(
        fire(false, "ordinary-notice-control"),
        "quiz-notice: fixture notice\n"
    );
    assert_eq!(fire(true, "fork-notice-control"), "");
    assert_eq!(
        fire(false, "fork-notice-control"),
        "quiz-notice: fixture notice\n",
        "suppressed fork notice must remain unconsumed"
    );
}

#[test]
fn quiz_scores_require_exact_skill_set_and_integer_zero_to_ten() {
    // why: budget extension for Amendment 2 S11; a parseable block is not sufficient when scores do not describe the claimed skills.
    // proves: CLAIM(quiz-score-validation)
    // catches: accept fractional/out-of-range scores or missing, extra, duplicate and mismatched skill identities.
    // reaches: when a final block violates its claim's score domain, failure records reason invalid scores.
    for fault in [
        "negative",
        "eleven",
        "fraction",
        "string",
        "missing",
        "extra",
        "duplicate",
        "renamed",
        "valid",
    ] {
        let sandbox = fixture("claude");
        install_stub(&sandbox, "done");
        let mut skills = json!([{"skill_dir":"/fixture/z-last","score":9},{"skill_dir":"/fixture/a-first","score":3}]);
        match fault {
            "negative" => skills[0]["score"] = json!(-1),
            "eleven" => skills[0]["score"] = json!(11),
            "fraction" => skills[0]["score"] = json!(4.5),
            "string" => skills[0]["score"] = json!("9"),
            "missing" => {
                skills.as_array_mut().unwrap().pop();
            }
            "extra" => skills
                .as_array_mut()
                .unwrap()
                .push(json!({"skill_dir":"/fixture/extra","score":5})),
            "duplicate" => skills[1]["skill_dir"] = json!("/fixture/z-last"),
            "renamed" => skills[1]["skill_dir"] = json!("/fixture/unclaimed"),
            "valid" => {
                skills[0]["score"] = json!(0);
                skills[1]["score"] = json!(10);
            }
            _ => {}
        }
        let provider_skills:Vec<Value> = skills.as_array().unwrap().iter().map(|score| json!({
            "skill_dir":score["skill_dir"], "score":score["score"], "recalled":[], "graded":[]
        })).collect();
        let output = json!({"type":"result","num_turns":2,"is_error":false,"result":format!("```json\n{}\n```",json!({"skills":provider_skills}))});
        write(&sandbox.input("canned"), &format!("{output}\n"));
        let _output = run(&sandbox);
        let result = terminal(&sandbox);
        assert_eq!(
            result["state"],
            if fault == "valid" { "done" } else { "failed" },
            "{fault}"
        );
        assert_eq!(
            result["reason"].as_str(),
            if fault == "valid" {
                None
            } else {
                Some("invalid scores")
            }
        );
        assert_eq!(
            result["scores"],
            if fault == "valid" { skills } else { json!([]) }
        );
    }
}

#[test]
fn quiz_timeout_resolves_default_and_override_before_the_runner_deadline() {
    // why: budget extension for Amendment 2 W11; the production deadline resolver must retain the 15-minute default.
    // proves: CLAIM(quiz-default-timeout)
    // catches: W11 missing default when VIGIL_QUIZ_TIMEOUT_S is unset, or discard the test override.
    // reaches: quiz_timeout_kills_descendants_and_records_terminal_state
    assert_eq!(vigil::quiz::timeout_seconds(None), 900);
    assert_eq!(vigil::quiz::timeout_seconds(Some("1")), 1);
}

fn canned_message(sandbox: &Sandbox) -> String {
    let output: Value =
        serde_json::from_str(&fs::read_to_string(sandbox.input("canned")).unwrap()).unwrap();
    output["result"].as_str().unwrap().to_owned()
}

fn codex_messages(sandbox: &Sandbox, messages: &[String]) {
    let mut output = vec![json!({"type":"thread.started","thread_id":"whitebox-fork"})];
    output.extend(
        messages.iter().map(
            |text| json!({"type":"item.completed","item":{"type":"agent_message","text":text}}),
        ),
    );
    output.push(json!({"type":"turn.completed","usage":{"input_tokens":42}}));
    save_rows(&sandbox.input("canned"), &output);
}

#[test]
fn quiz_codex_home_overrides_default_mcp_configuration() {
    // why: Amendment 3 N1; configured MCP servers can write outside the sandbox, so the effective CODEX_HOME must supply their names.
    // proves: CLAIM(quiz-codex-effective-config)
    // catches: resolve only HOME/.codex/config.toml or merge its irrelevant server names into the CODEX_HOME configuration.
    // reaches: when CODEX_HOME points at a distinct config, only its servers are disabled in the real fork argv.
    let sandbox = fixture("codex");
    install_stub(&sandbox, "done");
    let text = canned_message(&sandbox);
    codex_messages(&sandbox, &[text]);
    let home = sandbox.input("effective-codex-home");
    write(
        &home.join("config.toml"),
        "[mcp_servers.external_z]\ncommand = \"false\"\n[mcp_servers.external_a]\ncommand = \"false\"\n",
    );
    let mut command = command(&sandbox);
    command.env("CODEX_HOME", &home).args(["quiz", "run", ID]);
    let output = output_within(command, Duration::from_secs(8));
    assert!(output.status.success(), "{output:?}");
    let argv: Vec<String> = fs::read_to_string(sandbox.input("argv"))
        .unwrap()
        .split_terminator('\0')
        .map(str::to_owned)
        .collect();
    assert_eq!(
        &argv[..argv.len() - 1],
        [
            "exec",
            "--sandbox",
            "read-only",
            "-c",
            "mcp_servers.external_a.enabled=false",
            "-c",
            "mcp_servers.external_z.enabled=false",
            "fork",
            THREAD,
            "--ephemeral",
            "-m",
            "fixture-codex-last",
            "-c",
            "model_reasoning_effort=high",
            "--json"
        ]
    );
    assert_prompt(argv.last().unwrap());
    assert_eq!(terminal(&sandbox)["state"], "done");
}

#[test]
fn quiz_unset_timeout_logs_the_real_nine_hundred_second_deadline() {
    // why: Amendment 3 N2; a pure resolver test cannot prove the runner uses the default when the override is absent.
    // proves: CLAIM(quiz-default-timeout-wiring)
    // catches: hard-code another run deadline or silently retain the fixture's 30-second override.
    // reaches: when the timeout variable is absent from the provider environment, the runner logs deadline 900s.
    let sandbox = fixture("claude");
    install_stub(&sandbox, "done");
    let mut command = command(&sandbox);
    command
        .env_remove("VIGIL_QUIZ_TIMEOUT_S")
        .args(["quiz", "run", ID]);
    let output = output_within(command, Duration::from_secs(8));
    assert!(output.status.success(), "{output:?}");
    assert_eq!(terminal(&sandbox)["state"], "done");
    let log = fs::read_to_string(sandbox.state_root().join(format!("quiz-runs/{ID}.log"))).unwrap();
    assert_eq!(
        log.lines()
            .filter(|line| line.starts_with("deadline "))
            .collect::<Vec<_>>(),
        ["deadline 900s"]
    );
    let env = fs::read_to_string(sandbox.input("environment")).unwrap();
    assert!(
        env.lines().any(|line| line == "QUIZ_KEEP=keep-me"),
        "positive environment witness"
    );
    assert!(
        !env.lines()
            .any(|line| line.starts_with("VIGIL_QUIZ_TIMEOUT_S="))
    );
}

#[test]
fn quiz_codex_final_without_json_cannot_fall_back_to_an_earlier_answer() {
    // why: Amendment 3 final-message rule; a previous valid answer cannot stand in for the fork's final answer.
    // proves: CLAIM(quiz-final-message-authority)
    // catches: remember only agent_message rows containing a JSON fence and reuse a valid earlier decoy.
    // reaches: when the final message has no JSON block, the earlier complete block must not produce scores.
    for final_has_block in [false, true] {
        let sandbox = fixture("codex");
        install_stub(&sandbox, "done");
        let decoy = canned_message(&sandbox);
        let final_text = if final_has_block {
            decoy
                .replace("\"score\":9", "\"score\":4")
                .replace("\"score\":3", "\"score\":8")
        } else {
            "Final answer contains no JSON block.".into()
        };
        codex_messages(&sandbox, &[decoy, final_text]);
        let _output = run(&sandbox);
        let result = terminal(&sandbox);
        assert_eq!(
            result["state"],
            if final_has_block { "done" } else { "failed" }
        );
        assert_eq!(
            result["scores"],
            if final_has_block {
                json!([{"skill_dir":"/fixture/z-last","score":4},{"skill_dir":"/fixture/a-first","score":8}])
            } else {
                json!([])
            }
        );
    }
}

#[tokio::test]
async fn quiz_terminal_append_retries_after_its_first_lock_timeout() {
    // why: white-box budget extension; terminal() retries a bounded blocking lock, and abandoning the first helper must not drop or duplicate the row.
    // proves: CLAIM(quiz-terminal-lock-retry)
    // catches: return on the first terminal lock timeout or append without the results lock after a timeout.
    // reaches: when the terminal lock remains held past two seconds, release later yields exactly one terminal row.
    let sandbox = fixture("claude");
    install_stub(&sandbox, "gate");
    let client = connect(&sandbox).await;
    assert_eq!(call(&client, ID).await, format!("quiz {ID}: started"));
    wait_for(&sandbox.input("ready")).await;
    let runner: u32 = fs::read_to_string(sandbox.input("runner-process"))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let (lock, path) = results_lock(&sandbox);
    write(&sandbox.input("release"), "go");
    wait_for_lock(&path, &[runner]).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(
        terminal(&sandbox)["state"],
        "started",
        "cannot bypass a held lock after timeout"
    );
    lock.unlock().unwrap();
    drop(lock);
    let until = Instant::now() + Duration::from_secs(5);
    while terminal(&sandbox)["state"] == "started" && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let entries = rows(&sandbox.state_root().join("quiz-results.jsonl"));
    assert_eq!(entries.len(), 2, "one started and one terminal row");
    assert_eq!(entries[1]["state"], "done");
    client.cancel().await.unwrap();
}

#[test]
fn quiz_invalid_effective_codex_config_fails_before_provider_launch() {
    // why: white-box budget extension for the configuration parse error branch; unreadable server names cannot justify launching MCP tools unrestricted.
    // proves: CLAIM(quiz-config-fails-closed)
    // catches: ignore malformed effective config and fork with every configured MCP server still enabled.
    // reaches: quiz_codex_home_overrides_default_mcp_configuration
    let control = fixture("codex");
    install_stub(&control, "done");
    codex_messages(&control, &[canned_message(&control)]);
    let _output = run(&control);
    assert_eq!(terminal(&control)["state"], "done");
    assert!(control.input("launches").exists());
    let sandbox = fixture("codex");
    install_stub(&sandbox, "done");
    let text = canned_message(&sandbox);
    codex_messages(&sandbox, &[text]);
    let home = sandbox.input("invalid-codex-home");
    write(&home.join("config.toml"), "[mcp_servers.unterminated\n");
    let mut command = command(&sandbox);
    command.env("CODEX_HOME", &home).args(["quiz", "run", ID]);
    let _output = output_within(command, Duration::from_secs(8));
    let result = terminal(&sandbox);
    assert_eq!(result["state"], "failed");
    assert_eq!(result["scores"], json!([]));
    assert!(
        result["reason"]
            .as_str()
            .is_some_and(|text| !text.is_empty())
    );
    assert!(!sandbox.input("launches").exists());
}

#[test]
fn quiz_read_denial_cannot_produce_a_successful_self_grade() {
    // why: review denial handling protects result validity when a fork cannot reread a skill.
    // catches: ignore permission_denials, fail on unrelated tools, or let is_error override the read-denied reason.
    // reaches: a valid scored answer and exit zero accompany a real Read denial in the provider envelope.
    for (tool, is_error) in [
        (None, false),
        (Some("Write"), false),
        (Some("Read"), false),
        (Some("Read"), true),
    ] {
        let sandbox = fixture("claude");
        install_stub(&sandbox, "done");
        let mut envelope: Value =
            serde_json::from_str(&fs::read_to_string(sandbox.input("canned")).unwrap()).unwrap();
        envelope["is_error"] = json!(is_error);
        envelope["permission_denials"] = tool.map_or_else(
            || json!([]),
            |tool| {
                json!([{
                    "tool_name":tool, "tool_use_id":"denied-read-fixture",
                    "tool_input":{"file_path":"/fixture/z-last/SKILL.md"}
                }])
            },
        );
        write(&sandbox.input("canned"), &format!("{envelope}\n"));
        let output = run(&sandbox);
        assert!(output.status.success(), "{output:?}");
        let result = terminal(&sandbox);
        let actual =
            json!({"state":result["state"],"scores":result["scores"],"reason":result["reason"]});
        let expected = if tool == Some("Read") {
            json!({"state":"failed","scores":[],"reason":"read denied"})
        } else {
            json!({"state":"done","scores":[{"skill_dir":"/fixture/z-last","score":9},{"skill_dir":"/fixture/a-first","score":3}],"reason":null})
        };
        assert_eq!(actual, expected, "tool={tool:?}, is_error={is_error}");
    }
}

#[test]
fn quiz_results_text_formats_bands_and_rounds_the_mean() {
    // why: owner summaries must render band labels directly and use one decimal for comparable means.
    // catches: JSON quotes or null in the band column, missing numeric bands, or unlimited mean precision.
    // reaches: latest persisted rows include numeric, textual and absent bands with both scores and empty scores.
    let sandbox = fixture("claude");
    save_rows(
        &sandbox.state_root().join("quiz-results.jsonl"),
        &[
            json!({"quiz_id":"a-number","band":200000,"provider":"claude","state":"done","scores":[{"score":7},{"score":7},{"score":6}]}),
            json!({"quiz_id":"b-text","band":"high","provider":"codex","state":"started","scores":[]}),
            json!({"quiz_id":"c-missing","provider":"codex","state":"failed","scores":[]}),
        ],
    );
    let mut command = sandbox.command();
    command.args(["quiz", "results"]);
    let output = output_within(command, Duration::from_secs(5));
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "a-number 200000 claude done 6.7\nb-text high codex started -\nc-missing - codex failed -\n"
    );
}

#[test]
fn quiz_run_records_startup_failures_without_launching_a_provider() {
    // why: the runner promises a terminal row even when its admission facts disappear or results cannot be read.
    // catches: return early before a failed row on missing claims or a results read error, or launch despite lost facts.
    // reaches: a normal direct run completes, then the same real entry point encounters each startup fault.
    let control = fixture("claude");
    install_stub(&control, "done");
    let _output = run(&control);
    assert_eq!(terminal(&control)["state"], "done");
    assert!(control.input("launches").exists());
    for fault in ["missing-claim", "unreadable-results"] {
        let sandbox = fixture("claude");
        install_stub(&sandbox, "done");
        let path = sandbox.state_root().join("quiz-results.jsonl");
        if fault == "missing-claim" {
            let mut started = claim("claude");
            started["state"] = json!("started");
            started["started_at"] = json!("2026-12-23T10:00:00Z");
            save_rows(&path, &[started]);
            fs::remove_file(sandbox.state_root().join("quiz-claims.jsonl")).unwrap();
        } else {
            // Invalid UTF-8 forces a read error without preventing an append, even under root.
            fs::write(&path, [0xff, b'\n']).unwrap();
        }
        let _output = run(&sandbox);
        let entries: Vec<Value> = fs::read(&path)
            .unwrap()
            .split(|byte| *byte == b'\n')
            .filter_map(|line| serde_json::from_slice(line).ok())
            .collect();
        let result = entries.last().expect("retain a terminal failure row");
        assert_eq!(result["quiz_id"], ID, "{fault}");
        assert_eq!(result["state"], "failed", "{fault}");
        assert_eq!(result["scores"], json!([]));
        assert!(
            result["reason"]
                .as_str()
                .is_some_and(|reason| !reason.is_empty())
        );
        assert!(chrono::DateTime::parse_from_rfc3339(result["ended_at"].as_str().unwrap()).is_ok());
        assert!(!sandbox.input("launches").exists(), "{fault}");
        if fault == "missing-claim" {
            assert_eq!(entries.len(), 2, "preserve admission and append failure");
            assert_eq!(result["started_at"], "2026-12-23T10:00:00Z");
            assert_eq!(result["provider"], "claude");
            assert_eq!(result["thread"], THREAD);
        }
    }
}

#[tokio::test]
async fn quiz_scope_matches_only_enabled_claim_threads_before_writing() {
    // why: admission scope is the pilot's off switch and must fail closed without creating results state.
    // catches: default-on, lossy UTF-8, inline-comment stripping, matching a harness id, or locking before scope.
    // reaches: both providers launch for an exact thread, wildcard or trimmed CRLF line; other scope forms do nothing.
    for provider in ["claude", "codex"] {
        for case in [
            "absent",
            "unlisted",
            "listed",
            "wildcard",
            "comments",
            "crlf",
            "directory",
            "non-utf8",
            "inline-comment",
        ] {
            let sandbox = fixture(provider);
            install_stub(&sandbox, "done");
            if provider == "codex" {
                codex_messages(&sandbox, &[canned_message(&sandbox)]);
            }
            let scope = sandbox.state_root().join("quiz-scope");
            fs::remove_file(&scope).unwrap();
            match case {
                "absent" => {}
                "unlisted" => write(&scope, "parent-T3_THREAD_ID\nother-thread\n"),
                "listed" => write(&scope, THREAD),
                "wildcard" => write(&scope, "*\n"),
                "comments" => write(&scope, &format!("# *\n  # {THREAD}\n \r\n")),
                "crlf" => write(&scope, &format!("# ignored\r\n  {THREAD}  \r\n")),
                "directory" => fs::create_dir(&scope).unwrap(),
                "non-utf8" => fs::write(&scope, [0xff, b'\n', b'*', b'\n']).unwrap(),
                "inline-comment" => write(&scope, &format!("{THREAD} # note\n")),
                _ => unreachable!(),
            }
            let enabled = matches!(case, "listed" | "wildcard" | "crlf");
            let client = connect(&sandbox).await;
            assert_eq!(
                call(&client, ID).await,
                format!("quiz {ID}: {}", if enabled { "started" } else { "unknown" }),
                "{provider}/{case}"
            );
            if enabled {
                wait_for(&sandbox.input("ready")).await;
                let until = Instant::now() + Duration::from_secs(5);
                while terminal(&sandbox)["state"] == "started" && Instant::now() < until {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert_eq!(terminal(&sandbox)["state"], "done", "{provider}/{case}");
            } else {
                assert!(
                    !sandbox.state_root().join("quiz-results.jsonl").exists(),
                    "{case}: no result write"
                );
                assert!(
                    !sandbox
                        .state_root()
                        .join("quiz-results.jsonl.lock")
                        .exists(),
                    "{case}: no lock creation"
                );
                assert!(
                    !sandbox.input("launches").exists(),
                    "{case}: no provider launch"
                );
            }
            client.cancel().await.unwrap();
        }
    }
}

#[tokio::test]
async fn quiz_out_of_scope_never_waits_for_a_held_results_lock() {
    // why: budget extension for admission ordering; disabled sessions must not queue behind an enabled session.
    // catches: check scope only after acquiring the two-second results lock.
    // reaches: scope-enabled admission is witnessed by quiz_scope_matches_only_enabled_claim_threads_before_writing.
    let sandbox = fixture("claude");
    install_stub(&sandbox, "done");
    fs::remove_file(sandbox.state_root().join("quiz-scope")).unwrap();
    let (lock, _) = results_lock(&sandbox);
    let client = connect(&sandbox).await;
    let before = Instant::now();
    let reply = tokio::time::timeout(Duration::from_secs(1), call(&client, ID))
        .await
        .expect("disabled admission must return within one second despite the lock");
    assert_eq!(reply, format!("quiz {ID}: unknown"));
    assert!(before.elapsed() < Duration::from_secs(1));
    assert!(!sandbox.state_root().join("quiz-results.jsonl").exists());
    lock.unlock().unwrap();
    client.cancel().await.unwrap();
}

#[test]
fn quiz_fork_scrubs_session_channels_and_logs_only_environment_names() {
    // why: inherited messaging and panel credentials can connect a private fork to its parent session.
    // catches: retain messaging variables or either T3 prefix, remove auth or entrypoint, omit names, or print secrets.
    // reaches: a real provider stub captures the post-scrub environment for both providers.
    let removed = [
        "CLAUDE_CODE_MESSAGING_SOCKET",
        "CLAUDE_CODE_MESSAGING_TOKEN",
        "CLAUDE_CODE_LAUNCHED_BY_SESSION_IDS",
        "CLAUDE_CODE_CHILD_NOTES_DIR",
        "CLAUDE_CODE_CHILD_SESSION",
        "T3_PANEL_TOKEN",
        "T3CODE_PROBE",
    ];
    let kept_secret = "fixture-oauth-kept-secret-9234";
    let removed_secret = "fixture-channel-removed-secret-8123";
    for provider in ["claude", "codex"] {
        let sandbox = fixture(provider);
        install_stub(&sandbox, "done");
        if provider == "codex" {
            codex_messages(&sandbox, &[canned_message(&sandbox)]);
        }
        let mut command = command(&sandbox);
        for name in removed {
            command.env(name, removed_secret);
        }
        command
            .env("CLAUDE_CODE_ENTRYPOINT", "fixture-sdk")
            .env("CLAUDE_CODE_OAUTH_TOKEN", kept_secret)
            .env("CODEX_PROBE_KEEP", "fixture-codex")
            .env("ANTHROPIC_PROBE_KEEP", "fixture-anthropic")
            .args(["quiz", "run", ID]);
        let output = output_within(command, Duration::from_secs(8));
        assert!(output.status.success(), "{output:?}");
        assert_eq!(terminal(&sandbox)["state"], "done");
        let environment = fs::read_to_string(sandbox.input("environment")).unwrap();
        let entries: std::collections::BTreeMap<_, _> = environment
            .lines()
            .filter_map(|line| line.split_once('='))
            .collect();
        for name in removed {
            assert!(!entries.contains_key(name), "{provider}: remove {name}");
        }
        assert_eq!(entries.get("CLAUDE_CODE_ENTRYPOINT"), Some(&"fixture-sdk"));
        assert_eq!(entries.get("CLAUDE_CODE_OAUTH_TOKEN"), Some(&kept_secret));
        assert_eq!(entries.get("CODEX_PROBE_KEEP"), Some(&"fixture-codex"));
        assert_eq!(
            entries.get("ANTHROPIC_PROBE_KEEP"),
            Some(&"fixture-anthropic")
        );
        let expected_names: Vec<_> = entries
            .keys()
            .copied()
            .filter(|name| {
                ["CLAUDE", "CODEX", "T3", "ANTHROPIC"]
                    .iter()
                    .any(|prefix| name.starts_with(*prefix))
            })
            .collect();
        let log_path = sandbox.state_root().join(format!("quiz-runs/{ID}.log"));
        let log = fs::read_to_string(&log_path).unwrap();
        assert_eq!(
            log.lines()
                .filter(|line| line.starts_with("env-names:"))
                .collect::<Vec<_>>(),
            [format!("env-names: {}", expected_names.join(" "))]
        );
        for path in [
            log_path,
            sandbox.state_root().join(format!("quiz-runs/{ID}.out")),
            sandbox.state_root().join("quiz-results.jsonl"),
        ] {
            let text = fs::read_to_string(&path).unwrap();
            for secret in [kept_secret, removed_secret] {
                assert!(
                    !text.contains(secret),
                    "{}: no secret values",
                    path.display()
                );
            }
        }
    }
}

#[test]
fn quiz_claude_turn_floor_preserves_provider_error_priority() {
    // why: the minimum turn count is a format and empty-run guard, not evidence that any skill was reread.
    // catches: absent counts pass, counts below two pass, or the floor hides a denial or provider error.
    // reaches: a valid scored Claude envelope passes at two turns, while distinct count and error cases fail.
    for case in [
        "zero",
        "one",
        "two",
        "absent",
        "null",
        "string",
        "error-one",
        "error-absent",
        "denied-zero",
    ] {
        let sandbox = fixture("claude");
        install_stub(&sandbox, "done");
        let mut envelope: Value =
            serde_json::from_str(&fs::read_to_string(sandbox.input("canned")).unwrap()).unwrap();
        match case {
            "zero" | "denied-zero" => envelope["num_turns"] = json!(0),
            "one" | "error-one" => envelope["num_turns"] = json!(1),
            "two" => envelope["num_turns"] = json!(2),
            "null" => envelope["num_turns"] = Value::Null,
            "string" => envelope["num_turns"] = json!("2"),
            "absent" | "error-absent" => {
                envelope.as_object_mut().unwrap().remove("num_turns");
            }
            _ => unreachable!(),
        }
        envelope["is_error"] = json!(matches!(case, "error-one" | "error-absent" | "denied-zero"));
        if case == "denied-zero" {
            envelope["permission_denials"] = json!([{"tool_name":"Read"}]);
        }
        write(&sandbox.input("canned"), &format!("{envelope}\n"));
        let _output = run(&sandbox);
        let result = terminal(&sandbox);
        let reason = match case {
            "zero" | "one" => json!("no tool turn"),
            "error-one" | "error-absent" => json!("provider reported error"),
            "denied-zero" => json!("read denied"),
            "two" => Value::Null,
            _ => json!("missing num_turns"),
        };
        assert_eq!(
            json!({"state":result["state"],"reason":result["reason"],"scores":result["scores"]}),
            json!({"state":if case=="two" {"done"} else {"failed"},"reason":reason,
                "scores":if case=="two" {json!([{"skill_dir":"/fixture/z-last","score":9},{"skill_dir":"/fixture/a-first","score":3}])} else {json!([])}}),
            "{case}"
        );
    }
}

#[test]
fn quiz_missing_claim_only_finalizes_an_unfinished_admission() {
    // why: a typo or already completed quiz must not create a permanent failure over the owner's history.
    // catches: append failure for every missing claim, accept any earlier started row, or lose admitted startup failure handling.
    // reaches: the same missing-claim CLI finalizes latest-started but refuses no admission and latest-done.
    for case in ["started", "absent", "done"] {
        let sandbox = fixture("claude");
        install_stub(&sandbox, "done");
        fs::remove_file(sandbox.state_root().join("quiz-claims.jsonl")).unwrap();
        let path = sandbox.state_root().join("quiz-results.jsonl");
        if case != "absent" {
            let mut started = claim("claude");
            started["state"] = json!("started");
            started["started_at"] = json!("2026-12-23T10:00:00Z");
            let mut history = vec![started.clone()];
            if case == "done" {
                started["state"] = json!("done");
                history.push(started);
            }
            save_rows(&path, &history);
        }
        let before = fs::read(&path).ok();
        let output = run(&sandbox);
        if case == "started" {
            assert!(output.status.success(), "{output:?}");
            assert_eq!(terminal(&sandbox)["state"], "failed");
            assert_eq!(terminal(&sandbox)["reason"], "unknown quiz id");
            assert_eq!(rows(&path).len(), 2);
        } else {
            assert!(!output.status.success(), "{case}: unknown quiz is an error");
            assert_eq!(
                String::from_utf8(output.stderr).unwrap(),
                "error: unknown quiz id\n"
            );
            assert_eq!(
                fs::read(&path).ok(),
                before,
                "{case}: no result file creation or change"
            );
            if case == "absent" {
                assert!(!path.exists(), "no results file for an unknown id");
            }
        }
        assert!(!sandbox.input("launches").exists());
    }
}
