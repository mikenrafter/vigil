use anyhow::{Context, bail};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

struct Session {
    cwd: PathBuf,
    model: Option<String>,
    effort: Option<String>,
}

fn session(root: &Path, claim: &Value) -> anyhow::Result<Session> {
    let provider = claim["provider"].as_str().context("missing provider")?;
    let thread = claim["thread"].as_str().context("missing thread")?;
    let ledger: Value = serde_json::from_slice(&fs::read(root.join("hook-claims.json"))?)?;
    let key = format!(
        "{}:{thread}",
        if provider == "claude" {
            "claude-code"
        } else {
            provider
        }
    );
    let quiz = &ledger[&key]["quiz"];
    let path = Path::new(
        quiz["cursor"]["path"]
            .as_str()
            .context("missing transcript")?,
    );
    let rows = super::rows(path)?;
    if rows.is_empty() {
        bail!("missing transcript rows");
    }
    let mut model = None;
    let mut effort = None;
    let cwd = if provider == "claude" {
        let mut cwd = None;
        for row in &rows {
            if row["isSidechain"] == true {
                continue;
            }
            if cwd.is_none()
                && let Some(dir) = row["cwd"].as_str()
            {
                let encoded: String = dir
                    .chars()
                    .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                    .collect();
                if path
                    .parent()
                    .and_then(Path::file_name)
                    .and_then(|s| s.to_str())
                    == Some(encoded.as_str())
                {
                    cwd = Some(PathBuf::from(dir));
                }
            }
            if row["type"] == "assistant"
                && let Some(name) = row["message"]["model"]
                    .as_str()
                    .filter(|name| *name != "<synthetic>")
            {
                model = Some(name.to_owned());
            }
        }
        cwd
    } else if provider == "codex" {
        for row in &rows {
            if row["type"] == "turn_context" {
                model = row["payload"]["model"].as_str().map(str::to_owned);
                effort = row["payload"]["effort"].as_str().map(str::to_owned);
            }
        }
        quiz["session"]["cwd"]
            .as_str()
            .map(PathBuf::from)
            .or_else(|| {
                rows.iter()
                    .find(|r| r["type"] == "session_meta")
                    .and_then(|r| r["payload"]["cwd"].as_str())
                    .map(PathBuf::from)
            })
    } else {
        bail!("unsupported provider");
    };
    Ok(Session {
        cwd: cwd.context("missing session cwd")?,
        model,
        effort,
    })
}

fn prompt(claim: &Value) -> anyhow::Result<String> {
    let skills = claim["eligible_skills"]
        .as_array()
        .context("missing skills")?;
    let dirs: Vec<&str> = skills
        .iter()
        .map(|s| s["skill_dir"].as_str().context("invalid skill directory"))
        .collect::<anyhow::Result<_>>()?;
    Ok(include_str!("prompt.txt")
        .replace("{directories}", &dirs.join("\n"))
        .replace(
            "{files}",
            &dirs
                .iter()
                .map(|dir| format!("{dir}/SKILL.md"))
                .collect::<Vec<_>>()
                .join("\n"),
        ))
}

fn command(claim: &Value, session: &Session) -> anyhow::Result<tokio::process::Command> {
    let thread = claim["thread"].as_str().context("missing thread")?;
    let claude = claim["provider"] == "claude";
    let binary = std::env::var_os(if claude {
        "VIGIL_QUIZ_CLAUDE"
    } else {
        "VIGIL_QUIZ_CODEX"
    })
    .unwrap_or_else(|| if claude { "claude" } else { "codex" }.into());
    let mut command = tokio::process::Command::new(binary);
    if claude {
        command.args([
            "-p",
            "--resume",
            thread,
            "--fork-session",
            "--no-session-persistence",
            "--permission-mode",
            "dontAsk",
        ]);
        if let Some(model) = &session.model {
            command.args(["--model", model]);
        }
        command.args(["--allowedTools", "Read", "--output-format", "json"]);
    } else {
        command.args(["exec", "--sandbox", "read-only"]);
        let home = std::env::var_os("CODEX_HOME")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".codex")));
        if let Some(home) = home {
            match fs::read_to_string(home.join("config.toml")) {
                Ok(text) => {
                    let config = text.parse::<toml_edit::DocumentMut>()?;
                    if let Some(servers) = config
                        .get("mcp_servers")
                        .and_then(|item| item.as_table_like())
                    {
                        let mut names: Vec<_> = servers.iter().map(|(name, _)| name).collect();
                        names.sort();
                        for name in names {
                            command
                                .arg("-c")
                                .arg(format!("mcp_servers.{name}.enabled=false"));
                        }
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        command.args(["fork", thread, "--ephemeral"]);
        if let Some(model) = &session.model {
            command.args(["-m", model]);
        }
        if let Some(effort) = &session.effort {
            command
                .arg("-c")
                .arg(format!("model_reasoning_effort={effort}"));
        }
        command.arg("--json");
    }
    command
        .arg(prompt(claim)?)
        .current_dir(&session.cwd)
        .env("VIGIL_QUIZ_FORK", "1");
    for name in crate::notice_ops::NOTICE_SESSION_ENV_VARS
        .iter()
        .copied()
        .chain([
            "T3_THREAD_ID",
            "CLAUDE_CODE_MESSAGING_SOCKET",
            "CLAUDE_CODE_MESSAGING_TOKEN",
            "CLAUDE_CODE_LAUNCHED_BY_SESSION_IDS",
            "CLAUDE_CODE_CHILD_NOTES_DIR",
            "CLAUDE_CODE_CHILD_SESSION",
        ])
    {
        command.env_remove(name);
    }
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"T3_")
            || name.as_encoded_bytes().starts_with(b"T3CODE_")
        {
            command.env_remove(name);
        }
    }
    Ok(command)
}

fn environment_names(command: &tokio::process::Command) -> Vec<String> {
    let mut names: BTreeSet<_> = std::env::vars_os().map(|(name, _)| name).collect();
    for (name, value) in command.as_std().get_envs() {
        if value.is_some() {
            names.insert(name.to_owned());
        } else {
            names.remove(name);
        }
    }
    names
        .into_iter()
        .map(|name| name.to_string_lossy().into_owned())
        .filter(|name| {
            ["CLAUDE", "CODEX", "T3", "ANTHROPIC"]
                .iter()
                .any(|prefix| name.starts_with(*prefix))
        })
        .collect()
}

fn scores(text: &str, claim: &Value) -> anyhow::Result<Value> {
    let (_, tail) = text
        .rsplit_once("```json")
        .context("missing final JSON block")?;
    let (block, _) = tail.split_once("```").context("unterminated JSON block")?;
    let parsed: Value = serde_json::from_str(block)?;
    let skills = parsed["skills"].as_array().context("invalid scores")?;
    let expected: BTreeSet<_> = claim["eligible_skills"]
        .as_array()
        .context("invalid scores")?
        .iter()
        .filter_map(|s| s["skill_dir"].as_str())
        .collect();
    let mut seen = BTreeSet::new();
    let mut scores = Vec::new();
    for skill in skills {
        let dir = skill["skill_dir"].as_str().context("invalid scores")?;
        let score = skill["score"]
            .as_u64()
            .filter(|s| *s <= 10)
            .context("invalid scores")?;
        if !seen.insert(dir) {
            bail!("invalid scores");
        }
        scores.push(json!({"skill_dir":dir,"score":score}));
    }
    if seen != expected {
        bail!("invalid scores");
    }
    Ok(json!(scores))
}

fn parse_output(raw: &str, claim: &Value) -> anyhow::Result<Value> {
    let mut fields = json!({"state":"done"});
    let text = if claim["provider"] == "claude" {
        let envelope: Value = serde_json::from_str(raw)?;
        if envelope["permission_denials"]
            .as_array()
            .is_some_and(|denials| denials.iter().any(|denial| denial["tool_name"] == "Read"))
        {
            bail!("read denied");
        }
        if envelope["is_error"] == true {
            bail!("provider reported error");
        }
        let turns = envelope["num_turns"]
            .as_i64()
            .context("missing num_turns")?;
        if turns < 2 {
            bail!("no tool turn");
        }
        if let Some(id) = envelope["session_id"].as_str() {
            fields["fork_session"] = json!(id);
        }
        envelope["result"]
            .as_str()
            .context("missing result")?
            .to_owned()
    } else {
        let mut final_message = None;
        for row in raw
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        {
            if row["type"] == "thread.started" {
                fields["fork_session"] = row["thread_id"].clone();
            }
            if row["type"] == "item.completed" && row["item"]["type"] == "agent_message" {
                final_message = row["item"]["text"].as_str().map(str::to_owned);
            }
        }
        final_message.context("missing final message")?
    };
    fields["scores"] = scores(&text, claim)?;
    Ok(fields)
}

pub(super) async fn execute(root: &Path, id: &str, claim: &Value) -> anyhow::Result<Value> {
    let session = session(root, claim)?;
    let runs = root.join("quiz-runs");
    fs::create_dir_all(&runs)?;
    let mut log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(runs.join(format!("{id}.log")))?;
    let output = runs.join(format!("{id}.out"));
    let mut command = command(claim, &session)?;
    command
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&output)?)
        .stderr(log.try_clone()?);
    crate::process::lead_own_group(&mut command);
    let seconds = super::timeout_seconds(std::env::var("VIGIL_QUIZ_TIMEOUT_S").ok().as_deref());
    writeln!(log, "env-names: {}", environment_names(&command).join(" "))?;
    writeln!(log, "deadline {seconds}s")?;
    let mut child = command.spawn()?;
    let pgid = child.id().context("missing child pid")? as i32;
    let mut guard = crate::process::GroupGuard::of(&child);
    let status = match tokio::time::timeout(Duration::from_secs(seconds), child.wait()).await {
        Ok(status) => status?,
        Err(_) => {
            // TERM reaches the entire provider group; KILL follows even if the
            // leader exits early [slice2-spec Amendment 3; quiz_timeout_kills_descendants_and_records_terminal_state].
            unsafe extern "C" {
                fn kill(pid: i32, signal: i32) -> i32;
            }
            unsafe {
                kill(-pgid, 15);
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
            guard.kill_now();
            let status = child.wait().await?;
            return Ok(json!({"state":"timeout","exit_code":status.code(),"scores":[]}));
        }
    };
    guard.kill_now();
    let mut fields = match parse_output(&fs::read_to_string(output)?, claim) {
        Ok(fields) if status.success() => fields,
        Ok(_) => json!({"state":"failed","reason":"provider exited unsuccessfully","scores":[]}),
        Err(error) => json!({"state":"failed","reason":error.to_string(),"scores":[]}),
    };
    fields["exit_code"] = json!(status.code());
    Ok(fields)
}
