//! Private fork admission, execution and owner-only result listing.
mod fork;
mod misses;
mod side_chat;
mod tail;

pub(crate) use tail::Tail;

use anyhow::Context;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::Path,
    process::Stdio,
    sync::mpsc,
    time::Duration,
};

const RESULTS: &str = "quiz-results.jsonl";
const SUGGESTIONS: &str = "quiz-suggestions.jsonl";

/// Resolve the deadline shared by the CLI and its timeout tests.
pub fn timeout_seconds(value: Option<&str>) -> u64 {
    value
        .and_then(|s| s.parse().ok())
        .filter(|s| *s > 0)
        .unwrap_or(900)
}

pub fn is_fork() -> bool {
    std::env::var("VIGIL_QUIZ_FORK").as_deref() == Ok("1")
}

fn rows(path: &Path) -> io::Result<Vec<Value>> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(text
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}

fn claim(root: &Path, id: &str) -> Option<Value> {
    rows(&root.join("quiz-claims.jsonl"))
        .ok()?
        .into_iter()
        .rev()
        .find(|row| row["quiz_id"] == id)
        .filter(|row| row["outcome"] == "triggered")
}

fn lock(root: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join("quiz-results.jsonl.lock"))?;
    let (send, receive) = mpsc::sync_channel(0);
    // A timed-out receiver owns no file; a late lock acquisition only closes it
    // [slice2-spec Amendment 3; quiz_admission_refuses_write_lock_and_spawn_failures_without_launching].
    std::thread::spawn(move || {
        let result = file.lock().map(|()| file);
        let _ = send.send(result);
    });
    receive
        .recv_timeout(Duration::from_secs(2))
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "results lock timed out"))?
}

fn append(root: &Path, name: &str, rows: &[Value]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join(name))?;
    let mut bytes = Vec::new();
    for row in rows {
        serde_json::to_writer(&mut bytes, row)?;
        bytes.push(b'\n');
    }
    file.write_all(&bytes)?;
    file.sync_all()?;
    File::open(root)?.sync_all()
}

fn append_result(root: &Path, row: &Value) -> io::Result<()> {
    append(root, RESULTS, std::slice::from_ref(row))
}

fn result_row(claim: &Value, state: &str) -> Value {
    let mut row = json!({"quiz_id":claim["quiz_id"], "state":state, "started_at":chrono::Utc::now().to_rfc3339(), "scores":[]});
    for key in ["thread", "provider", "band", "measured_tokens"] {
        row[key] = claim[key].clone();
    }
    row
}

fn terminal(root: &Path, row: &Value) -> io::Result<()> {
    loop {
        match lock(root) {
            Ok(_lock) => return append_result(root, row),
            Err(error) if error.kind() == io::ErrorKind::TimedOut => continue,
            Err(error) => return Err(error),
        }
    }
}

fn scope_enabled(root: &Path, claim: &Value) -> bool {
    let Some(thread) = claim["thread"].as_str() else {
        return false;
    };
    fs::read_to_string(root.join("quiz-scope")).is_ok_and(|scope| {
        scope.lines().map(str::trim).any(|line| {
            !line.is_empty() && !line.starts_with('#') && (line == "*" || line == thread)
        })
    })
}

fn skill_dirs(claim: &Value) -> anyhow::Result<Vec<&str>> {
    claim["eligible_skills"]
        .as_array()
        .context("missing skills")?
        .iter()
        .map(|skill| {
            skill["skill_dir"]
                .as_str()
                .context("invalid skill directory")
        })
        .collect()
}

/// Fill a prompt template with the claim's skills, in claim order.
fn prompt(template: &str, claim: &Value) -> anyhow::Result<String> {
    let dirs = skill_dirs(claim)?;
    let files: Vec<_> = dirs.iter().map(|dir| format!("{dir}/SKILL.md")).collect();
    Ok(template
        .replace("{directories}", &dirs.join("\n"))
        .replace("{files}", &files.join("\n")))
}

/// An agent sends this prompt, so it is never the owner's own work.
pub(crate) fn starts_check(prompt: &str) -> bool {
    prompt.contains(INSTRUCTION_PREFIX)
}

const INSTRUCTION_PREFIX: &str = "Call mcp__vigil__quiz with quiz_id \"";

/// Hooks give this sentence to the main thread and recognise it in a side chat.
pub(crate) fn instruction(id: &str) -> String {
    format!("{INSTRUCTION_PREFIX}{id}\".")
}

/// Admit once under the results lock, durably recording before any spawn.
/// Failure replies stay opaque; a failed spawn leaves a terminal failure row.
/// A claim made under T3 forks into a side chat instead of spawning.
pub fn start(root: &Path, id: &str) -> String {
    let reply = |state| format!("quiz {id}: {state}");
    if is_fork() {
        return reply("unknown");
    }
    let Some(claim) = claim(root, id) else {
        return reply("unknown");
    };
    if !scope_enabled(root, &claim) {
        return reply("unknown");
    }
    let Ok(_lock) = lock(root) else {
        return reply("not started");
    };
    let Ok(existing) = rows(&root.join(RESULTS)) else {
        return reply("not started");
    };
    let caller = side_chat::Caller::from_env();
    let history: Vec<_> = existing.iter().filter(|row| row["quiz_id"] == id).collect();
    if !history.is_empty() {
        return side_chat::call_again(root, id, &claim, &history, &caller);
    }
    if caller.is_t3_claimant(&claim) {
        return side_chat::begin(root, id, &claim, &caller);
    }
    let mut row = result_row(&claim, "started");
    if append_result(root, &row).is_err() {
        return reply("not started");
    }
    if let Err(error) = spawn(root, id) {
        row["state"] = json!("failed");
        row["reason"] = json!(error.to_string());
        row["ended_at"] = json!(chrono::Utc::now().to_rfc3339());
        let _ = append_result(root, &row);
        return reply("not started");
    }
    reply("started")
}

/// Record the side chat's own grades. Only the session that took the check may
/// submit, once; an invalid submission writes nothing and may be retried.
pub fn submit(root: &Path, id: &str, scores: &Value, misses: &Value) -> String {
    let reply = |text: &str| format!("quiz {id}: {text}");
    if is_fork() {
        return reply("unknown");
    }
    let Some(claim) = claim(root, id).filter(|claim| scope_enabled(root, claim)) else {
        return reply("unknown");
    };
    let Ok(_lock) = lock(root) else {
        return reply("not recorded, the results are busy; submit again");
    };
    let Ok(existing) = rows(&root.join(RESULTS)) else {
        return reply("not recorded, the results cannot be read; submit again");
    };
    let caller = side_chat::Caller::from_env();
    let Some(taken) = existing
        .iter()
        .rev()
        .find(|row| row["quiz_id"] == id)
        .filter(|row| row["state"] == "taken" && caller.is_taker(row))
    else {
        return reply("not yours");
    };
    let done = match side_chat::finish(&claim, taken, scores, misses) {
        Ok(done) => done,
        Err(error) => return reply(&format!("not recorded, {error}")),
    };
    if append_result(root, &done).is_err() {
        return reply("not recorded, the result could not be saved; submit again");
    }
    misses::suggest(root, &done);
    reply("recorded. You can stop.")
}

fn spawn(root: &Path, id: &str) -> anyhow::Result<()> {
    let runs = root.join("quiz-runs");
    fs::create_dir_all(&runs)?;
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(runs.join(format!("{id}.log")))?;
    let mut command = tokio::process::Command::new(std::env::current_exe()?);
    command
        .arg("--root")
        .arg(root)
        .args(["quiz", "run", id])
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log);
    crate::process::lead_own_group(&mut command);
    command.spawn()?;
    Ok(())
}

/// Latest row per id, sorted by id. An abandoned T3 check shows as `expired`;
/// nothing is written, and its id stays used.
pub fn results(root: &Path) -> io::Result<Vec<Value>> {
    let mut latest = BTreeMap::new();
    for row in rows(&root.join(RESULTS))? {
        if let Some(id) = row["quiz_id"].as_str() {
            latest.insert(id.to_owned(), row);
        }
    }
    let timeout = timeout_seconds(std::env::var("VIGIL_QUIZ_TIMEOUT_S").ok().as_deref());
    let now = chrono::Utc::now();
    for row in latest.values_mut() {
        if side_chat::expired(row, now, timeout) {
            row["state"] = json!("expired");
        }
    }
    Ok(latest.into_values().collect())
}

/// Every filed skill-change suggestion, oldest first.
pub fn suggestions(root: &Path) -> io::Result<Vec<Value>> {
    rows(&root.join(SUGGESTIONS))
}

/// Run a known claim or finalize its unfinished admission after the claim is lost.
/// Unknown ids without a latest started row return an error without writing.
pub async fn run(root: &Path, id: &str) -> anyhow::Result<()> {
    let claim = claim(root, id);
    let fallback = json!({"quiz_id": id});
    let mut row = result_row(claim.as_ref().unwrap_or(&fallback), "failed");
    let previous = rows(&root.join(RESULTS));
    let mut admitted = false;
    if let Ok(previous) = &previous
        && let Some(started) = previous.iter().rev().find(|r| r["quiz_id"] == id)
    {
        admitted = started["state"] == "started";
        if claim.is_none() {
            row = result_row(started, "failed");
        }
        row["started_at"] = started["started_at"].clone();
    }
    let outcome = match (claim, previous) {
        (None, _) => {
            let error = anyhow::anyhow!("unknown quiz id");
            if !admitted {
                return Err(error);
            }
            Err(error)
        }
        (Some(_), Err(error)) => Err(error.into()),
        (Some(claim), Ok(_)) => fork::execute(root, id, &claim).await,
    };
    match outcome {
        Ok(fields) => {
            for (key, value) in fields.as_object().expect("fork fields") {
                row[key] = value.clone();
            }
        }
        Err(error) => row["reason"] = json!(error.to_string()),
    }
    row["ended_at"] = json!(chrono::Utc::now().to_rfc3339());
    terminal(root, &row)?;
    misses::suggest(root, &row);
    Ok(())
}
