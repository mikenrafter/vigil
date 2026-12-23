//! Private fork admission, execution and owner-only result listing.
mod fork;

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

fn append(root: &Path, row: &Value) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join("quiz-results.jsonl"))?;
    let mut bytes = serde_json::to_vec(row)?;
    bytes.push(b'\n');
    file.write_all(&bytes)?;
    file.sync_all()?;
    File::open(root)?.sync_all()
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
            Ok(_lock) => return append(root, row),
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

/// Admit once under the results lock, durably recording before any spawn.
/// Failure replies stay opaque; a failed spawn leaves a terminal failure row.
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
    let Ok(existing) = rows(&root.join("quiz-results.jsonl")) else {
        return reply("not started");
    };
    if existing.iter().any(|row| row["quiz_id"] == id) {
        return reply("already started");
    }
    let mut row = result_row(&claim, "started");
    if append(root, &row).is_err() {
        return reply("not started");
    }
    if let Err(error) = spawn(root, id) {
        row["state"] = json!("failed");
        row["reason"] = json!(error.to_string());
        row["ended_at"] = json!(chrono::Utc::now().to_rfc3339());
        let _ = append(root, &row);
        return reply("not started");
    }
    reply("started")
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

/// Latest row per id, sorted by id; results are never read by hooks.
pub fn results(root: &Path) -> io::Result<Vec<Value>> {
    let mut latest = BTreeMap::new();
    for row in rows(&root.join("quiz-results.jsonl"))? {
        if let Some(id) = row["quiz_id"].as_str() {
            latest.insert(id.to_owned(), row);
        }
    }
    Ok(latest.into_values().collect())
}

/// Run a known claim or finalize its unfinished admission after the claim is lost.
/// Unknown ids without a latest started row return an error without writing.
pub async fn run(root: &Path, id: &str) -> anyhow::Result<()> {
    let claim = claim(root, id);
    let fallback = json!({"quiz_id": id});
    let mut row = result_row(claim.as_ref().unwrap_or(&fallback), "failed");
    let previous = rows(&root.join("quiz-results.jsonl"));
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
    Ok(())
}
