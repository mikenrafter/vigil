//! The T3 path: the main thread forks itself into a visible side chat, which
//! takes the check once and submits its own result. Callers hold the results
//! lock across every read and append here.
use super::{append_result, misses, prompt, skill_dirs};
use anyhow::{Context, ensure};
use serde_json::{Value, json};
use std::path::Path;

/// Who is calling, as its own MCP server's environment names it.
pub(super) struct Caller {
    entrypoint: String,
    session: String,
    thread: String,
}

impl Caller {
    /// An unset variable reads as empty: either way the caller has no identity.
    pub(super) fn from_env() -> Self {
        let read = |name| std::env::var(name).unwrap_or_default();
        Self {
            entrypoint: read("CLAUDE_CODE_ENTRYPOINT"),
            session: read("CLAUDE_CODE_SESSION_ID"),
            thread: read("T3_THREAD_ID"),
        }
    }

    /// Only the claimed session itself, running under T3, may fork there.
    pub(super) fn is_t3_claimant(&self, claim: &Value) -> bool {
        claim["provider"] == "claude"
            && self.entrypoint == "t3-code"
            && !self.thread.is_empty()
            && !self.session.is_empty()
            && claim["thread"] == self.session
    }

    /// The session recorded by the take, whatever T3 thread it says it is in.
    pub(super) fn is_taker(&self, taken: &Value) -> bool {
        !self.session.is_empty() && taken["session"] == self.session
    }
}

fn row(source: &Value, state: &str) -> Value {
    let mut row = json!({"state": state, "mode": "t3"});
    for key in [
        "quiz_id",
        "thread",
        "provider",
        "band",
        "measured_tokens",
        "started_at",
    ] {
        row[key] = source[key].clone();
    }
    row
}

/// Record the start and tell the main thread how to fork, naming no skill.
pub(super) fn begin(root: &Path, id: &str, claim: &Value, caller: &Caller) -> String {
    let mut started = row(claim, "started");
    started["started_at"] = json!(chrono::Utc::now().to_rfc3339());
    started["t3_thread"] = json!(caller.thread);
    if append_result(root, &started).is_err() {
        return format!("quiz {id}: not started");
    }
    format!(
        "quiz {id}: fork this thread with t3_thread_transfer (action fork), then t3_thread_send the new thread exactly: {} Do not read the new thread.",
        super::instruction(id)
    )
}

/// Answer a call for an id that already has rows. The first side chat to call
/// takes the check and gets its prompt; every other caller gets a refusal.
pub(super) fn call_again(
    root: &Path,
    id: &str,
    claim: &Value,
    history: &[&Value],
    caller: &Caller,
) -> String {
    let reply = |text| format!("quiz {id}: {text}");
    let latest = history.last().expect("the id has a row");
    let open =
        latest["mode"] == "t3" && matches!(latest["state"].as_str(), Some("started" | "taken"));
    // A taken row names the side chat's T3 thread; only the start names the main one.
    let main_thread = history
        .iter()
        .rev()
        .find(|row| row["state"] == "started")
        .map(|row| &row["t3_thread"]);
    if !open
        || claim["thread"] == caller.session
        || (!caller.thread.is_empty() && main_thread.is_some_and(|main| *main == caller.thread))
    {
        return reply("already started");
    }
    if caller.session.is_empty() || caller.thread.is_empty() {
        return reply("not started");
    }
    if latest["state"] == "taken" {
        return reply("already taken");
    }
    let Ok(text) = prompt(include_str!("t3-prompt.txt"), claim) else {
        return reply("not started");
    };
    let mut taken = (*latest).clone();
    taken["state"] = json!("taken");
    taken["session"] = json!(caller.session);
    taken["t3_thread"] = json!(caller.thread);
    if append_result(root, &taken).is_err() {
        return reply("not started");
    }
    text.replace("{id}", id)
}

/// The `done` row for a valid submission, or what the side chat must correct.
pub(super) fn finish(
    claim: &Value,
    taken: &Value,
    given: &Value,
    missed: &Value,
) -> anyhow::Result<Value> {
    let scores = scores(given, claim)?;
    let mut done = row(taken, "done");
    done["misses"] = misses::validate(missed, &scores)?;
    done["scores"] = scores;
    done["finished_at"] = json!(chrono::Utc::now().to_rfc3339());
    Ok(done)
}

/// Turn the submitted object into the stored rows, in claim order.
fn scores(given: &Value, claim: &Value) -> anyhow::Result<Value> {
    let given = given
        .as_object()
        .context("scores must be an object of skill directory to integer 0-10")?;
    let dirs = skill_dirs(claim)?;
    let mut scores = Vec::new();
    for dir in &dirs {
        let score = given
            .get(*dir)
            .with_context(|| format!("scores needs an entry for {dir}"))?
            .as_u64()
            .filter(|score| *score <= 10)
            .with_context(|| format!("the score for {dir} must be an integer from 0 to 10"))?;
        scores.push(json!({"skill_dir": dir, "score": score}));
    }
    ensure!(
        given.len() == dirs.len(),
        "scores must name only the skills this check listed"
    );
    Ok(json!(scores))
}

/// A T3 check still waiting on its side chat past the deadline. A start time
/// that cannot be read counts as past it, so a broken row never looks live.
pub(super) fn expired(row: &Value, now: chrono::DateTime<chrono::Utc>, timeout: u64) -> bool {
    row["mode"] == "t3"
        && matches!(row["state"].as_str(), Some("started" | "taken"))
        && row["started_at"]
            .as_str()
            .and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok())
            .is_none_or(|at| {
                now.signed_duration_since(at).num_seconds()
                    > i64::try_from(timeout).unwrap_or(i64::MAX)
            })
}
