//! What a check got wrong, validated once for the headless runner and the side
//! chat, and the skill-change suggestions filed from it.
use anyhow::{Context, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::{self, OpenOptions},
    io::{self, Write},
    path::Path,
};

/// A skill scored below this needs one miss; a skill at or above it takes none.
const PASS: u64 = 7;
const PART_CHARS: usize = 200;
const SUGGESTION_CHARS: usize = 400;

/// Match `misses` one to one with the already validated `scores` rows below
/// [`PASS`]. Text is kept as submitted, never cut to fit.
pub(super) fn validate(misses: &Value, scores: &Value) -> anyhow::Result<Value> {
    let misses = misses
        .as_array()
        .context("misses must be an array of {skill, part, suggestion}")?;
    let mut unexplained: BTreeSet<&str> = scores
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["score"].as_u64().is_some_and(|score| score < PASS))
        .filter_map(|row| row["skill_dir"].as_str())
        .collect();
    let mut checked = Vec::new();
    for (index, miss) in misses.iter().enumerate() {
        let skill = miss["skill"]
            .as_str()
            .with_context(|| format!("misses[{index}].skill must be a string"))?;
        ensure!(
            unexplained.remove(skill),
            "misses[{index}].skill must be a skill scored below {PASS}, named once"
        );
        checked.push(json!({
            "skill": skill,
            "part": line(miss, index, "part", PART_CHARS)?,
            "suggestion": line(miss, index, "suggestion", SUGGESTION_CHARS)?,
        }));
    }
    if let Some(skill) = unexplained.first() {
        bail!("misses needs an entry for {skill}, scored below {PASS}");
    }
    Ok(json!(checked))
}

/// A miss reaches the main thread as one hook line, so its text cannot break a
/// line or carry control characters
/// [quiz_submit_validation_leaves_take_open_for_retry].
fn line<'a>(miss: &'a Value, index: usize, field: &str, limit: usize) -> anyhow::Result<&'a str> {
    let text = miss[field]
        .as_str()
        .with_context(|| format!("misses[{index}].{field} must be a string"))?;
    ensure!(
        !text.trim().is_empty(),
        "misses[{index}].{field} must not be blank"
    );
    ensure!(
        !text
            .chars()
            .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}')),
        "misses[{index}].{field} must be one line without control characters"
    );
    ensure!(
        text.chars().count() <= limit,
        "misses[{index}].{field} must be at most {limit} characters"
    );
    Ok(text)
}

/// File one suggestion per miss of a durable `done` row. The result already
/// stands, so a failure here is only logged
/// [quiz_suggestion_write_failure_preserves_done_and_recorded_reply].
pub(super) fn suggest(root: &Path, done: &Value) {
    let ts = chrono::Utc::now().to_rfc3339();
    let rows: Vec<_> = done["misses"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|miss| {
            json!({
                "ts": ts, "quiz_id": done["quiz_id"], "thread": done["thread"],
                "skill": miss["skill"], "part": miss["part"], "suggestion": miss["suggestion"],
            })
        })
        .collect();
    if rows.is_empty() {
        return;
    }
    if let Err(error) = super::append(root, super::SUGGESTIONS, &rows)
        && let Some(id) = done["quiz_id"].as_str()
    {
        let _ = log(root, id, &format!("suggestions not saved: {error}"));
    }
}

fn log(root: &Path, id: &str, message: &str) -> io::Result<()> {
    let runs = root.join("quiz-runs");
    fs::create_dir_all(&runs)?;
    let mut log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(runs.join(format!("{id}.log")))?;
    writeln!(log, "{message}")
}
