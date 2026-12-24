//! What a hook may learn from the results log: one bounded read of its newest
//! rows. It takes no lock, so a row still being appended is skipped until the
//! next hook.
use super::{RESULTS, instruction, side_chat::expired};
use crate::{cache::read_tail_from, meter::MeteredFile};
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::Value;
use std::{collections::BTreeSet, io, path::Path};

/// Rows beyond either bound are not seen: an old side chat becomes an ordinary
/// session again [quiz_taken_scan_obeys_row_and_byte_bounds].
const TAIL_BYTES: u64 = 256 * 1024;
const TAIL_ROWS: usize = 256;
const CORRECTION_HOURS: i64 = 24;

pub(crate) struct Tail(Vec<u8>);

/// One finished check whose misses the claim thread should hear about.
pub(crate) struct Correction {
    pub(crate) id: String,
    pub(crate) lines: Vec<String>,
}

impl Tail {
    pub(crate) fn read(root: &Path) -> io::Result<Option<Self>> {
        let mut file = match MeteredFile::open(&root.join(RESULTS)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let bytes = read_tail_from(&mut file, TAIL_BYTES)?;
        Ok((!bytes.is_empty()).then_some(Self(bytes)))
    }

    /// Newest first. `naming` skips parsing rows that cannot concern the caller;
    /// session ids are plain ASCII, so JSON never escapes them.
    fn rows(&self, naming: &str) -> impl Iterator<Item = Value> {
        self.0
            .split(|byte| *byte == b'\n')
            .rev()
            .filter(|line| !line.is_empty())
            .take(TAIL_ROWS)
            .filter(move |line| memchr::memmem::find(line, naming.as_bytes()).is_some())
            .filter_map(|line| serde_json::from_slice(line).ok())
    }

    /// Whether `session` took a check, even one it has since finished.
    pub(crate) fn is_taken_by(&self, session: &str) -> bool {
        self.rows(session)
            .any(|row| row["state"] == "taken" && row["session"] == session)
    }

    /// Whether `prompt` sends `session` to a check that is still waiting for its
    /// side chat. T3 wraps the sentence in a header, so it may sit anywhere.
    pub(crate) fn invites(
        &self,
        prompt: &str,
        session: &str,
        now: DateTime<Utc>,
        timeout: u64,
    ) -> bool {
        if !super::starts_check(prompt) {
            return false;
        }
        let mut seen = BTreeSet::new();
        self.rows("").any(|row| {
            let Some(id) = row["quiz_id"].as_str() else {
                return false;
            };
            // Only an id's newest row counts: a taken or finished check invites nobody.
            seen.insert(id.to_owned())
                && row["mode"] == "t3"
                && row["state"] == "started"
                && row["thread"] != session
                && !expired(&row, now, timeout)
                && prompt.contains(&instruction(id))
        })
    }

    /// Finished checks of `session` with misses from the last 24 hours, oldest
    /// first. T3 rows end at `finished_at`, headless rows at `ended_at`.
    pub(crate) fn corrections(&self, session: &str, now: DateTime<Utc>) -> Vec<Correction> {
        let mut seen = BTreeSet::new();
        let mut found: Vec<_> = self
            .rows(session)
            .filter(|row| row["state"] == "done" && row["thread"] == session)
            .filter_map(|row| {
                let id = row["quiz_id"].as_str()?;
                if !seen.insert(id.to_owned()) {
                    return None;
                }
                let ended = row["finished_at"].as_str().or(row["ended_at"].as_str())?;
                let ended = DateTime::parse_from_rfc3339(ended).ok()?;
                let lines: Vec<_> = row["misses"]
                    .as_array()?
                    .iter()
                    .filter_map(correction)
                    .collect();
                (now.signed_duration_since(ended) <= TimeDelta::hours(CORRECTION_HOURS)
                    && !lines.is_empty())
                .then(|| Correction {
                    id: id.to_owned(),
                    lines,
                })
            })
            .collect();
        found.reverse();
        found
    }
}

fn correction(miss: &Value) -> Option<String> {
    Some(format!(
        "vigil quiz: you missed part of skill {}: {}. Reread its SKILL.md before continuing.",
        miss["skill"].as_str()?,
        miss["part"].as_str()?
    ))
}
