use crate::{
    cache::{TRANSCRIPT_TAIL_BYTES, read_tail_from},
    meter::MeteredFile,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs,
    io::{Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::PathBuf,
};

pub const INPUT_LIMIT: u64 = 4 * 1024 * 1024;
pub const OUTPUT_LIMIT: u64 = 128 * 1024;
pub const FALLBACK: &str = include_str!("copy/fallback.txt");

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Provider {
    ClaudeCode,
    Codex,
    Cursor,
}

impl Provider {
    pub const fn name(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::Codex => "codex",
            Self::Cursor => "cursor",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    PreCompact,
    Restart,
    /// A session start that follows no compaction.
    Start,
    Prompt,
    Tool,
}

impl Event {
    pub const fn carrier(self) -> &'static str {
        match self {
            Self::PreCompact => "PreCompact",
            Self::Restart | Self::Start => "SessionStart",
            Self::Prompt => "UserPromptSubmit",
            Self::Tool => "PostToolUse",
        }
    }
}

#[derive(Clone, PartialEq, Deserialize, Serialize)]
pub(super) struct RestartRecord {
    pub(super) device: u64,
    pub(super) inode: u64,
    pub(super) offset: u64,
}

#[derive(Deserialize)]
pub(super) struct Payload {
    pub hook_event_name: String,
    pub session_id: Option<String>,
    pub source: Option<String>,
    pub transcript_path: Option<PathBuf>,
    pub cwd: Option<PathBuf>,
    pub prompt: Option<String>,
    #[serde(default, rename = "isSidechain")]
    pub is_sidechain: bool,
    pub agent_id: Option<Value>,
    pub tool_name: Option<String>,
    #[serde(default)]
    pub tool_input: Value,
}

impl Payload {
    /// A subagent's hook names the parent session, which never sees its output.
    pub(super) fn is_subagent(&self) -> bool {
        self.is_sidechain || self.agent_id.is_some()
    }

    pub fn event(&self) -> Option<Event> {
        match (self.hook_event_name.as_str(), self.source.as_deref()) {
            ("PreCompact", _) => Some(Event::PreCompact),
            // tq-mutant M-1900 wrong-argument assumes=A-1900 killed-by=claude_replays_summary_restart_and_model_visible_postcompact_diagnostic
            // | ("PostCompact", _) => Some(Event::Restart),
            ("SessionStart", Some("compact")) => Some(Event::Restart),
            ("SessionStart", _) => Some(Event::Start),
            ("UserPromptSubmit", _) => Some(Event::Prompt),
            ("PostToolUse", _) => Some(Event::Tool),
            _ => None,
        }
    }

    /// Locate the latest compact record in the bounded transcript tail.
    /// Missing evidence leaves the restart eligible to deliver fresh state.
    pub(super) fn restart_record(&self, provider: Provider) -> Option<RestartRecord> {
        let path = self.transcript_path.as_deref()?;
        if !fs::metadata(path).ok()?.is_file() {
            return None;
        }
        let mut file = MeteredFile::open(path).ok()?;
        let stat = file.metadata().ok()?;
        if provider == Provider::Codex {
            let offset = codex_restart_offset(&mut file, stat.len())?;
            return Some(RestartRecord {
                device: stat.dev(),
                inode: stat.ino(),
                offset,
            });
        }
        let tail = read_tail_from(&mut file, TRANSCRIPT_TAIL_BYTES).ok()?;
        let mut end = file.stream_position().ok()?;
        let record_offset = tail.rsplit(|&byte| byte == b'\n').find_map(|line| {
            let start = end - line.len() as u64;
            end = start.saturating_sub(1);
            let row: Value = serde_json::from_slice(line).ok()?;
            let compact = match provider {
                Provider::ClaudeCode => row["isCompactSummary"] == true,
                Provider::Codex => row["type"] == "compacted",
                Provider::Cursor => false,
            };
            // tq-mutant M-1934 wrong-argument assumes=A-1934 killed-by=unrelated_transcript_append_does_not_reopen_a_restart_claim
            // | compact.then_some(stat.len())
            compact.then_some(start)
        });
        // tq-mutant M-1935 wrong-fallback assumes=A-1935 killed-by=restart_without_a_compact_record_delivers_current_context_on_replay
        // | let offset = record_offset.unwrap_or(stat.len());
        let offset = record_offset?;
        Some(RestartRecord {
            device: stat.dev(),
            inode: stat.ino(),
            // tq-mutant M-1928 wrong-constant assumes=A-1928 killed-by=confirmed_restarts_deliver_each_transcript_position_once,restart_recovers_after_precompact_claim_contention
            // | offset: 0,
            offset,
        })
    }

    pub fn session(&self) -> Option<&str> {
        self.session_id.as_deref().filter(|id| is_session_id(id))
    }
}

pub(super) fn is_session_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
}

pub fn context_output(event: Event, text: &str) -> String {
    if text.is_empty() {
        return "{}".into();
    }
    json!({"hookSpecificOutput": {
        "hookEventName": event.carrier(),
        "additionalContext": text,
    }})
    .to_string()
}

/// Search backwards by blocks, retaining line starts outside the bounded tail.
/// Only top-level compact metadata counts, including oversized records [C8, W6].
fn codex_restart_offset(file: &mut MeteredFile, len: u64) -> Option<u64> {
    let mut end = len;
    while end > 0 {
        let start = end.saturating_sub(TRANSCRIPT_TAIL_BYTES);
        file.seek(SeekFrom::Start(start)).ok()?;
        let mut block = Vec::new();
        (&mut *file)
            .take((end - start + 4096).min(len - start))
            .read_to_end(&mut block)
            .ok()?;
        let starts = memchr::memchr_iter(b'\n', &block[..(end - start) as usize])
            .map(|index| index + 1)
            .filter(|index| *index < block.len())
            .collect::<Vec<_>>();
        for index in starts.into_iter().rev().chain((start == 0).then_some(0)) {
            let rest = &block[index..];
            let newline = memchr::memchr(b'\n', rest);
            let line = &rest[..newline.unwrap_or(rest.len())];
            if super::quiz::compact_prefix(line, newline.is_none(), Provider::Codex) {
                return Some(start + index as u64);
            }
        }
        end = start;
    }
    None
}
