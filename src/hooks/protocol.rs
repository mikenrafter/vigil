use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{fs, os::unix::fs::MetadataExt, path::PathBuf};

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
    Prompt,
    Tool,
}

impl Event {
    pub const fn carrier(self) -> &'static str {
        match self {
            Self::PreCompact => "PreCompact",
            Self::Restart => "SessionStart",
            Self::Prompt => "UserPromptSubmit",
            Self::Tool => "PostToolUse",
        }
    }
}

#[derive(Clone, PartialEq, Deserialize, Serialize)]
pub(super) struct RestartPosition {
    device: u64,
    inode: u64,
    offset: u64,
    modified: (i64, i64),
}

#[derive(Deserialize)]
pub(super) struct Payload {
    pub hook_event_name: String,
    pub session_id: Option<String>,
    pub source: Option<String>,
    pub transcript_path: Option<PathBuf>,
    pub cwd: Option<PathBuf>,
    pub prompt: Option<String>,
    pub tool_name: Option<String>,
    #[serde(default)]
    pub tool_input: Value,
}

impl Payload {
    pub fn event(&self) -> Option<Event> {
        match (self.hook_event_name.as_str(), self.source.as_deref()) {
            ("PreCompact", _) => Some(Event::PreCompact),
            // tq-mutant M-1900 wrong-argument assumes=A-1900 killed-by=claude_replays_summary_restart_and_model_visible_postcompact_diagnostic
            // | ("PostCompact", _) => Some(Event::Restart),
            ("SessionStart", Some("compact")) => Some(Event::Restart),
            ("UserPromptSubmit", _) => Some(Event::Prompt),
            ("PostToolUse", _) => Some(Event::Tool),
            _ => None,
        }
    }

    /// The native SessionStart payload names a transcript. Its file identity,
    /// byte position and modification time also distinguish in-place rewrites.
    /// An unavailable position leaves the restart eligible to deliver fresh state.
    pub(super) fn restart_position(&self) -> Option<RestartPosition> {
        let stat = fs::metadata(self.transcript_path.as_deref()?).ok()?;
        stat.is_file().then(|| RestartPosition {
            device: stat.dev(),
            inode: stat.ino(),
            // tq-mutant M-1928 wrong-constant assumes=A-1928 killed-by=confirmed_restarts_deliver_each_transcript_position_once,restart_recovers_after_precompact_claim_contention
            // | offset: 0,
            // | modified: (0, 0),
            offset: stat.len(),
            modified: (stat.mtime(), stat.mtime_nsec()),
        })
    }

    pub fn session(&self) -> Option<&str> {
        self.session_id.as_deref().filter(|id| {
            (1..=128).contains(&id.len())
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        })
    }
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
