use serde::Deserialize;
use serde_json::{Value, json};
use std::path::PathBuf;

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
