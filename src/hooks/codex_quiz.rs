use super::skills::Directories;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct Session {
    excluded: bool,
    metadata_seen: bool,
    cwd: Option<PathBuf>,
}

impl Session {
    pub(super) fn unknown(&self) -> bool {
        !self.metadata_seen
    }

    pub(super) fn observe(&mut self, row: &Value) {
        if row["type"] == "session_meta" && !self.metadata_seen {
            self.metadata_seen = true;
            let meta = &row["payload"];
            self.excluded = meta["source"].get("subagent").is_some()
                || meta["originator"] == "codex_exec"
                || meta["source"] == "exec";
            self.cwd = meta["cwd"].as_str().map(PathBuf::from);
        }
    }

    pub(super) fn allowed(&self) -> bool {
        !self.excluded
    }
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct Observations {
    pending: BTreeMap<String, Call>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Call {
    commands: Vec<Vec<PathBuf>>,
    at: i64,
    usage: Usage,
    succeeded: Option<Vec<bool>>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
enum Usage {
    Waiting,
    Observed(Option<u64>),
}

impl Observations {
    pub(super) fn invalidate_usage(&mut self) {
        for call in self.pending.values_mut() {
            if call.usage == Usage::Waiting {
                call.usage = Usage::Observed(None);
            }
        }
    }

    pub(super) fn row(
        &mut self,
        row: &Value,
        session: &Session,
        offset: u64,
        cwd: Option<&Path>,
        dirs: &Directories,
    ) -> Vec<(PathBuf, i64, Option<u64>)> {
        if !session.allowed() {
            return Vec::new();
        }
        if is_usage(row) {
            let tokens = usage_tokens(row);
            for call in self.pending.values_mut() {
                if call.usage == Usage::Waiting {
                    call.usage = Usage::Observed(tokens);
                }
            }
        }
        if row["type"] == "response_item" {
            let payload = &row["payload"];
            if let Some(id) = payload["call_id"].as_str() {
                if payload["type"] == "custom_tool_call" && payload["name"] == "exec" {
                    if let Some(commands) = payload["input"].as_str().and_then(commands) {
                        let commands = commands
                            .iter()
                            .map(|args| read_paths(args, session.cwd.as_deref().or(cwd), dirs))
                            .collect();
                        if self.pending.len() < 64 {
                            self.pending.insert(
                                id.into(),
                                Call {
                                    commands,
                                    at: offset.min(i64::MAX as u64) as i64,
                                    usage: Usage::Waiting,
                                    succeeded: None,
                                },
                            );
                        }
                    }
                } else if payload["type"] == "custom_tool_call_output"
                    && let Some(call) = self.pending.get_mut(id)
                {
                    call.succeeded = Some(successes(&payload["output"], call.commands.len()));
                }
            }
        }
        let mut reads = Vec::new();
        self.pending.retain(|_, call| {
            let (Usage::Observed(tokens), Some(success)) = (&call.usage, &call.succeeded) else {
                return true;
            };
            for (paths, succeeded) in call.commands.iter().zip(success) {
                if *succeeded {
                    reads.extend(paths.iter().map(|path| (path.clone(), call.at, *tokens)));
                }
            }
            false
        });
        reads
    }
}

pub(super) fn is_usage(row: &Value) -> bool {
    row["type"] == "event_msg" && row["payload"]["type"] == "token_count"
}

pub(super) fn usage_tokens(row: &Value) -> Option<u64> {
    row["payload"]["info"]["last_token_usage"]["input_tokens"]
        .as_u64()
        .filter(|tokens| *tokens > 0)
}

fn successes(output: &Value, count: usize) -> Vec<bool> {
    let reject = || vec![false; count];
    let Some(parts) = output.as_array() else {
        return reject();
    };
    let mut results = Vec::new();
    for part in parts {
        if part["type"] != "input_text" {
            return reject();
        }
        let Some(text) = part["text"].as_str() else {
            return reject();
        };
        if text.contains("truncated output") {
            return reject();
        }
        if results.is_empty() && text.starts_with("Script completed") {
            continue;
        }
        let Ok(result) = serde_json::from_str::<Value>(text) else {
            return reject();
        };
        results.push(
            result["exit_code"] == 0
                && result.get("session_id").is_none()
                && !result["output"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("truncated output"),
        );
    }
    if results.len() == count {
        results
    } else {
        reject()
    }
}

fn read_paths(
    args: &BTreeMap<String, Value>,
    cwd: Option<&Path>,
    dirs: &Directories,
) -> Vec<PathBuf> {
    let Some(command) = args.get("cmd").and_then(Value::as_str) else {
        return Vec::new();
    };
    let Some(words) = shell_words(command) else {
        return Vec::new();
    };
    if words.len() < 2 || words[0] != "cat" {
        return Vec::new();
    }
    let cwd = args
        .get("workdir")
        .and_then(Value::as_str)
        .map(Path::new)
        .or(cwd);
    words[1..]
        .iter()
        .map(|raw| dirs.codex_skill(raw, cwd))
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default()
}

/// Recognize only literal cat operands; shell expansion and operators are outside
/// the read grammar [spec C2-C5; codex_quiz_rejects_source_mentions_and_partial_or_dynamic_commands].
fn shell_words(source: &str) -> Option<Vec<String>> {
    let mut words = Vec::new();
    let mut chars = source.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == ' ' || ch == '\t' {
            continue;
        }
        let mut word = String::new();
        let quote = if ch == '\'' || ch == '"' {
            Some(ch)
        } else {
            word.push(ch);
            None
        };
        if let Some(quote) = quote {
            loop {
                let ch = chars.next()?;
                if ch == quote {
                    break;
                }
                if matches!(ch, '$' | '`' | '\\' | '\n' | '\r') {
                    return None;
                }
                word.push(ch);
            }
            if chars.peek().is_some_and(|ch| *ch != ' ' && *ch != '\t') {
                return None;
            }
        } else {
            while chars.peek().is_some_and(|ch| *ch != ' ' && *ch != '\t') {
                word.push(chars.next()?);
            }
            if !word
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || "/._-+:@".contains(ch))
            {
                return None;
            }
        }
        if word.is_empty() || word.starts_with('-') {
            return None;
        }
        words.push(word);
    }
    Some(words)
}

/// Parse the pinned exec statements as syntax, never as substrings of JavaScript
/// [spec W4; codex_quiz_rejects_source_mentions_and_partial_or_dynamic_commands].
fn commands(source: &str) -> Option<Vec<BTreeMap<String, Value>>> {
    let mut parser = LiteralParser(source);
    let mut calls = Vec::new();
    while !parser.0.trim().is_empty() {
        for token in ["text", "(", "await", "tools", ".", "exec_command", "(", "{"] {
            parser.token(token)?;
        }
        let mut fields = BTreeMap::new();
        while !parser.0.trim_start().starts_with('}') {
            let key = parser.string().or_else(|| parser.identifier())?;
            parser.token(":")?;
            let value = if let Some(string) = parser.string() {
                Value::String(string)
            } else {
                parser.number()?
            };
            if fields.insert(key, value).is_some() {
                return None;
            }
            if parser.0.trim_start().starts_with('}') {
                break;
            }
            parser.token(",")?;
        }
        for token in ["}", ")", ")", ";"] {
            parser.token(token)?;
        }
        calls.push(fields);
        if calls.len() > 64 {
            return None;
        }
    }
    (!calls.is_empty()).then_some(calls)
}

struct LiteralParser<'a>(&'a str);
impl LiteralParser<'_> {
    fn token(&mut self, token: &str) -> Option<()> {
        let rest = self.0.trim_start().strip_prefix(token)?;
        if token
            .chars()
            .all(|ch| ch.is_ascii_alphabetic() || ch == '_')
            && rest.starts_with(|ch: char| ch.is_ascii_alphanumeric() || ch == '_' || ch == '$')
        {
            return None;
        }
        self.0 = rest;
        Some(())
    }
    fn identifier(&mut self) -> Option<String> {
        let source = self.0.trim_start();
        let end = source
            .find(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
            .unwrap_or(source.len());
        let key = source.get(..end)?;
        if key.is_empty() || key.as_bytes()[0].is_ascii_digit() {
            return None;
        }
        self.0 = &source[end..];
        Some(key.into())
    }
    fn number(&mut self) -> Option<Value> {
        let source = self.0.trim_start();
        let end = source
            .find(|ch: char| !ch.is_ascii_digit() && !".-+eE".contains(ch))
            .unwrap_or(source.len());
        let number: Value = serde_json::from_str(&source[..end]).ok()?;
        if !number.is_number() {
            return None;
        }
        self.0 = &source[end..];
        Some(number)
    }
    fn string(&mut self) -> Option<String> {
        let source = self.0.trim_start();
        let quote = source.chars().next()?;
        if quote != '"' && quote != '\'' {
            return None;
        }
        let mut chars = source.char_indices().skip(1);
        let mut value = String::new();
        while let Some((index, ch)) = chars.next() {
            if ch == quote {
                self.0 = &source[index + 1..];
                return Some(value);
            }
            if ch == '\\' {
                let (_, escaped) = chars.next()?;
                value.push(match escaped {
                    '\\' => '\\',
                    '\'' => '\'',
                    '"' => '"',
                    '/' => '/',
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    'b' => '\u{0008}',
                    'f' => '\u{000c}',
                    _ => return None,
                });
            } else {
                if ch.is_control() {
                    return None;
                }
                value.push(ch);
            }
        }
        None
    }
}
