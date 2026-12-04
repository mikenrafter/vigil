//! Workq owns its storage and sequence numbers. The hook sends a single
//! versioned operation and applies the prompt and restart display limits.
use super::{
    launch::command_output,
    protocol::{Event, FALLBACK, Payload},
};
use regex::Regex;
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::LazyLock,
    time::Duration,
};

#[derive(Deserialize)]
struct QueueData {
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    items: Vec<Item>,
    #[serde(default)]
    messages: Vec<Message>,
    #[serde(default)]
    open_count: usize,
    #[serde(default)]
    unfiled_count: usize,
    captured: Option<String>,
}

#[derive(Deserialize)]
struct Item {
    n: u64,
    text: String,
    age: String,
    status: String,
    m: Option<String>,
}

#[derive(Deserialize)]
struct Message {
    m: String,
    chars: usize,
    text: String,
}

enum Operation<'a> {
    Toggle(&'static str),
    Capture(&'a str),
    Snapshot,
}

pub(super) fn context(
    payload: &Payload,
    event: Event,
    thread: Option<&str>,
    env: &BTreeMap<&str, String>,
) -> Option<String> {
    if thread.is_some_and(|id| id.starts_with("thread:delegated-task:")) {
        return None;
    }
    let session = payload.session()?;
    let operation = match event {
        Event::Prompt => match payload.prompt.as_deref()? {
            "workq on" => Operation::Toggle("on"),
            "workq off" => Operation::Toggle("off"),
            // tq-mutant M-1913 skip-branch assumes=A-1913 killed-by=workq_owner_capture_preserves_existing_order_and_utf8_compact_budget
            // | prompt if prompt.is_empty() => return None,
            prompt if machine_prompt(prompt) => return None,
            prompt => Operation::Capture(prompt),
        },
        Event::Restart => Operation::Snapshot,
        _ => return None,
    };
    let root = env
        .get("XDG_STATE_HOME")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            env.get("HOME")
                .map(|home| PathBuf::from(home).join(".local/state"))
        })?;
    let queue = root.join("workq").join(session);
    let events = queue.join("events.jsonl");
    // tq-mutant M-1914 condition assumes=A-1914 killed-by=workq_owner_capture_preserves_existing_order_and_utf8_compact_budget
    // | let event_log: Option<fs::Metadata> = None;
    let event_log = fs::metadata(&events).ok().filter(fs::Metadata::is_file);
    let has_queue = event_log.is_some();
    if !matches!(operation, Operation::Toggle("on")) && !has_queue {
        return None;
    }
    // tq-mutant M-1927 condition assumes=A-1927 replaces=5 killed-by=opted_out_workq_prompt_does_not_start_the_helper
    // | let _ = (&queue, &event_log, opted_out);
    if matches!(operation, Operation::Capture(_))
        && event_log.as_ref().is_some_and(|log| opted_out(&queue, log))
    {
        return None;
    }
    // tq-mutant M-1923 skip-branch assumes=A-1923 replaces=1 killed-by=contended_workq_capture_is_drained_before_the_next_prompt
    // | if has_queue && std::fs::File::open(&events).ok()?.try_lock_shared().is_err() { return None; }
    // | let request = match operation {
    let request = match operation {
        Operation::Toggle(action) => json!({"version": 1, "session": session, "action": action}),
        Operation::Capture(prompt) => {
            json!({"version": 1, "session": session, "action": "capture", "prompt": prompt})
        }
        Operation::Snapshot => json!({"version": 1, "session": session, "action": "snapshot"}),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()?;
    let output = runtime.block_on(async {
        let mut command = tokio::process::Command::new("workq");
        command.arg("data");
        tokio::time::timeout(
            Duration::from_millis(100),
            command_output(command, request.to_string().as_bytes(), false),
        )
        .await
        .ok()
        .flatten()
    });
    let Some(response) =
        output.and_then(|output| serde_json::from_str::<serde_json::Value>(&output).ok())
    else {
        return Some(include_str!("copy/workq-unavailable.txt").trim_end().into());
    };
    if response.get("version").and_then(serde_json::Value::as_u64) != Some(1) {
        return Some(FALLBACK.trim_end().into());
    }
    // tq-mutant M-1924 condition assumes=A-1924 killed-by=workq_refuses_a_capture_that_would_cross_the_cap
    // | if false {
    if response.get("full").and_then(serde_json::Value::as_bool) == Some(true) {
        return Some(include_str!("copy/workq-full.txt").trim_end().into());
    }
    if response.get("busy").and_then(serde_json::Value::as_bool) == Some(true) {
        return Some(include_str!("copy/workq-unavailable.txt").trim_end().into());
    }
    let response: QueueData = serde_json::from_value(response).ok()?;
    if !response.enabled {
        return None;
    }
    match operation {
        Operation::Capture(prompt) => prompt_context(&response, prompt),
        Operation::Snapshot => compact_context(&response),
        Operation::Toggle(_) => None,
    }
}

// Workq records this identity under its queue lock. Old writers or pending
// toggles invalidate the hint [opted_out_workq_prompt_does_not_start_the_helper].
fn opted_out(queue: &Path, log: &fs::Metadata) -> bool {
    let marker = queue.join("opted-out");
    if !marker.is_file()
        || fs::metadata(queue.join("spill.jsonl")).is_ok_and(|spill| spill.len() != 0)
    {
        return false;
    }
    let mut stamp = String::new();
    let read = fs::File::open(marker)
        .and_then(|file| file.take(128).read_to_string(&mut stamp));
    let nanos = i128::from(log.mtime()) * 1_000_000_000 + i128::from(log.mtime_nsec());
    read.is_ok() && stamp == format!("{}:{}:{}:{nanos}\n", log.dev(), log.ino(), log.len())
}

fn machine_prompt(text: &str) -> bool {
    static MACHINE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
        r"^(?:Delegated task |<task-notification|<system-reminder>|<cross-session|\[Cross.session message\]|(?:Report from|From) the .{0,100} (?:orchestrator|session)\b|(?:FYI|Follow-up) from the .{0,100} session\b|User-authorized addition from the |MCP augmentation details requested by the owner\.)"
    ).unwrap()
    });
    MACHINE.is_match(text)
}

fn one_line(text: &str, limit: usize) -> String {
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if let Some((end, _)) = text.char_indices().nth(limit - 1)
        && text[end..].chars().count() > 1
    {
        return format!("{}…", &text[..end]);
    }
    text
}

fn item_line(item: &Item, limit: usize) -> String {
    let source = item
        .m
        .as_ref()
        .map_or_else(String::new, |id| format!(" ({id})"));
    let text = include_str!("copy/workq-item.txt")
        .trim_end()
        .replace("{number}", &item.n.to_string())
        .replace("{age}", &item.age)
        .replace("{status}", &item.status)
        .replace("{source}", &source)
        .replace("{text}", &item.text);
    one_line(&text, limit)
}

fn omitted(count: usize) -> String {
    include_str!("copy/workq-omitted.txt")
        .trim_end()
        .replace("{count}", &count.to_string())
}

fn prompt_context(queue: &QueueData, prompt: &str) -> Option<String> {
    let id = queue.captured.as_deref()?;
    if prompt.chars().count() < 120 && queue.open_count == 0 && queue.unfiled_count == 0 {
        return None;
    }
    let mut lines = vec![
        include_str!("copy/workq-capture.txt")
            .trim_end()
            .replace("{id}", id),
    ];
    let older = queue.messages.first();
    for item in queue.items.iter().take(if older.is_some() { 3 } else { 4 }) {
        lines.push(item_line(item, 95));
    }
    if let Some(message) = older {
        lines.push(one_line(
            &include_str!("copy/workq-unfiled.txt")
                .trim_end()
                .replace("{id}", &message.m)
                .replace("{chars}", &message.chars.to_string())
                .replace("{text}", &message.text),
            95,
        ));
    }
    let rest = (queue.open_count + queue.unfiled_count).saturating_sub(lines.len() - 1);
    if rest != 0 {
        lines.push(omitted(rest));
    }
    Some(lines.join("\n"))
}

fn compact_context(queue: &QueueData) -> Option<String> {
    if queue.open_count == 0 && queue.unfiled_count == 0 {
        return None;
    }
    let mut lines = vec![include_str!("copy/workq-compact.txt").trim_end().to_owned()];
    lines.extend(queue.items.iter().take(6).map(|item| item_line(item, 120)));
    if queue.open_count > 6 {
        lines.push(omitted(queue.open_count - 6));
    }
    for message in &queue.messages {
        lines.push(
            include_str!("copy/workq-inbox.txt")
                .trim_end()
                .replace("{id}", &message.m)
                .replace("{chars}", &message.chars.to_string()),
        );
        lines.push(message.text.clone());
    }
    let text = lines.join("\n");
    // tq-mutant M-1915 wrong-argument assumes=A-1915 killed-by=workq_owner_capture_preserves_existing_order_and_utf8_compact_budget
    // | Some(text)
    Some(bounded(text, queue.unfiled_count > queue.messages.len()))
}

fn bounded(mut text: String, omitted: bool) -> String {
    const LIMIT: usize = 6000;
    if text.len() <= LIMIT && !omitted {
        return text;
    }
    let marker = include_str!("copy/workq-truncated.txt").trim_end();
    let end = LIMIT - marker.len() - 1;
    let boundary = (0..=end)
        .rev()
        .find(|&index| text.is_char_boundary(index))
        .unwrap_or(text.len());
    text.truncate(boundary);
    text.push('\n');
    text.push_str(marker);
    text
}
