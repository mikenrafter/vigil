use super::protocol::{
    Event, FALLBACK, INPUT_LIMIT, OUTPUT_LIMIT, Payload, Provider, context_output,
};
use crate::process::{GroupGuard, lead_own_group};
use std::{ffi::OsStr, process::Stdio, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum Slot {
    PreCompact,
    Compact,
    Prompt,
    Tool,
}

impl Slot {
    fn event(self) -> Event {
        match self {
            Self::PreCompact => Event::PreCompact,
            Self::Compact => Event::Restart,
            Self::Prompt => Event::Prompt,
            Self::Tool => Event::Tool,
        }
    }
}

/// Run the hook with bounded I/O and a deadline that includes reading stdin.
/// stdout is forwarded only after the child exits and its response validates.
pub async fn launch(provider: Provider, slot: Slot, program: &OsStr) -> String {
    let text = provider == Provider::ClaudeCode && matches!(slot, Slot::PreCompact);
    let budget = if matches!(slot, Slot::Compact) {
        250
    } else {
        150
    };
    let result = tokio::time::timeout(Duration::from_millis(budget), async {
        let mut input = Vec::new();
        tokio::io::stdin()
            .take(INPUT_LIMIT + 1)
            .read_to_end(&mut input)
            .await
            .ok()?;
        if input.len() as u64 > INPUT_LIMIT {
            return None;
        }
        let payload: Payload = serde_json::from_slice(&input).ok()?;
        if provider != Provider::Cursor && payload.event() != Some(slot.event()) {
            return None;
        }
        // tq-mutant M-1916 wrong-fallback assumes=A-1916 replaces=1 killed-by=switched_claude_registrations_deliver_queue_and_snapshot_once_without_legacy_warning
        // | if matches!(slot, Slot::Compact) {
        // |     let legacy = tokio::process::Command::new("uw-hook");
        // |     let _ = command_output(legacy, &input, true).await;
        // | }
        // | run_child(provider, program, &input, slot.event(), text).await
        run_child(provider, program, &input, slot.event(), text).await
    })
    .await;
    if let Ok(Some(output)) = result {
        return output;
    }
    if provider != Provider::Cursor && matches!(slot, Slot::Compact) {
        // tq-mutant M-1903 wrong-fallback assumes=A-1903 killed-by=packaged_compact_launcher_recovers_from_missing_partial_and_hanging_vigil
        // | return "{}".into();
        return context_output(Event::Restart, FALLBACK.trim_end());
    }
    // tq-mutant M-1922 condition assumes=A-1922 killed-by=cursor_precompact_launcher_uses_user_message_on_child_failure
    // | if false {
    if provider == Provider::Cursor && matches!(slot, Slot::PreCompact) {
        return serde_json::json!({"user_message": FALLBACK.trim_end()}).to_string();
    }
    if text { String::new() } else { "{}".into() }
}

async fn run_child(
    provider: Provider,
    program: &OsStr,
    input: &[u8],
    event: Event,
    text: bool,
) -> Option<String> {
    let mut command = tokio::process::Command::new(program);
    command.args(["hook", "--provider", provider.name()]);
    let output = command_output(command, input, true).await?;
    if text {
        return (!output.contains('\0') && !output.trim_start().starts_with('{')).then_some(output);
    }
    let value: serde_json::Value = serde_json::from_str(&output).ok()?;
    let object = value.as_object()?;
    if object.is_empty() {
        return Some("{}".into());
    }
    let carrier = object.get("hookSpecificOutput")?.as_object()?;
    let context = carrier.get("additionalContext")?.as_str()?;
    (object.len() == 1 && carrier.len() == 2 && carrier.get("hookEventName")? == event.carrier())
        .then(|| context_output(event, context))
}

pub(super) async fn command_output(
    mut command: tokio::process::Command,
    input: &[u8],
    own_group: bool,
) -> Option<String> {
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    if own_group {
        lead_own_group(&mut command);
    }
    let mut child = command.spawn().ok()?;
    let _group = own_group.then(|| GroupGuard::of(&child));
    let mut stdin = child.stdin.take()?;
    let stdout = child.stdout.take()?;
    let read = async {
        let mut output = String::new();
        stdout
            .take(OUTPUT_LIMIT + 1)
            .read_to_string(&mut output)
            .await?;
        Ok::<_, std::io::Error>(output)
    };
    let write = async move { stdin.write_all(input).await };
    let (output, (), status) = tokio::try_join!(read, write, child.wait()).ok()?;
    (status.success() && output.len() as u64 <= OUTPUT_LIMIT).then_some(output)
}
