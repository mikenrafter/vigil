//! Client hooks use stored snapshots. They run before CLI housekeeping or
//! the runtime used by commands that can poll providers.
mod codex_quiz;
mod launch;
mod protocol;
mod quiz;
mod skills;
mod transcript;
mod workq;

pub use launch::{Slot, launch};
pub use protocol::Provider;
use protocol::{Event, FALLBACK, INPUT_LIMIT, Payload, RestartRecord, context_output};

use crate::{
    Config, SystemClock, Vigil,
    cache::AgentEnv,
    judge::HttpJudge,
    peers::session_key_from_lookup,
    store::state_root,
    usage::{context::HookBands, polling::Provider as QuotaProvider},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

const CLAIMS_FILE: &str = "hook-claims.json";
const SUMMARY: &str = include_str!("hooks/copy/summary.txt");
const LEDGER_LIMIT: u64 = 4 * 1024 * 1024;
const MAX_SESSIONS: usize = 512;
const RESUME_DAYS: i64 = 30;

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
struct Claims {
    last_seen: i64,
    restart_record: Option<RestartRecord>,
    bands: HookBands,
    skills: skills::History,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    quiz: Option<quiz::Quiz>,
}

enum Claim {
    Ready(Vec<String>),
    Duplicate,
    Busy,
    Unavailable,
}

fn session_entry<'a>(
    ledger: &'a mut BTreeMap<String, Claims>,
    key: &str,
    now: i64,
) -> Option<&'a mut Claims> {
    if !ledger.contains_key(key) && ledger.len() >= MAX_SESSIONS {
        ledger.retain(|_, entry| now.saturating_sub(entry.last_seen) < RESUME_DAYS * 86_400);
        if ledger.len() >= MAX_SESSIONS {
            return None;
        }
    }
    Some(ledger.entry(key.into()).or_default())
}

fn read_claim(root: &Path, key: &str) -> Option<Claims> {
    // Store replaces the JSON atomically [store::tests::a_concurrent_reader_never_sees_a_partial_file].
    let path = root.join(CLAIMS_FILE);
    if !std::fs::metadata(&path).ok()?.is_file() {
        return None;
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .ok()?
        .take(LEDGER_LIMIT + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > LEDGER_LIMIT {
        return None;
    }
    serde_json::from_slice::<BTreeMap<String, Claims>>(&bytes)
        .ok()?
        .remove(key)
}

/// Emit a single response from one bounded hook payload. Invalid or unrelated
/// events return an empty response before accessing any stored session state.
pub fn run(
    provider: Provider,
    root: Option<PathBuf>,
    input: impl Read,
    lookup: impl Fn(&str) -> Option<String>,
) -> String {
    let mut bytes = Vec::new();
    if input.take(INPUT_LIMIT + 1).read_to_end(&mut bytes).is_err()
        || bytes.len() as u64 > INPUT_LIMIT
    {
        return "{}".into();
    }
    let Ok(payload) = serde_json::from_slice::<Payload>(&bytes) else {
        return "{}".into();
    };
    // tq-mutant M-1925 wrong-argument assumes=A-1925 killed-by=codex_replays_postcompact_before_restart_and_has_no_plain_summary_carrier
    // | let event = if provider == Provider::Codex && payload.hook_event_name == "PostCompact" { Some(Event::Restart) } else { payload.event() };
    let event = payload.event();
    // tq-mutant M-1926 wrong-argument assumes=A-1926 killed-by=cursor_native_precompact_fails_open_without_claiming_restart_context
    // | let Some(event) = (provider == Provider::Cursor).then_some(Event::Restart).or(event) else {
    let Some(event) = event.filter(|_| provider != Provider::Cursor) else {
        return "{}".into();
    };
    let plain = provider == Provider::ClaudeCode && event == Event::PreCompact;
    // tq-mutant M-1901 wrong-fallback assumes=A-1901 replaces=3 killed-by=hook_claims_use_native_identity_and_reject_missing_identity
    // | let Some(session) = payload.session().or(Some("anonymous")) else { return if plain { String::new() } else { "{}".into() } };
    let Some(session) = payload.session() else {
        return if plain { String::new() } else { "{}".into() };
    };
    if event == Event::PreCompact {
        // tq-mutant M-1902 wrong-argument assumes=A-1902 replaces=5 killed-by=claude_replays_summary_restart_and_model_visible_postcompact_diagnostic
        // | return if plain { context_output(Event::PreCompact, SUMMARY.trim_end()) } else { "{}".into() };
        return if plain {
            SUMMARY.trim_end().into()
        } else {
            "{}".into()
        };
    }
    let Some(root) = root.or_else(|| {
        state_root(
            lookup("XDG_STATE_HOME").as_deref(),
            lookup("HOME").as_deref(),
        )
    }) else {
        return if event == Event::Restart {
            context_output(event, FALLBACK.trim_end())
        } else {
            "{}".into()
        };
    };
    let variables = [
        "HOME",
        "XDG_CONFIG_HOME",
        "XDG_STATE_HOME",
        "INSTALLED_SKILLS",
        "MSTACK_SKILLS",
        "CODEX_SKILLS",
    ];
    let home = lookup("HOME").map(PathBuf::from);
    let thread = lookup("T3CODE_THREAD_ID").filter(|id| !id.is_empty());
    let owner = session_owner(provider, session, &lookup);
    // tq-mutant M-1912 wrong-fallback assumes=A-1912 replaces=1 killed-by=eligible_prompt_tool_and_restart_never_probe_even_during_setup,installed_prompt_and_tool_launcher_p95_is_under_fifty_ms
    // | let _ = std::process::Command::new("claude").output();
    // | let config = Config::from_lookup(&lookup);
    let config = Config::from_lookup(&lookup);
    let judge = HttpJudge::new(
        &config.judge_url,
        config.judge_timeout,
        config.health_timeout,
    );
    let agent = AgentEnv::from_vars(
        (provider == Provider::ClaudeCode)
            .then(|| ("CLAUDE_CODE_SESSION_ID".into(), session.into()))
            .into_iter()
            .chain(
                (provider == Provider::Codex).then(|| ("CODEX_SESSION_ID".into(), session.into())),
            ),
    );
    let vigil = Vigil::new(root, Arc::new(SystemClock), Arc::new(judge), config)
        .with_agent_env(agent)
        .with_session_key(Some(owner.clone()));
    let env: BTreeMap<_, _> = variables
        .into_iter()
        .filter_map(|name| Some((name, lookup(name)?)))
        .collect();
    let dirs = skills::Directories::new(home.as_deref(), &env);
    let now = vigil.clock.now().0.timestamp();
    let key = format!("{}:{session}", provider.name());
    let day = now.div_euclid(86_400) * 86_400;
    let fork = lookup("VIGIL_QUIZ_FORK").as_deref() == Some("1");
    let mut quiz_error = None;
    let outcome = vigil.store.update_ledger(
        CLAIMS_FILE,
        LEDGER_LIMIT,
        Duration::ZERO,
        |claims: &mut BTreeMap<String, Claims>| {
            let Some(claim) = session_entry(claims, &key, now) else {
                return Claim::Unavailable;
            };
            claim.last_seen = day;
            if !fork {
                claim.quiz.get_or_insert_with(quiz::Quiz::default);
            }
            // CLAIM(restart-position): A compact SessionStart can claim delivery without
            // a PreCompact write. Replaying the latest compact record is quiet after
            // ordinary turns [unrelated_transcript_append_does_not_reopen_a_restart_claim].
            // ↳ CLAIM(restart-position)
            if event == Event::Restart
                && let Some(record) = payload.restart_record(provider)
            {
                // tq-mutant M-1929 condition assumes=A-1929 killed-by=confirmed_restarts_deliver_each_transcript_position_once,unrelated_transcript_append_does_not_reopen_a_restart_claim
                // | if false {
                if claim.restart_record.as_ref() == Some(&record) {
                    return Claim::Duplicate;
                }
                claim.restart_record = Some(record);
            }

            // Read the transcript and skill files inside the ledger transaction
            // so each observation uses the last committed cursor [spec Q8].
            let skills = if provider == Provider::ClaudeCode {
                claim.skills.observe(&payload, &dirs, event)
            } else {
                Vec::new()
            };
            let mut lines = Vec::new();
            if !fork
                && matches!(event, Event::Prompt | Event::Tool)
                && let Some(path) = &payload.transcript_path
            {
                for advice in vigil.hook_thresholds(provider, session, path, &mut claim.bands) {
                    lines.push(advice.message);
                    if advice.id.ends_with(":advise") {
                        lines.push(include_str!("hooks/copy/phase.txt").trim_end().into());
                        if let Some(thread) = &thread {
                            lines.push(
                                include_str!("hooks/copy/t3.txt")
                                    .trim_end()
                                    .replace("{thread}", thread),
                            );
                        } else {
                            lines.push(include_str!("hooks/copy/manual.txt").trim_end().into());
                        }
                        lines.push(SUMMARY.trim_end().into());
                    }
                }
            }
            if !fork
                && matches!(provider, Provider::ClaudeCode | Provider::Codex)
                && !payload.is_subagent()
                && let Some(path) = &payload.transcript_path
            {
                let quiz = claim.quiz.as_mut().expect("ordinary hook quiz state");
                match quiz.observe(path, payload.cwd.as_deref(), &dirs, provider) {
                    Err(error) => quiz_error = Some(("observe", error)),
                    Ok(()) if matches!(event, Event::Prompt | Event::Tool) => {
                        match quiz.claim(vigil.store.root(), session, provider) {
                            Ok(Some(instruction)) => lines.push(instruction),
                            Ok(None) => {}
                            Err(error) => quiz_error = Some(("claim", error)),
                        }
                    }
                    Ok(()) => quiz.remember_measurement(),
                }
            }
            lines.extend(skills);
            Claim::Ready(lines)
        },
    );

    if let Some((operation, error)) = quiz_error {
        let _ = writeln!(std::io::stderr(), "vigil: quiz {operation}: {error}");
    }
    let claim = match outcome {
        Ok(Some(claim)) => claim,
        Ok(None) => Claim::Busy,
        Err(_) => Claim::Unavailable,
    };
    let mut lines = match claim {
        Claim::Ready(lines) => lines,
        Claim::Duplicate => return "{}".into(),
        Claim::Busy | Claim::Unavailable if event == Event::Restart => {
            let mut lines = vec![FALLBACK.trim_end().into()];
            if provider == Provider::ClaudeCode {
                let mut history = read_claim(vigil.store.root(), &key)
                    .map_or_else(skills::History::default, |claims| claims.skills);
                lines.extend(history.restart_rereads(&payload, &dirs));
            }
            lines
        }
        Claim::Busy => Vec::new(),
        Claim::Unavailable => vec![include_str!("hooks/copy/claim-limit.txt").trim_end().into()],
    };
    // tq-mutant M-1918 condition assumes=A-1918 killed-by=restart_keeps_independent_sections_when_claims_are_unavailable
    // | if event == Event::Restart && !lines.iter().any(|line| line == FALLBACK.trim_end()) {
    if event == Event::Restart {
        let mut restart = restart_lines(&vigil, provider, &owner);
        restart.append(&mut lines);
        lines = restart;
    }
    // tq-mutant M-1936 condition assumes=A-1936 killed-by=staged_claude_hooks_leave_workq_to_the_legacy_hook
    // | if provider == Provider::ClaudeCode {
    if provider == Provider::ClaudeCode && lookup("VIGIL_HOOK_WORKQ").as_deref() != Some("0") {
        lines.extend(workq::context(&payload, event, thread.as_deref(), &env));
    }
    context_output(event, &lines.join("\n"))
}

fn session_owner(
    provider: Provider,
    session: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> String {
    let native = match provider {
        Provider::ClaudeCode => "CLAUDE_CODE_SESSION_ID",
        Provider::Codex => "CODEX_SESSION_ID",
        Provider::Cursor => return session.into(),
    };
    // Native hook identity is authoritative in nested client shells.
    // T3-owned holds use the normal CLI owner when the native variable is absent.
    let native_env = lookup(native).filter(|id| !id.is_empty());
    session_key_from_lookup(|name| {
        if name == native {
            native_env.as_ref().map(|_| session.into())
        } else if name == "T3CODE_THREAD_ID" {
            lookup(name)
        } else {
            None
        }
    })
    .unwrap_or_else(|| session.into())
}

fn restart_lines(vigil: &Vigil, provider: Provider, owner: &str) -> Vec<String> {
    let (now, complete) = vigil.store.hook_watches();
    // tq-mutant M-1905 wrong-argument assumes=A-1905 killed-by=restart_reads_fresh_owned_holds_and_quota_before_skill_rereads
    // | let owned: Vec<_> = now.iter().collect();
    let owned: Vec<_> = vigil.session_holds(owner, now.iter(), true).collect();
    let ids = owned
        .iter()
        .map(|hold| hold.spec.id.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    // tq-mutant M-1931 wrong-constant assumes=A-1931 killed-by=bounded_hold_scan_reports_incompleteness
    // | let incomplete = "Vigil hold list incomplete; run vigil hold list.";
    let incomplete = include_str!("hooks/copy/incomplete-holds.txt").trim_end();
    // tq-mutant M-1920 condition assumes=A-1920 killed-by=bounded_hold_scan_reports_incompleteness
    // | let mut lines = vec![if ids.is_empty() && false {
    let mut lines = vec![if ids.is_empty() && !complete {
        incomplete.into()
    } else if ids.is_empty() {
        include_str!("hooks/copy/no-hold.txt").trim_end().into()
    } else {
        include_str!("hooks/copy/holds.txt")
            .trim_end()
            .replace("{ids}", &ids)
    }];
    if !complete && !ids.is_empty() {
        lines.push(incomplete.into());
    }
    let quota = match provider {
        Provider::ClaudeCode => QuotaProvider::Claude,
        Provider::Codex => QuotaProvider::Codex,
        Provider::Cursor => return lines,
    };
    lines.extend(vigil.hook_usage_lines(quota, &now, &owned));
    lines
}
