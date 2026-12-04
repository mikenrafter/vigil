//! Client hooks use stored snapshots. They run before CLI housekeeping or
//! the runtime used by commands that can poll providers.
mod launch;
mod protocol;
mod skills;
mod workq;

pub use launch::{Slot, launch};
pub use protocol::Provider;
use protocol::{Event, FALLBACK, INPUT_LIMIT, Payload, context_output};

use crate::{
    Config, SystemClock, Vigil,
    cache::AgentEnv,
    judge::HttpJudge,
    peers::session_key_from_lookup,
    store::state_root,
    usage::{context::HookBands, polling::Provider as QuotaProvider},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, io::Read, path::PathBuf, sync::Arc, time::Duration};

const SUMMARY: &str = include_str!("hooks/copy/summary.txt");
const LEDGER_LIMIT: u64 = 2 * 1024 * 1024;
const MAX_SESSIONS: usize = 128;
const RESUME_DAYS: i64 = 30;

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
struct Claims {
    last_seen: i64,
    generation: u64,
    delivered: Option<u64>,
    bands: HookBands,
    skills: skills::History,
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
    // tq-mutant M-1900 wrong-argument assumes=A-1900 killed-by=claude_replays_summary_restart_and_model_visible_postcompact_diagnostic,codex_replays_postcompact_before_restart_and_has_no_plain_summary_carrier,cursor_native_precompact_fails_open_without_claiming_restart_context
    // | let event = if payload.hook_event_name == "PostCompact" { Some(Event::Restart) } else { payload.event().filter(|event| *event != Event::Restart) };
    let event = payload.event();
    let Some(event) = event.filter(|_| provider != Provider::Cursor) else {
        return "{}".into();
    };
    let plain = provider == Provider::ClaudeCode && event == Event::PreCompact;
    // tq-mutant M-1901 wrong-fallback assumes=A-1901 replaces=3 killed-by=hook_claims_use_native_identity_and_reject_missing_identity
    // | let Some(session) = payload.session().or(Some("anonymous")) else { return if plain { String::new() } else { "{}".into() } };
    let Some(session) = payload.session() else {
        return if plain { String::new() } else { "{}".into() };
    };
    let Some(root) = root.or_else(|| {
        state_root(
            lookup("XDG_STATE_HOME").as_deref(),
            lookup("HOME").as_deref(),
        )
    }) else {
        return if event == Event::Restart {
            context_output(event, FALLBACK.trim_end())
        } else if plain {
            String::new()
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
    let outcome = vigil.store.update_ledger(
        "hook-claims.json",
        LEDGER_LIMIT,
        Duration::ZERO,
        |claims: &mut BTreeMap<String, Claims>| {
            if !claims.contains_key(&key) && claims.len() >= MAX_SESSIONS {
                claims
                    .retain(|_, entry| now.saturating_sub(entry.last_seen) < RESUME_DAYS * 86_400);
                if claims.len() >= MAX_SESSIONS {
                    return None;
                }
            }
            let claim = claims.entry(key).or_default();
            // One write per day solely for expiry bookkeeping.
            claim.last_seen = now.div_euclid(86_400) * 86_400;
            if event == Event::PreCompact {
                claim.generation = claim.generation.wrapping_add(1);
            }
            if event == Event::Restart {
                if claim.delivered == Some(claim.generation) {
                    return Some(None);
                }
                claim.delivered = Some(claim.generation);
            }

            // Read the transcript and skill files inside the ledger transaction
            // so each observation uses the last committed cursor [spec Q8].
            let skills = if provider == Provider::ClaudeCode {
                claim.skills.observe(&payload, &dirs, event)
            } else {
                Vec::new()
            };
            let mut lines = Vec::new();
            if matches!(event, Event::Prompt | Event::Tool)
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
            lines.extend(skills);
            Some(Some(lines))
        },
    );

    if plain {
        // tq-mutant M-1902 wrong-argument assumes=A-1902 killed-by=claude_replays_summary_restart_and_model_visible_postcompact_diagnostic,codex_replays_postcompact_before_restart_and_has_no_plain_summary_carrier
        // | return context_output(Event::PreCompact, SUMMARY.trim_end());
        return SUMMARY.trim_end().into();
    }
    if event == Event::PreCompact {
        return "{}".into();
    }

    let mut lines = match outcome {
        Ok(Some(Some(Some(lines)))) => lines,
        Ok(Some(Some(None))) => return "{}".into(),
        Ok(None) if event == Event::Restart => return context_output(event, FALLBACK.trim_end()),
        Ok(None) => Vec::new(),
        _ if event == Event::Restart => vec![FALLBACK.trim_end().into()],
        _ => vec![include_str!("hooks/copy/claim-limit.txt").trim_end().into()],
    };
    if event == Event::Restart && lines.first().is_none_or(|line| line != FALLBACK.trim_end()) {
        let mut restart = restart_lines(&vigil, provider, &owner);
        restart.append(&mut lines);
        lines = restart;
    }
    if provider == Provider::ClaudeCode {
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
    let now = vigil.store.hook_watches();
    // tq-mutant M-1905 wrong-argument assumes=A-1905 killed-by=restart_reads_fresh_owned_holds_and_quota_before_skill_rereads
    // | let owned: Vec<_> = now.iter().collect();
    let owned: Vec<_> = vigil.session_holds(owner, now.iter(), true).collect();
    let ids = owned
        .iter()
        .map(|hold| hold.spec.id.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let mut lines = vec![if ids.is_empty() {
        include_str!("hooks/copy/no-hold.txt").trim_end().into()
    } else {
        include_str!("hooks/copy/holds.txt")
            .trim_end()
            .replace("{ids}", &ids)
    }];
    let quota = match provider {
        Provider::ClaudeCode => QuotaProvider::Claude,
        Provider::Codex => QuotaProvider::Codex,
        Provider::Cursor => return lines,
    };
    lines.extend(vigil.hook_usage_lines(quota, &now, &owned));
    lines
}
