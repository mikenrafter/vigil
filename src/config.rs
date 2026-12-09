//! Runtime configuration read from the environment at the binary edge.
//!
//! Environment variables (all optional):
//!
//! - `VIGIL_JUDGE_URL`: the judge, a Jev-style typed-decision endpoint
//!   (`POST /v1/predict`, `GET /health`; Laya is one implementation). Default
//!   `http://127.0.0.1:4010`. Only watches with `fire = "judge"` use it.
//! - `VIGIL_JUDGE_STATE_BYTES`, `VIGIL_DIGEST_MAX_BYTES`: size limits (W2, W3).
//! - `VIGIL_CLAUDE_PROJECTS_DIR`, `CLAUDE_CONFIG_DIR`: where Claude Code keeps
//!   session transcripts (AI1').
//! - `HOME`: where Claude Code keeps its credentials for the usage probe.
//! - `VIGIL_CLAUDE_USAGE_URL`: replaces the Claude usage endpoint (tests only).
//! - `VIGIL_ON_CREDIT_CHANGE`: a hook run when the credit state changes (AI8).
//! - `VIGIL_ADVISORIES_FILE`, `VIGIL_REMINDERS_FILE`: config files (`off`
//!   turns each off).
//! - `VIGIL_COLD_SUMMARY`: the summary instruction `cold` gives, replacing
//!   [`DEFAULT_COLD_SUMMARY`] (for example "post an inline BabelTele
//!   summary").
//! - `VIGIL_ORCHESTRATOR_CONFIRM`: `off` turns the orchestrator challenge off.
//! - `PATH`: searched for `boat` when the advisories file is first seeded, and
//!   for `qex` when a hold names `qex:` or `idle:` work.

use std::path::PathBuf;
use std::time::Duration;

pub const DEFAULT_JUDGE_URL: &str = "http://127.0.0.1:4010";
pub const DEFAULT_JUDGE_STATE_BYTES: usize = 2560;
pub const DEFAULT_DIGEST_MAX_BYTES: usize = 8192;
/// W2: `VIGIL_JUDGE_STATE_BYTES` is clamped to at least this (1024 prompt +
/// 1536 observations), so the judge state never exceeds the setting.
pub const MIN_JUDGE_STATE_BYTES: usize = 2560;
/// W3: `VIGIL_DIGEST_MAX_BYTES` is clamped to at least this, so the
/// `[digest cut]` marker (12 bytes) always fits with content beside it.
pub const MIN_DIGEST_MAX_BYTES: usize = 64;
/// AI2': the credit check repeats this often during a long call (240 s).
pub const DEFAULT_CREDIT_CHECK_EVERY: Duration = Duration::from_secs(240);
/// AI8: the credit-change hook is killed after this long (10 s).
pub const DEFAULT_CREDIT_HOOK_TIMEOUT: Duration = Duration::from_secs(10);
/// What `cold` tells the agent to post before it ends its turn, unless
/// `VIGIL_COLD_SUMMARY` says otherwise.
pub const DEFAULT_COLD_SUMMARY: &str = "compact the session: queue one /compact carrying a summary of it (task, progress, in-flight ids, tools, the user's standing rules); a final message alone is not going cold";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// `VIGIL_JUDGE_URL` (D5).
    pub judge_url: String,
    /// `VIGIL_JUDGE_STATE_BYTES`, already clamped to >= 2560 by
    /// `from_lookup` (W2).
    pub judge_state_bytes: usize,
    /// `VIGIL_DIGEST_MAX_BYTES`, already clamped to >= 64 by `from_lookup`
    /// (W3).
    pub digest_max_bytes: usize,
    /// Judge predict timeout (SPEC: default 10 s).
    pub judge_timeout: Duration,
    /// Judge `/health` timeout (SPEC: 2 s).
    pub health_timeout: Duration,
    /// AI1' (A7): where Claude Code keeps session transcripts. Order:
    /// `VIGIL_CLAUDE_PROJECTS_DIR`, `$CLAUDE_CONFIG_DIR/projects`,
    /// `$HOME/.claude/projects`; `None` when none of them can be formed.
    pub claude_projects_dir: Option<PathBuf>,
    /// `HOME`: the usage probe reads `.claude/.credentials.json` under it;
    /// `None` polls no Claude usage.
    pub home: Option<PathBuf>,
    /// `CLAUDE_CODE_SESSION_ID` is set: vigil runs inside a Claude Code
    /// session, so Claude counts as set up on this host even without
    /// `$HOME/.claude`.
    pub claude_session: bool,
    /// `VIGIL_CLAUDE_USAGE_URL`, default the Claude OAuth usage endpoint. A
    /// test seam: the token goes wherever this points.
    pub claude_usage_url: String,
    /// AI8 (A11): `VIGIL_ON_CREDIT_CHANGE`; empty or unset is `None`.
    pub on_credit_change: Option<String>,
    /// AI2': pause between credit checks inside a long call (default 240 s).
    pub credit_check_every: Duration,
    /// AI8: how long the hook may run (default 10 s).
    pub credit_hook_timeout: Duration,
    /// Advisories file: `VIGIL_ADVISORIES_FILE` (`off` turns advisories off),
    /// else `$XDG_CONFIG_HOME/vigil/advisories.toml`, else
    /// `$HOME/.config/vigil/advisories.toml`; `None` when off or no place can be
    /// formed. No file means no advisories and no `advice` key anywhere.
    pub advisories_file: Option<PathBuf>,
    /// `$PATH`: where the first-use seed looks for `boat` and a hold looks
    /// for `qex`.
    pub path: Option<String>,
    /// `VIGIL_COLD_SUMMARY`, else [`DEFAULT_COLD_SUMMARY`]: the instruction
    /// phrase in `cold`'s `next` and in the MCP server instructions.
    pub cold_summary: String,
    /// Reminder config, re-read at delivery; off disables reminders.
    pub reminders_file: Option<PathBuf>,
    /// Role table and agent caps for dispatch advice: `$XDG_CONFIG_HOME/vigil/dispatch-roles.json`,
    /// else `$HOME/.config/vigil/dispatch-roles.json`. No file means no role or cap advice.
    pub dispatch_roles_file: Option<PathBuf>,
    /// Orchestrator mode asks for the day's token (owner 2026-11-14,
    /// `orchestrator.rs`). Off only in this crate's own test sandboxes.
    pub orchestrator_confirm: bool,
    /// Where session context is read from (usage slice 7).
    pub context: ContextSources,
}

/// The sources of agent-visible context (usage slice 7), from the
/// environment at the binary edge. Each `None` reads nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContextSources {
    /// `CODEX_THREAD_ID`: the caller's own Codex session.
    pub codex_thread_id: Option<String>,
    /// `ANTIGRAVITY_CONVERSATION_ID`: the caller's own Antigravity conversation.
    pub antigravity_conversation_id: Option<String>,
    /// `$CODEX_HOME/sessions`, else `$HOME/.codex/sessions`.
    pub codex_sessions_dir: Option<PathBuf>,
    /// `$GEMINI_HOME/antigravity-acp/conversations`, else under `$HOME/.gemini`.
    pub antigravity_conversations_dir: Option<PathBuf>,
    /// `AGENTPACE_T3_DB`, else `$HOME/.t3/userdata/statev2.sqlite` (read-only).
    pub t3_db: Option<PathBuf>,
    /// `$XDG_CONFIG_HOME/vigil/context.toml`, else `$HOME/.config/vigil/context.toml`.
    pub thresholds_file: Option<PathBuf>,
}

impl ContextSources {
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> ContextSources {
        let non_empty = |name: &str| lookup(name).filter(|value| !value.is_empty());
        let home = non_empty("HOME").map(PathBuf::from);
        let under_home = |relative: &str| home.as_ref().map(|home| home.join(relative));
        ContextSources {
            codex_thread_id: non_empty("CODEX_THREAD_ID"),
            antigravity_conversation_id: non_empty("ANTIGRAVITY_CONVERSATION_ID"),
            codex_sessions_dir: non_empty("CODEX_HOME").map(|dir| PathBuf::from(dir).join("sessions")).or_else(|| under_home(".codex/sessions")),
            antigravity_conversations_dir: non_empty("GEMINI_HOME")
                .map(PathBuf::from)
                .or_else(|| under_home(".gemini"))
                .map(|dir| dir.join("antigravity-acp/conversations")),
            t3_db: non_empty("AGENTPACE_T3_DB").map(PathBuf::from).or_else(|| under_home(".t3/userdata/statev2.sqlite")),
            thresholds_file: non_empty("XDG_CONFIG_HOME")
                .map(|dir| PathBuf::from(dir).join("vigil/context.toml"))
                .or_else(|| under_home(".config/vigil/context.toml")),
        }
    }
}

impl Config {
    /// Build from an environment lookup (`|name| std::env::var(name).ok()` in
    /// the binary; a closure over a map in tests). Unset or unparsable
    /// numeric values fall back to the defaults above; parsed values below
    /// `MIN_JUDGE_STATE_BYTES` / `MIN_DIGEST_MAX_BYTES` are raised to them
    /// (W2, W3). Values above the floors are taken as given.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Config {
        let number = |name: &str, default: usize, floor: usize| {
            lookup(name)
                .and_then(|raw| raw.trim().parse::<usize>().ok())
                .map_or(default, |value| value.max(floor))
        };
        let non_empty = |name: &str| lookup(name).filter(|value| !value.is_empty());
        let claude_projects_dir = non_empty("VIGIL_CLAUDE_PROJECTS_DIR")
            .map(PathBuf::from)
            .or_else(|| non_empty("CLAUDE_CONFIG_DIR").map(|dir| PathBuf::from(dir).join("projects")))
            .or_else(|| non_empty("HOME").map(|home| PathBuf::from(home).join(".claude/projects")));
        Config {
            judge_url: lookup("VIGIL_JUDGE_URL").unwrap_or_else(|| DEFAULT_JUDGE_URL.to_string()),
            judge_state_bytes: number("VIGIL_JUDGE_STATE_BYTES", DEFAULT_JUDGE_STATE_BYTES, MIN_JUDGE_STATE_BYTES),
            digest_max_bytes: number("VIGIL_DIGEST_MAX_BYTES", DEFAULT_DIGEST_MAX_BYTES, MIN_DIGEST_MAX_BYTES),
            judge_timeout: Duration::from_secs(10),
            health_timeout: Duration::from_secs(2),
            claude_projects_dir,
            home: non_empty("HOME").map(PathBuf::from),
            // ↳ CLAIM(usable-setup-only)
            // tq-mutant M-188 constant-result assumes=A-88 killed-by=only_providers_set_up_on_this_host_are_polled
            // | claude_session: false,
            claude_session: non_empty("CLAUDE_CODE_SESSION_ID").is_some(),
            claude_usage_url: non_empty("VIGIL_CLAUDE_USAGE_URL").unwrap_or_else(|| crate::usage::live::DEFAULT_CLAUDE_USAGE_URL.to_string()),
            on_credit_change: non_empty("VIGIL_ON_CREDIT_CHANGE"),
            credit_check_every: DEFAULT_CREDIT_CHECK_EVERY,
            credit_hook_timeout: DEFAULT_CREDIT_HOOK_TIMEOUT,
            advisories_file: match non_empty("VIGIL_ADVISORIES_FILE") {
                Some(setting) if setting == "off" => None,
                Some(path) => Some(PathBuf::from(path)),
                None => non_empty("XDG_CONFIG_HOME")
                    .map(|dir| PathBuf::from(dir).join("vigil/advisories.toml"))
                    .or_else(|| non_empty("HOME").map(|home| PathBuf::from(home).join(".config/vigil/advisories.toml"))),
            },
            reminders_file: match non_empty("VIGIL_REMINDERS_FILE") {
                Some(setting) if setting == "off" => None,
                Some(path) => Some(PathBuf::from(path)),
                None => non_empty("XDG_CONFIG_HOME")
                    .map(|dir| PathBuf::from(dir).join("vigil/reminders.toml"))
                    .or_else(|| non_empty("HOME").map(|home| PathBuf::from(home).join(".config/vigil/reminders.toml"))),
            },
            dispatch_roles_file: non_empty("XDG_CONFIG_HOME")
                .map(|dir| PathBuf::from(dir).join("vigil/dispatch-roles.json"))
                .or_else(|| non_empty("HOME").map(|home| PathBuf::from(home).join(".config/vigil/dispatch-roles.json"))),
            path: non_empty("PATH"),
            cold_summary: non_empty("VIGIL_COLD_SUMMARY").map_or_else(|| DEFAULT_COLD_SUMMARY.to_string(), |text| text.trim().to_string()),
            orchestrator_confirm: lookup("VIGIL_ORCHESTRATOR_CONFIRM").as_deref() != Some("off"),
            context: ContextSources::from_lookup(&lookup),
        }
    }
}

/// The first executable file called `name` in the directories of `path` (a
/// `PATH` value), or `None`. Used to decide, before anything else happens,
/// whether an optional tool (`boat`, `qex`) is there at all.
pub fn find_on_path(name: &str, path: Option<&str>) -> Option<PathBuf> {
    use std::os::unix::fs::PermissionsExt;
    std::env::split_paths(path?)
        .filter(|dir| !dir.as_os_str().is_empty())
        .map(|dir| dir.join(name))
        .find(|candidate| std::fs::metadata(candidate).is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |name| map.get(name).cloned()
    }

    #[test]
    fn unset_environment_gives_the_documented_defaults() {
        // why: SPEC "Tick logic"/"Envelope"/D5/Failure rules: judge URL
        //      http://127.0.0.1:4010, state 2560 bytes, digest 8192 bytes,
        //      judge timeout 10 s, health timeout 2 s.
        // proves: CLAIM(config-defaults)
        let config = Config::from_lookup(lookup(&[]));
        assert_eq!(config.judge_url, "http://127.0.0.1:4010");
        assert_eq!(config.judge_state_bytes, 2560);
        assert_eq!(config.digest_max_bytes, 8192);
        assert_eq!(config.judge_timeout, Duration::from_secs(10));
        assert_eq!(config.health_timeout, Duration::from_secs(2));
    }

    #[test]
    fn environment_overrides_each_documented_variable_when_above_the_floors() {
        // why: the three variables named in SPEC must each be honoured. Values
        //      above the W2/W3 floors (2560 / 64) are taken as given: the
        //      above-floor override half of T6.
        // proves: CLAIM(config-env)
        let config = Config::from_lookup(lookup(&[
            ("VIGIL_JUDGE_URL", "http://10.0.0.5:9"),
            ("VIGIL_JUDGE_STATE_BYTES", "4000"),
            ("VIGIL_DIGEST_MAX_BYTES", "200"),
        ]));
        assert_eq!(config.judge_url, "http://10.0.0.5:9");
        assert_eq!(config.judge_state_bytes, 4000);
        assert_eq!(config.digest_max_bytes, 200);
    }

    #[test]
    fn judge_state_bytes_below_2560_is_raised_to_2560_and_the_floor_is_inclusive() {
        // why: W2 (T6): VIGIL_JUDGE_STATE_BYTES is clamped to at least 2560
        //      (1024-byte prompt + 1536 observation bytes), so total judge
        //      state never exceeds the setting. Boundary: 2559 -> 2560, 2560
        //      stays, 2561 stays. 0 and 1 parse as numbers and are raised too;
        //      garbage and negative numbers do not parse and take the default
        //      (also 2560, so those two rows would pass without the clamp: the
        //      numeric rows are the ones that bite).
        // proves: CLAIM(config-floors)
        let cases = [
            ("0", 2560), ("1", 2560), ("100", 2560), ("1536", 2560), ("2559", 2560),
            ("2560", 2560), ("2561", 2561), ("4000", 4000), ("1000000", 1_000_000),
            ("garbage", 2560), ("-5", 2560), ("", 2560),
        ];
        for (raw, expected) in cases {
            let config = Config::from_lookup(lookup(&[("VIGIL_JUDGE_STATE_BYTES", raw)]));
            assert_eq!(config.judge_state_bytes, expected, "VIGIL_JUDGE_STATE_BYTES={raw:?}");
        }
        assert_eq!(MIN_JUDGE_STATE_BYTES, 2560, "the floor is 1024 prompt + 1536 observations");
    }

    #[test]
    fn digest_max_bytes_below_64_is_raised_to_64_and_the_floor_is_inclusive() {
        // why: W3 (T6): VIGIL_DIGEST_MAX_BYTES is clamped to at least 64 so the
        //      12-byte `[digest cut]` marker always fits with content beside
        //      it. Boundary: 63 -> 64, 64 stays, 65 stays; 0, 1 and 12 (the
        //      marker length) are raised. Unparsable values take the 8192
        //      default.
        // proves: CLAIM(config-floors)
        let cases = [
            ("0", 64), ("1", 64), ("12", 64), ("63", 64), ("64", 64), ("65", 65),
            ("200", 200), ("8192", 8192), ("garbage", 8192), ("-1", 8192),
        ];
        for (raw, expected) in cases {
            let config = Config::from_lookup(lookup(&[("VIGIL_DIGEST_MAX_BYTES", raw)]));
            assert_eq!(config.digest_max_bytes, expected, "VIGIL_DIGEST_MAX_BYTES={raw:?}");
        }
        assert_eq!(MIN_DIGEST_MAX_BYTES, 64);
    }

    #[test]
    fn the_auto_interval_settings_have_their_documented_defaults() {
        // why: AI2' (240 s credit check), AI8 (10 s hook timeout, no hook by
        //      default), the live Claude usage endpoint, A7 (no HOME: nowhere
        //      to look, and no Claude usage probe).
        //      The shipped values, not the overrides tests use elsewhere.
        // proves: CLAIM(AI2'), CLAIM(AI8)
        let config = Config::from_lookup(lookup(&[]));
        assert_eq!(config.credit_check_every, Duration::from_secs(240));
        assert_eq!(config.credit_hook_timeout, Duration::from_secs(10));
        assert_eq!(config.claude_usage_url, "https://api.anthropic.com/api/oauth/usage");
        assert_eq!(config.on_credit_change, None);
        assert_eq!(config.claude_projects_dir, None);
        assert_eq!(config.home, None);
    }

    #[test]
    fn the_claude_projects_dir_follows_vigil_then_claude_config_then_home() {
        // why: A7: Claude Code relocates ~/.claude with CLAUDE_CONFIG_DIR, and
        //      tests (and odd installs) need a vigil-specific override.
        //      Order: VIGIL_CLAUDE_PROJECTS_DIR, $CLAUDE_CONFIG_DIR/projects,
        //      $HOME/.claude/projects. An empty value is unset, so a blank
        //      override cannot point vigil at the current directory.
        // proves: CLAIM(AI1')
        let dir = |pairs: &[(&str, &str)]| Config::from_lookup(lookup(pairs)).claude_projects_dir;
        assert_eq!(dir(&[("HOME", "/home/u")]), Some(PathBuf::from("/home/u/.claude/projects")));
        assert_eq!(dir(&[("HOME", "/home/u"), ("CLAUDE_CONFIG_DIR", "/cfg")]), Some(PathBuf::from("/cfg/projects")));
        assert_eq!(
            dir(&[("HOME", "/home/u"), ("CLAUDE_CONFIG_DIR", "/cfg"), ("VIGIL_CLAUDE_PROJECTS_DIR", "/v")]),
            Some(PathBuf::from("/v"))
        );
        assert_eq!(dir(&[("HOME", "/home/u"), ("CLAUDE_CONFIG_DIR", ""), ("VIGIL_CLAUDE_PROJECTS_DIR", "")]), Some(PathBuf::from("/home/u/.claude/projects")));
        assert_eq!(dir(&[("HOME", "")]), None);
        assert_eq!(dir(&[("CLAUDE_CONFIG_DIR", "/cfg")]), Some(PathBuf::from("/cfg/projects")), "no HOME needed when the config dir is given");
    }

    #[test]
    fn the_usage_endpoint_and_the_credit_hook_come_from_the_environment() {
        // why: `VIGIL_CLAUDE_USAGE_URL` (tests must be able to replace the
        //      Claude endpoint), A11 `VIGIL_ON_CREDIT_CHANGE` (the AI8 hook).
        //      Empty is unset, like VIGIL_TEST_FAULT="" (b2a0709).
        // proves: CLAIM(AI8)
        let config = Config::from_lookup(lookup(&[("VIGIL_CLAUDE_USAGE_URL", "http://127.0.0.1:9/usage"), ("VIGIL_ON_CREDIT_CHANGE", "claude-cache-ttl-policy --flag"), ("HOME", "/home/u")]));
        assert_eq!(config.claude_usage_url, "http://127.0.0.1:9/usage");
        assert_eq!(config.home, Some(PathBuf::from("/home/u")));
        assert_eq!(config.on_credit_change.as_deref(), Some("claude-cache-ttl-policy --flag"));
        let blank = Config::from_lookup(lookup(&[("VIGIL_CLAUDE_USAGE_URL", ""), ("VIGIL_ON_CREDIT_CHANGE", ""), ("HOME", "")]));
        assert_eq!(blank.claude_usage_url, "https://api.anthropic.com/api/oauth/usage");
        assert_eq!((blank.on_credit_change, blank.home), (None, None));
    }

    #[test]
    fn the_advisories_file_follows_vigil_then_xdg_config_then_home_and_can_be_turned_off() {
        // why: owner: "~/.config/vigil/advisories.toml (or the repo's existing
        //      convention)". Order: VIGIL_ADVISORIES_FILE, then
        //      $XDG_CONFIG_HOME/vigil/advisories.toml, then
        //      $HOME/.config/vigil/advisories.toml. Empty counts as unset (like
        //      the other variables here). `off` disables advisories (the test
        //      sandboxes use it so nothing is written into their HOME or
        //      XDG_CONFIG_HOME). Nowhere to look: disabled.
        // proves: CLAIM(advisory-file)
        let file = |pairs: &[(&str, &str)]| Config::from_lookup(lookup(pairs)).advisories_file;
        assert_eq!(file(&[("HOME", "/home/u")]), Some(PathBuf::from("/home/u/.config/vigil/advisories.toml")));
        assert_eq!(file(&[("HOME", "/home/u"), ("XDG_CONFIG_HOME", "/cfg")]), Some(PathBuf::from("/cfg/vigil/advisories.toml")));
        assert_eq!(file(&[("HOME", "/home/u"), ("XDG_CONFIG_HOME", "/cfg"), ("VIGIL_ADVISORIES_FILE", "/x/a.toml")]), Some(PathBuf::from("/x/a.toml")));
        assert_eq!(file(&[("HOME", "/home/u"), ("XDG_CONFIG_HOME", ""), ("VIGIL_ADVISORIES_FILE", "")]), Some(PathBuf::from("/home/u/.config/vigil/advisories.toml")));
        assert_eq!(file(&[("HOME", "/home/u"), ("VIGIL_ADVISORIES_FILE", "off")]), None);
        assert_eq!(file(&[]), None);
        assert_eq!(file(&[("HOME", "")]), None);
        assert_eq!(Config::from_lookup(lookup(&[("PATH", "/bin:/usr/bin")])).path.as_deref(), Some("/bin:/usr/bin"));
        assert_eq!(Config::from_lookup(lookup(&[("PATH", "")])).path, None);
    }

    #[test]
    fn the_cold_summary_defaults_to_a_generic_phrase_and_can_be_replaced() {
        // why: `cold` tells the agent what to post before it ends its turn.
        //      The shipped text names no private format; VIGIL_COLD_SUMMARY
        //      replaces the phrase (e.g. with a BabelTele instruction). Blank
        //      counts as unset.
        // proves: CLAIM(cold-summary)
        assert_eq!(Config::from_lookup(lookup(&[])).cold_summary, DEFAULT_COLD_SUMMARY);
        assert_eq!(Config::from_lookup(lookup(&[("VIGIL_COLD_SUMMARY", "")])).cold_summary, DEFAULT_COLD_SUMMARY);
        assert_eq!(Config::from_lookup(lookup(&[("VIGIL_COLD_SUMMARY", "post an inline BabelTele summary")])).cold_summary, "post an inline BabelTele summary");
        assert!(!DEFAULT_COLD_SUMMARY.contains("BabelTele"));
    }

    #[test]
    fn find_on_path_finds_only_executable_files() {
        // why: presence decides whether `boat` is seeded and whether a qex
        //      hold may be created. A directory, a non-executable file, an
        //      empty PATH entry and no PATH at all are all "absent"; the first
        //      executable match wins.
        // proves: CLAIM(tool-presence)
        use std::os::unix::fs::PermissionsExt;
        let one = tempfile::tempdir().unwrap();
        let two = tempfile::tempdir().unwrap();
        std::fs::create_dir(one.path().join("tool")).unwrap();
        std::fs::write(one.path().join("plain"), "x").unwrap();
        let exe = two.path().join("tool");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = format!(":{}:{}", one.path().display(), two.path().display());
        assert_eq!(find_on_path("tool", Some(&path)), Some(exe));
        assert_eq!(find_on_path("plain", Some(&path)), None);
        assert_eq!(find_on_path("missing", Some(&path)), None);
        assert_eq!(find_on_path("tool", None), None);
        assert_eq!(find_on_path("tool", Some("")), None);
    }

    #[test]
    fn the_two_floors_are_independent() {
        // why: W2/W3: clamping one variable must not touch the other (a shared
        //      clamp helper that returns the larger floor would pass the two
        //      tests above for one of them only).
        let config = Config::from_lookup(lookup(&[("VIGIL_JUDGE_STATE_BYTES", "10"), ("VIGIL_DIGEST_MAX_BYTES", "3000")]));
        assert_eq!((config.judge_state_bytes, config.digest_max_bytes), (2560, 3000));
        let config = Config::from_lookup(lookup(&[("VIGIL_JUDGE_STATE_BYTES", "9000"), ("VIGIL_DIGEST_MAX_BYTES", "10")]));
        assert_eq!((config.judge_state_bytes, config.digest_max_bytes), (9000, 64));
    }
}
