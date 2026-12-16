//! The live provider transports behind [`super::polling::UsageStore::refresh`],
//! each run through the bounded probe runner (time, output, process group).
//!
//! * Claude: `GET` the OAuth usage endpoint through `curl`, the token and
//!   headers given on stdin as a curl config (`--config -`), never on a
//!   command line, in the environment or in an error.
//! * Codex: one `codex app-server` dialogue: `initialize`, `initialized`,
//!   `account/read`, `account/rateLimits/read`, each reply matched by id so
//!   interleaved notifications are skipped.
//! * Gemini: `agy --print /usage`, set up as the donor sets it up
//!   (CLAIM(agy-invocation)).
//!
//! A provider is set up on this host when `$HOME/.claude` exists or vigil
//! runs inside a Claude Code session (Claude), or when `codex` / `agy` is on
//! `PATH` (Codex, Gemini). It is polled only when it is
//! also usable: Claude needs an OAuth access token in
//! `$HOME/.claude/.credentials.json`. A set-up provider that is not usable is
//! never probed, and the readers show it with the reason (see
//! [`LiveProbes::setup`]). Executables are looked up on the configured
//! `PATH`, so a host or test without them starts nothing.
//!
//! Mating parts: `keepalive.rs` calls [`Vigil::refresh_usage`] before a live
//! call senses; `decode` in `polling.rs` turns each body into samples.

use super::polling::{
    Account, MAX_PROBE_OUTPUT_BYTES, POLL_INTERVAL_S, ProbeResult, Provider, UsageStore, decode,
    probe_command, probe_command_fed,
};
use crate::{
    advisory_eval::{Advice, AdviceKind},
    clock::Timestamp,
    config::{Config, find_on_path},
    engine::Vigil,
    process::{GroupGuard, lead_own_group},
};
use serde_json::{Value, json};
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::time::Instant;

/// Default provider probe bound. Antigravity gets a separate allowance above
/// its own print deadline; every probe also respects the call's remaining budget.
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
const GEMINI_PROBE_TIMEOUT: Duration = Duration::from_secs(20);

/// The account every provider is stored under until accounts are told apart.
pub(crate) const DEFAULT_ACCOUNT: &str = "default";

/// The Claude OAuth usage endpoint (`VIGIL_CLAUDE_USAGE_URL` replaces it in
/// tests).
pub const DEFAULT_CLAUDE_USAGE_URL: &str = "https://api.anthropic.com/api/oauth/usage";

/// The largest credentials file read for the token.
const MAX_CREDENTIALS_BYTES: u64 = 64 * 1024;

/// After the last Codex reply, how long the app-server gets to exit on its
/// closed stdin before its group is killed.
const CODEX_EXIT_GRACE: Duration = Duration::from_secs(1);

/// The host's provider set-up, from the configuration.
#[derive(Debug, Clone)]
pub(crate) struct LiveProbes {
    home: Option<PathBuf>,
    /// Running inside a Claude Code session (`CLAUDE_CODE_SESSION_ID`).
    claude_session: bool,
    path: Option<String>,
    claude_url: String,
}

impl LiveProbes {
    pub(crate) fn from_config(config: &Config) -> Self {
        Self { home: config.home.clone(), claude_session: config.claude_session, path: config.path.clone(), claude_url: config.claude_usage_url.clone() }
    }

    fn credentials(&self) -> Option<PathBuf> {
        self.home.as_ref().map(|home| home.join(".claude/.credentials.json")).filter(|path| path.is_file())
    }

    /// Claude's set-up: `None` unless `$HOME/.claude` exists or vigil runs
    /// inside a Claude Code session, else whether it can be polled (an OAuth
    /// access token is readable) or why not.
    fn claude_setup(&self) -> Option<Result<(), String>> {
        // ↳ CLAIM(usable-setup-only)
        // tq-mutant M-186 condition assumes=A-86 killed-by=only_providers_set_up_on_this_host_are_polled
        // | if !self.home.as_ref().is_some_and(|home| home.join(".claude").is_dir()) {
        if !self.claude_session && !self.home.as_ref().is_some_and(|home| home.join(".claude").is_dir()) {
            return None;
        }
        // ↳ CLAIM(usable-setup-only)
        // tq-mutant M-179 constant-result assumes=A-79 killed-by=only_providers_set_up_on_this_host_are_polled
        // | Some(Ok(()))
        Some(self.credentials().ok_or_else(|| "no Claude credentials".to_owned()).and_then(|path| claude_token(&path)).map(drop))
    }

    fn tool(&self, name: &str) -> Option<PathBuf> {
        find_on_path(name, self.path.as_deref())
    }

    /// CLAIM(usable-setup-only): every provider set up on this host, in
    /// polling order, with whether it can be polled or why not. Only the
    /// usable ones are probed; the readers show the others with their reason
    /// instead of leaving them out [spec R1, holdout guidance G1;
    /// only_providers_set_up_on_this_host_are_polled,
    /// a_set_up_provider_without_credentials_is_a_row_with_its_reason].
    pub(crate) fn setup(&self) -> Vec<(Provider, Result<(), String>)> {
        let mut setup = Vec::new();
        if let Some(claude) = self.claude_setup() {
            setup.push((Provider::Claude, claude));
        }
        if self.tool("codex").is_some() {
            setup.push((Provider::Codex, Ok(())));
        }
        if self.tool("agy").is_some() {
            setup.push((Provider::Gemini, Ok(())));
        }
        setup
    }

    /// The providers to poll: set up and usable, in polling order.
    pub(crate) fn providers(&self) -> Vec<Provider> {
        self.setup().into_iter().filter_map(|(provider, usable)| usable.is_ok().then_some(provider)).collect()
    }

    /// One bounded probe of `provider`, decoded as observed at `now`.
    pub(crate) async fn probe(&self, provider: Provider, now: Timestamp, timeout: Duration) -> ProbeResult {
        let body = match provider {
            Provider::Claude => self.claude(timeout).await?,
            Provider::Codex => {
                let codex = self.tool("codex").ok_or("codex is not on PATH")?;
                codex_dialogue(tokio::process::Command::new(codex).arg("app-server"), timeout).await?
            }
            Provider::Gemini => {
                let agy = self.tool("agy").ok_or("agy is not on PATH")?;
                let snapshot = AntigravityHome::from_t3(self.home.as_deref(), now)?;
                let mut command = self.agy_command(agy);
                if let Some(snapshot) = &snapshot {
                    command.env("HOME", snapshot.dir.path()).env("GEMINI_HOME", snapshot.dir.path().join(".gemini"));
                }
                probe_command(&mut command, timeout).await?
            }
        };
        decode(provider, &body, now)
    }

    /// CLAIM(agy-invocation): print mode uses the canonical CLI store under
    /// a temporary HOME containing a read-only copy of the unexpired T3 token.
    /// The authenticated usage response establishes validity; the original
    /// token is never passed to the child or opened for writing.
    /// Strip inherited ACP connection variables and bound print mode itself
    /// [agy 1.5.13 --help; keepalive_probes_gemini_with_the_donor_profile_and_without_acp_variables,
    /// failed_gemini_auth_is_actionable_without_publishing_stderr].
    fn agy_command(&self, agy: PathBuf) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(agy);
        command.args(["--print-timeout", "15s", "--print", "/usage"]).current_dir(std::env::temp_dir());
        // ↳ CLAIM(agy-invocation)
        // tq-mutant M-243 drop-effect assumes=A-143 killed-by=keepalive_probes_gemini_with_the_donor_profile_and_without_acp_variables
        // | for key in Vec::<std::ffi::OsString>::new() {
        for key in std::env::vars_os().map(|(key, _)| key).filter(|key| key.to_str().is_some_and(|name| name.starts_with("ANTIGRAVITY_"))) {
            command.env_remove(key);
        }
        if let Some(home) = &self.home {
            command.env("HOME", home);
        }
        // The vendor CLI otherwise reads the desktop keyring even with a private HOME.
        command.env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/dev/null");
        command.env("AGY_ACP_FORCE_FILE_STORAGE", "1").env("AGY_CLI_DISABLE_AUTO_UPDATE", "1");
        command
    }

    /// CLAIM(claude-token-on-stdin): the usage request runs through curl
    /// with the URL, the bearer token and the headers in a curl config on
    /// stdin; the token is never an argument, and no error carries it or the
    /// response body (an HTTP error is its status alone)
    /// [orchestrator brief, slice 5; the_claude_token_reaches_curl_on_stdin_and_nowhere_else,
    /// claude_usage_is_read_over_http_through_the_endpoint_override].
    async fn claude(&self, timeout: Duration) -> Result<String, String> {
        let path = self.credentials().ok_or("no Claude credentials")?;
        let token = claude_token(&path)?;
        let curl = self.tool("curl").ok_or("curl is not on PATH")?;
        let config = curl_config(&self.claude_url, &token)?;
        let mut command = tokio::process::Command::new(curl);
        // ↳ CLAIM(claude-token-on-stdin)
        // tq-mutant M-180 wrong-argument assumes=A-80 killed-by=the_claude_token_reaches_curl_on_stdin_and_nowhere_else
        // | command.args(["--silent", "--show-error", "--config", "-", "--oauth2-bearer", token.as_str()]);
        command.args(["--silent", "--show-error", "--config", "-"]);
        let output = probe_command_fed(&mut command, Some(config.as_bytes()), timeout).await?;
        let (body, status) = output.rsplit_once('\n').ok_or("Claude usage response has no HTTP status")?;
        match status.trim().parse::<u16>() {
            // ↳ CLAIM(claude-token-on-stdin)
            // tq-mutant M-182 boundary assumes=A-82 killed-by=claude_usage_is_read_over_http_through_the_endpoint_override
            // | Ok(200..=599) => Ok(body.to_owned()),
            Ok(200..=299) => Ok(body.to_owned()),
            // ↳ CLAIM(claude-token-on-stdin)
            // tq-mutant M-181 wrong-argument assumes=A-81 killed-by=the_claude_token_reaches_curl_on_stdin_and_nowhere_else
            // | Ok(code @ (401 | 403)) => Err(format!("Claude usage request rejected: HTTP {code}: {body}")),
            Ok(code @ (401 | 403)) => Err(format!("Claude usage request rejected: HTTP {code} (sign in again)")),
            Ok(code) => Err(format!("Claude usage request failed: HTTP {code}")),
            Err(_) => Err("Claude usage response has no HTTP status".into()),
        }
    }
}

/// Owns a disposable print-mode home so only T3 can update its OAuth store.
/// Read-only permissions also refuse refresh writes inside the snapshot.
/// The private temporary directory removes the copied secret after the probe.
struct AntigravityHome {
    dir: tempfile::TempDir,
}

impl AntigravityHome {
    fn from_t3(home: Option<&std::path::Path>, now: Timestamp) -> Result<Option<Self>, String> {
        use std::io::Read as _;
        let Some(home) = home else { return Ok(None) };
        let profiles = home.join(".t3/userdata/providers/antigravity");
        if !profiles.exists() { return Ok(None) }
        let sign_in = || "Antigravity signed out; sign in to Antigravity in T3 Code".to_owned();
        let failed = || "Antigravity probe failed; cannot read T3 authentication state".to_owned();
        let mut profiles = std::fs::read_dir(profiles).map_err(|_| failed())?
            .collect::<Result<Vec<_>, _>>().map_err(|_| failed())?
            .into_iter().map(|entry| entry.path()).filter(|path| path.is_dir());
        let Some(profile) = profiles.next() else { return Err(sign_in()) };
        if profiles.next().is_some() {
            return Err("multiple T3 Antigravity profiles; usage account is ambiguous".into());
        }
        let mut token = Vec::new();
        std::fs::File::open(profile.join("antigravity-acp/antigravity-oauth-token"))
            .and_then(|file| file.take(MAX_CREDENTIALS_BYTES + 1).read_to_end(&mut token))
            .map_err(|error| if error.kind() == std::io::ErrorKind::NotFound { sign_in() } else { failed() })?;
        if token.len() as u64 > MAX_CREDENTIALS_BYTES { return Err(failed()) }
        let mut value: Value = serde_json::from_slice(&token).map_err(|_| failed())?;
        let refresh = value.pointer("/token/refresh_token").and_then(Value::as_str).is_some_and(|s| !s.is_empty());
        let access = value.pointer("/token/access_token").and_then(Value::as_str).is_some_and(|s| !s.is_empty());
        if !access {
            return Err(if refresh { "Antigravity access token expired; refresh pending in T3 Code".into() } else { sign_in() });
        }
        let expiry = value.pointer("/token/expiry").and_then(Value::as_str)
            .and_then(|expiry| chrono::DateTime::parse_from_rfc3339(expiry).ok()).ok_or_else(failed)?;
        // Leave enough life for the complete bounded probe, without initiating refresh.
        if expiry.timestamp() <= now.0.timestamp().saturating_add(60) {
            return Err(if refresh { "Antigravity access token expired; refresh pending in T3 Code".into() } else { sign_in() });
        }
        // A read-only file alone cannot prevent an OAuth refresh request.
        // Withhold the refresh token so T3 remains its sole user.
        value.get_mut("token").and_then(Value::as_object_mut).ok_or_else(failed)?.remove("refresh_token");
        let token = serde_json::to_vec(&value).map_err(|_| failed())?;
        let snapshot = Self { dir: tempfile::tempdir().map_err(|_| "cannot create Antigravity usage home")? };
        let cli = snapshot.dir.path().join(".gemini/antigravity-cli");
        std::fs::create_dir_all(&cli).map_err(|_| "cannot create Antigravity usage store")?;
        // The shell wrapper discovers T3 profiles, while an unwrapped vendor CLI
        // reads the canonical store. Both receive a disposable credential copy.
        let donor = snapshot.dir.path().join(".t3/userdata/providers/antigravity/probe/antigravity-acp");
        std::fs::create_dir_all(&donor).map_err(|_| "cannot create Antigravity usage profile")?;
        for dir in [cli, donor] {
            let path = dir.join("antigravity-oauth-token");
            std::fs::write(&path, &token).map_err(|_| "cannot prepare Antigravity usage token")?;
            #[cfg(unix)] {
                use std::os::unix::fs::PermissionsExt as _;
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400))
                    .map_err(|_| "cannot protect Antigravity usage token")?;
            }
            #[cfg(not(unix))] {
                return Err("read-only Antigravity usage snapshots require Unix".into());
            }
        }
        Ok(Some(snapshot))
    }
}

/// `claudeAiOauth.accessToken`, from a bounded read.
fn claude_token(path: &std::path::Path) -> Result<String, String> {
    use std::io::Read as _;
    let mut text = String::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_CREDENTIALS_BYTES).read_to_string(&mut text))
        .map_err(|error| format!("Claude credentials unreadable: {error}"))?;
    let value: Value = serde_json::from_str(&text).map_err(|_| "Claude credentials are not JSON")?;
    value
        .pointer("/claudeAiOauth/accessToken")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| "Claude credentials have no OAuth access token".into())
}

/// A curl config for the usage request. The body is followed by a newline
/// and the HTTP status. Refuses a URL or token that would need quoting, so
/// neither can add a curl option.
fn curl_config(url: &str, token: &str) -> Result<String, String> {
    // ↳ CLAIM(claude-token-on-stdin)
    // tq-mutant M-183 condition assumes=A-83 killed-by=a_url_or_token_that_would_need_quoting_is_refused
    // | let plain = |text: &str| !text.is_empty();
    let plain = |text: &str| !text.is_empty() && text.chars().all(|c| c.is_ascii_graphic() && c != '"' && c != '\\');
    if !plain(url) {
        return Err("Claude usage URL has characters a curl config cannot hold".into());
    }
    if !plain(token) {
        return Err("Claude OAuth token has unexpected characters".into());
    }
    Ok(format!(
        "url = \"{url}\"\n\
         header = \"Authorization: Bearer {token}\"\n\
         header = \"Accept: application/json\"\n\
         header = \"anthropic-beta: oauth-2025-04-20\"\n\
         header = \"User-Agent: claude-code/2.0.0\"\n\
         write-out = \"\\n%{{http_code}}\"\n"
    ))
}

/// CLAIM(codex-live-rpc): Codex usage is one bounded `app-server` dialogue:
/// `initialize`, the `initialized` notification, `account/read` without a
/// token refresh, then `account/rateLimits/read`, whose whole reply is the
/// body. Each reply is the line carrying its request's id; notifications and
/// other lines between are skipped. The dialogue shares the probe bounds:
/// [`MAX_PROBE_OUTPUT_BYTES`] of output in all, `timeout`, and its own
/// process group killed at the end [uw-adapters codex.rs `limits` at
/// 4d46bb27; keepalive_reads_the_codex_rate_limit_reply_after_initializing].
pub(crate) async fn codex_dialogue(command: &mut tokio::process::Command, timeout: Duration) -> Result<String, String> {
    use tokio::io::AsyncReadExt as _;
    let program = command.as_std().get_program().to_string_lossy().into_owned();
    command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true);
    lead_own_group(command);
    let mut child = command.spawn().map_err(|error| format!("cannot start {program}: {error}"))?;
    let mut guard = GroupGuard::of(&child);
    let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        return Err(format!("{program} streams are not piped"));
    };
    let mut lines = tokio::io::BufReader::new(stdout.take(MAX_PROBE_OUTPUT_BYTES as u64 + 1));
    let run = async {
        let client = json!({"clientInfo": {"name": "vigil", "title": "vigil", "version": env!("CARGO_PKG_VERSION")}});
        rpc(&mut stdin, &mut lines, &program, 1, "initialize", client).await?;
        send(&mut stdin, &program, &json!({"method": "initialized"})).await?;
        let account = rpc(&mut stdin, &mut lines, &program, 2, "account/read", json!({"refreshToken": false})).await?;
        if account.get("result").is_none_or(Value::is_null) {
            return Err(format!("{program} account/read has no result: {}", error_of(&account)));
        }
        let limits = rpc(&mut stdin, &mut lines, &program, 3, "account/rateLimits/read", json!({})).await?;
        drop(stdin);
        let _ = tokio::time::timeout(CODEX_EXIT_GRACE, child.wait()).await;
        Ok(limits.to_string())
    };
    // ↳ CLAIM(codex-live-rpc)
    // tq-mutant M-172 drop-effect assumes=A-72 replaces=3 killed-by=keepalive_reads_the_codex_rate_limit_reply_after_initializing
    // | let outcome = probe_command(command, timeout).await;
    let outcome = tokio::time::timeout(timeout, run)
        .await
        .unwrap_or_else(|_| Err(format!("{program} timed out after {} ms", timeout.as_millis())));
    guard.kill_now();
    outcome
}

async fn send(stdin: &mut tokio::process::ChildStdin, program: &str, message: &Value) -> Result<(), String> {
    use tokio::io::AsyncWriteExt as _;
    let line = format!("{message}\n");
    stdin.write_all(line.as_bytes()).await.map_err(|error| format!("writing to {program}: {error}"))?;
    stdin.flush().await.map_err(|error| format!("writing to {program}: {error}"))
}

/// Send one request and read lines until the reply with its `id`.
async fn rpc<R: tokio::io::AsyncBufRead + Unpin>(
    stdin: &mut tokio::process::ChildStdin,
    lines: &mut R,
    program: &str,
    id: u64,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    use tokio::io::AsyncBufReadExt as _;
    send(stdin, program, &json!({"method": method, "id": id, "params": params})).await?;
    loop {
        let mut line = String::new();
        let read = lines.read_line(&mut line).await.map_err(|error| format!("reading {program}: {error}"))?;
        if read == 0 || !line.ends_with('\n') {
            return Err(format!("{program} output ended before the {method} reply, or passed {MAX_PROBE_OUTPUT_BYTES} bytes"));
        }
        let Ok(message) = serde_json::from_str::<Value>(&line) else { continue };
        // ↳ CLAIM(codex-live-rpc)
        if message.get("id").and_then(Value::as_u64) == Some(id) {
            return Ok(message);
        }
    }
}

fn error_of(message: &Value) -> String {
    message.get("error").map_or_else(|| "no error given".to_owned(), Value::to_string)
}

impl Vigil {
    /// CLAIM(usage-keepalive-entry): a blocking call refreshes every set-up
    /// provider before the first new tick. A watch already ready at entry
    /// can return without polling. Each refresh is gated by [`UsageStore::refresh`]
    /// (live hold, poll interval, `credit.lock`) and bounded by the probe
    /// timeout and the call's budget. Failures are recorded, never raised
    /// [spec §2, slice 5; keepalive_polls_gemini_only_while_a_hold_is_live_and_reuses_the_poll].
    ///
    /// CLAIM(probe-outage-delivery): returns the one-time `probe broken since
    /// <first failure>` line of each provider whose refresh crossed the
    /// failure threshold, as advice for this call's envelope [spec R1
    /// ceiling, ruling 9; keepalive_announces_the_third_failed_poll_once_across_processes].
    pub(crate) async fn refresh_usage(&self, budget_end: Instant) -> Vec<Advice> {
        let usage = self.usage_store();
        let mut notices = Vec::new();
        // ↳ CLAIM(usage-keepalive-entry)
        // tq-mutant M-170 drop-effect assumes=A-70 killed-by=keepalive_polls_gemini_only_while_a_hold_is_live_and_reuses_the_poll,cancelling_a_call_during_a_usage_probe_leaves_no_probe_descendants
        // | for provider in Vec::<Provider>::new() {
        for provider in self.usage_probes.providers() {
            let left = budget_end.saturating_duration_since(Instant::now()).saturating_sub(crate::credit::CALL_MARGIN);
            if left.is_zero() {
                return notices;
            }
            let timeout = if provider == Provider::Gemini { GEMINI_PROBE_TIMEOUT } else { PROBE_TIMEOUT }.min(left);
            let now = self.clock.now();
            let account = Account { provider, id: DEFAULT_ACCOUNT };
            // ↳ CLAIM(account-poll-cadence)
            // tq-mutant M-171 skip-branch assumes=A-71 replaces=1 killed-by=keepalive_polls_gemini_only_while_a_hold_is_live_and_reuses_the_poll,keepalive_announces_the_third_failed_poll_once_across_processes
            // | let _ = self.usage_probes.probe(provider, now, timeout).await;
            // | let notice = usage.refresh(account, now, || self.usage_probes.probe(provider, now, timeout)).await;
            let notice = usage.refresh(account, now, || self.usage_probes.probe(provider, now, timeout)).await;
            // ↳ CLAIM(failure-is-unknown): On a failed save, UsageStore unlinks
            // the snapshot and masks this process's readings.
            if let Err(error) = &notice {
                let head = format!("{} {DEFAULT_ACCOUNT}", provider_label(provider));
                notices.push(Advice {
                    id: format!("usage-{}-unpublished", head.replace(' ', "-")),
                    kind: AdviceKind::Unavailable,
                    message: format!("{head}: {error}"),
                    checked_at: now,
                    value: None,
                    resets_at: None,
                    resets_error: None,
                    window: None,
                    unit: None,
                });
            }
            // ↳ CLAIM(probe-outage-delivery)
            // tq-mutant M-207 drop-effect assumes=A-107 killed-by=keepalive_announces_the_third_failed_poll_once_across_processes
            // | if let Ok(Some(line)) = notice.map(|_| None::<String>) {
            if let Ok(Some(line)) = notice {
                let head = format!("{} {DEFAULT_ACCOUNT}", provider_label(provider));
                notices.push(Advice {
                    id: format!("usage-{}-outage", head.replace(' ', "-")),
                    kind: AdviceKind::Unavailable,
                    message: format!("{head}: {line}"),
                    checked_at: now,
                    value: None,
                    resets_at: None,
                    resets_error: None,
                    window: None,
                    unit: None,
                });
            }
        }
        notices
    }
}

impl Vigil {
    /// The earliest eligible account's due time. If none can poll, check
    /// again after a poll interval.
    pub(crate) fn next_usage_due(&self) -> Timestamp {
        let now = self.clock.now();
        let accounts = self.usage_probes.providers().into_iter().map(|provider| Account { provider, id: DEFAULT_ACCOUNT });
        self.usage_store().next_due(accounts, now)
            .unwrap_or_else(|| now.plus_secs(POLL_INTERVAL_S.unsigned_abs()))
    }

    /// CLAIM(usage-keepalive-cadence) ↳ refresh when the next account is due,
    /// then schedule from the attempts the sweep actually recorded.
    pub(crate) async fn refresh_usage_when_due(&self, due: &mut Timestamp, budget_end: Instant) -> Vec<Advice> {
        let now = self.clock.now();
        // ↳ CLAIM(usage-keepalive-cadence)
        // tq-mutant M-245 skip-branch assumes=A-145 killed-by=a_long_keepalive_refreshes_usage_on_schedule_while_its_hold_is_live
        // | if true {
        if now < *due {
            return Vec::new();
        }
        let notices = self.refresh_usage(budget_end).await;
        // If a due account could not get the lock, leave time for that poll
        // or credit check to finish before retrying within the same budget.
        // tq-mutant M-253 wrong-constant assumes=A-153 killed-by=r2_contention_at_the_usage_wake_lets_a_live_sample_expire
        // | let retry_at = now.plus_secs(POLL_INTERVAL_S.unsigned_abs());
        let retry_at = now.plus_secs(1);
        *due = self.next_usage_due().max(retry_at);
        notices
    }
}

/// `claude`, `codex`, `gemini`.
fn provider_label(provider: Provider) -> String {
    serde_json::to_value(provider).ok().and_then(|name| name.as_str().map(str::to_owned)).unwrap_or_default()
}

impl Vigil {
    /// One load of the usage state for this process's readers, with the
    /// refreshes this process could not publish masked.
    pub(crate) fn usage_snapshot(&self) -> super::polling::UsageSnapshot {
        self.usage_store().snapshot()
    }

    fn usage_store(&self) -> UsageStore {
        UsageStore::with_unwritable(self.store.clone(), self.usage_unwritable.clone())
    }
}

#[cfg(test)]
mod tests;
