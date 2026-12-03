//! Best-effort T3 waiting panels. A short-lived publisher process lets a CLI
//! keepalive exit while the PUT is still in flight, and keeps MCP replies off
//! the same network path. Publishers serialize per thread across processes.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::board::{Board, board_hold, caps_of};
use crate::cache::{WindowRequest, choose_window};
use crate::cap::CapLimits;
use crate::clock::Timestamp;
use crate::engine::Vigil;
use crate::inputs::hash_hex;
use crate::store::Store;
use crate::watch::{FireRule, WatchFile, WatchId, WatchStatus};

pub const WORKER: &str = "__t3-panel-update";
const TIMEOUT: Duration = Duration::from_secs(2);
const THROTTLE_S: u64 = 2;
const MAX_WAIT: Duration = Duration::from_secs(30);

pub struct PanelWriter {
    executable: PathBuf,
    directory: PathBuf,
    target: PanelTarget,
}

struct PanelTarget {
    origin: String,
    thread: String,
    token: String,
}

impl PanelTarget {
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Option<Self> {
        let read = |name| lookup(name).filter(|value| !value.trim().is_empty());
        Some(Self {
            origin: read("T3_PANEL_URL")?,
            thread: read("T3_THREAD_ID")?,
            token: read("T3_PANEL_TOKEN")?,
        })
    }
}

#[derive(Deserialize, Serialize)]
struct Update {
    store: PathBuf,
    directory: PathBuf,
    watch: Option<WatchId>,
    observed_at: DateTime<Utc>,
    active_until: Option<Timestamp>,
    limits: CapLimits,
}

impl PanelWriter {
    pub fn from_lookup(executable: PathBuf, state_root: &Path, lookup: impl Fn(&str) -> Option<String>) -> Option<Self> {
        Some(Self {
            executable,
            directory: state_root.join("panels"),
            target: PanelTarget::from_lookup(lookup)?,
        })
    }

    fn start(&self, update: Update) {
        let result = serde_json::to_string(&update).ok().and_then(|update| {
            tokio::process::Command::new(&self.executable)
                .arg(WORKER)
                .arg(update)
                .env("T3_PANEL_URL", &self.target.origin)
                .env("T3_THREAD_ID", &self.target.thread)
                .env("T3_PANEL_TOKEN", &self.target.token)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .spawn()
                .ok()
        });
        if result.is_none() {
            warn("could not start publisher");
        }
    }
}

impl Vigil {
    pub fn with_panel_writer(mut self, writer: Option<PanelWriter>) -> Self {
        self.panel_writer = writer;
        self
    }

    pub(crate) fn publish_waiting_panel(&self, watch: Option<&WatchFile>, now: Timestamp, budget_end: Option<Instant>) {
        let Some(writer) = &self.panel_writer else { return };
        let active_until = watch.filter(|watch| watch.status == WatchStatus::Pending).map(|watch| {
            let window = match budget_end {
                Some(end) => end.saturating_duration_since(Instant::now()).as_secs(),
                None => {
                    choose_window(&WindowRequest {
                        explicit_s: None,
                        orchestrator: watch.spec.orchestrator,
                        agent: &self.agent,
                        projects_dir: self.config.claude_projects_dir.as_deref(),
                    })
                    .interval_s
                }
            };
            now.plus_secs(window).min(watch.deadline_at)
        });
        writer.start(Update {
            store: self.store.root().into(),
            directory: writer.directory.clone(),
            watch: watch.map(|watch| watch.spec.id.clone()),
            observed_at: now.0,
            active_until,
            limits: self.cap_limits().unwrap_or_default(),
        });
    }
}

/// A tick can change the displayed hold when a sensed item ends or retries.
pub(crate) fn changed(before: &WatchFile, after: &WatchFile) -> bool {
    matches!(after.spec.fire, FireRule::Hold)
        && (after.status.is_finished()
            || !before
                .items
                .iter()
                .flatten()
                .filter(|item| item.ended_at.is_none())
                .map(|item| &item.label)
                .eq(after
                    .items
                    .iter()
                    .flatten()
                    .filter(|item| item.ended_at.is_none())
                    .map(|item| &item.label)))
}

#[derive(Default, Deserialize, Serialize)]
struct PublisherState {
    observed_at: Option<DateTime<Utc>>,
    send_after: Option<DateTime<Utc>>,
    sent: Option<Sent>,
}

#[derive(Deserialize, Serialize)]
struct Sent {
    fingerprint: String,
    page: PathBuf,
    /// The page's device and inode right after it was written. T3 pins them at
    /// PUT, so a page replaced by rename must be sent again.
    #[serde(default)]
    file_id: Option<(u64, u64)>,
    idle_since: Option<Timestamp>,
}

fn file_id(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::metadata(path).ok()?;
    Some((metadata.dev(), metadata.ino()))
}

pub async fn run_worker(update: &str, lookup: impl Fn(&str) -> Option<String>) {
    let Some(target) = PanelTarget::from_lookup(lookup) else {
        return;
    };
    match serde_json::from_str(update) {
        Ok(update) => {
            if let Err(error) = publish(update, target).await {
                warn(&error);
            }
        }
        Err(_) => warn("invalid publisher input"),
    }
}

async fn publish(update: Update, target: PanelTarget) -> Result<(), String> {
    let endpoint = panel_endpoint(&target.origin, &target.thread).ok_or("invalid panel URL")?;
    let directory = update.directory.join(hash_hex(endpoint.as_str()));
    std::fs::create_dir_all(&directory).map_err(|_| "could not create export directory")?;
    let directory = directory.canonicalize().map_err(|_| "could not resolve export directory")?;

    // Keep the checkpoint and HTTP order consistent across CLI and MCP
    // processes. The lock belongs to the publisher, never the watch.
    let _lock = acquire(&directory.join("publish.lock"))
        .await
        .map_err(|_| "could not lock publisher")?;
    let state_path = directory.join("state.json");
    let mut state = match std::fs::read(&state_path) {
        Ok(bytes) => serde_json::from_slice::<PublisherState>(&bytes).map_err(|_| "could not read publisher state")?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => PublisherState::default(),
        Err(_) => return Err("could not read publisher state".into()),
    };
    if state.observed_at.is_some_and(|last| last > update.observed_at) {
        return Ok(());
    }
    state.observed_at = Some(update.observed_at);
    let watch = update
        .watch
        .as_ref()
        .map(|id| Store::new(&update.store).load(id))
        .transpose()
        .map_err(|_| "could not read hold for export")?;
    let now = Timestamp(update.observed_at);
    let live = watch
        .as_ref()
        .filter(|watch| watch.status == WatchStatus::Pending && !watch.is_overdue(now));
    let (mut body, idle_since) = waiting_panel(watch.as_ref(), live, now, state.sent.as_ref(), update.active_until);
    let fingerprint = hash_hex(
        &json!([
            hash_hex(&target.token),
            body,
            live.and_then(|watch| watch.items.as_ref()),
            update.limits
        ])
        .to_string(),
    );
    if state
        .sent
        .as_ref()
        .is_some_and(|sent| sent.fingerprint == fingerprint && sent.file_id.is_some() && sent.file_id == file_id(&sent.page))
    {
        return checkpoint(&state_path, &state).map_err(Into::into);
    }

    if let Some(after) = state.send_after {
        let delay = Timestamp(after).duration_since(Timestamp(Utc::now()));
        if delay > MAX_WAIT {
            return Err("server asked the publisher to back off".into());
        }
        tokio::time::sleep(delay).await;
    }
    let limits = update.limits;
    let hold = live.map(|watch| board_hold(watch, now, &limits));
    let cap = hold.as_ref().and_then(|hold| hold.cap.clone());
    let board = Board {
        generated_at: now,
        holds: hold.into_iter().collect(),
        caps: caps_of(&[cap], &limits, None),
        advice: Vec::new(),
        reminders: Vec::new(),
        reminders_error: None,
        holds_error: None,
    };
    let page = write_page(&directory, &board).map_err(|_| "could not write HTML export")?;
    let Some(path) = page.to_str() else {
        let _ = std::fs::remove_file(&page);
        return Err("HTML path is not UTF-8".into());
    };
    let page_id = file_id(&page);
    body["html"] = json!({"path": path});
    let encoded = body.to_string();
    if encoded.len() > 2048 {
        let _ = std::fs::remove_file(&page);
        return Err("body exceeds 2048 bytes".into());
    }
    state.send_after = Some(Timestamp(Utc::now()).plus_secs(THROTTLE_S).0);
    checkpoint(&state_path, &state)?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(TIMEOUT)
        .build()
        .map_err(|_| "could not configure HTTP client")?;
    let response = client
        .put(endpoint)
        .bearer_auth(&target.token)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(encoded)
        .send()
        .await;
    state.send_after = Some(Timestamp(Utc::now()).plus_secs(THROTTLE_S).0);
    let response = match response {
        Ok(response) => response,
        Err(error) => {
            checkpoint(&state_path, &state)?;
            return Err(if error.is_timeout() {
                "request timed out"
            } else {
                "request failed"
            }
            .into());
        }
    };
    let status = response.status();
    if !status.is_success() {
        let _ = std::fs::remove_file(&page);
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let seconds = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()?.parse::<u64>().ok())
                .unwrap_or(THROTTLE_S)
                .max(THROTTLE_S);
            state.send_after = Some(Timestamp(Utc::now()).plus_secs(seconds).0);
        }
        checkpoint(&state_path, &state)?;
        return Err(format!("server returned {}", status.as_u16()));
    }
    let previous = state.sent.replace(Sent {
        fingerprint,
        page,
        file_id: page_id,
        idle_since,
    });
    checkpoint(&state_path, &state)?;
    if let Some(previous) = previous {
        let _ = std::fs::remove_file(previous.page);
    }
    Ok(())
}

fn waiting_panel(
    watch: Option<&WatchFile>,
    live: Option<&WatchFile>,
    now: Timestamp,
    sent: Option<&Sent>,
    active_until: Option<Timestamp>,
) -> (Value, Option<Timestamp>) {
    let mut items = live
        .into_iter()
        .flat_map(|watch| watch.items.iter().flatten())
        .filter(|item| item.ended_at.is_none());
    let item = items.next();
    let active = item.is_some() || live.is_some_and(|watch| watch.items.as_ref().is_none_or(Vec::is_empty));
    let idle_since = (!active).then(|| {
        sent.and_then(|sent| sent.idle_since)
            .or_else(|| watch.and_then(|watch| watch.finished_at))
            .unwrap_or(now)
    });
    let started_at = item
        .map(|item| item.added_at)
        .or(idle_since)
        .or_else(|| live.map(|watch| watch.created_at))
        .unwrap_or(now);
    let expect_end = item
        .and_then(|item| item.expect_s)
        .map(|seconds| started_at.plus_secs(seconds));
    let label = item
        .map(|item| item.label.as_str())
        .unwrap_or(if active { "Waiting" } else { "Idle" });
    let mut data = json!({"label": truncate(label, 40), "startedAt": started_at});
    if let Some(end) = expect_end {
        data["expectEndAt"] = json!(end);
    }
    if let Some(next) = items.next() {
        data["next"] = json!(truncate(&next.label, 40));
    }
    if let Some(until) = active_until.filter(|_| active) {
        data["activeUntil"] = json!(until);
    }
    let short = match expect_end.filter(|end| *end > now) {
        Some(end) => {
            let minutes = (end.secs_since(now) as u64).div_ceil(60);
            let suffix = format!(" ~{minutes}m");
            truncate(label, 40 - suffix.len()) + &suffix
        }
        None => truncate(label, 40),
    };
    let body = json!({
        "kind": "waiting",
        "source": "vigil",
        "title": if active { "Running now" } else { "Idle" },
        "short": short,
        "placement": {"bar": true, "inbox": true, "order": 30},
        "data": data,
    });
    (body, idle_since)
}

fn warn(message: &str) {
    eprintln!("vigil: T3 waiting panel: {message}");
}

fn panel_endpoint(origin: &str, thread: &str) -> Option<reqwest::Url> {
    let mut url = reqwest::Url::parse(origin).ok()?;
    let host = url.host_str()?;
    let loopback = host == "localhost"
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback());
    if !loopback
        || url.scheme() != "http"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    url.path_segments_mut()
        .ok()?
        .extend(["api", "threads", thread, "panels", "vigil"]);
    Some(url)
}

fn truncate(text: &str, limit: usize) -> String {
    if text.encode_utf16().count() <= limit {
        return text.to_owned();
    }
    let mut remaining = limit - 1;
    let mut shortened: String = text
        .chars()
        .take_while(|ch| {
            if let Some(left) = remaining.checked_sub(ch.len_utf16()) {
                remaining = left;
                true
            } else {
                false
            }
        })
        .collect();
    shortened.push('…');
    shortened
}

async fn acquire(path: &Path) -> io::Result<File> {
    let lock = OpenOptions::new().write(true).create(true).truncate(false).open(path)?;
    tokio::time::timeout(MAX_WAIT, async {
        loop {
            match lock.try_lock() {
                Ok(()) => return Ok(lock),
                Err(TryLockError::Error(error)) => return Err(error),
                Err(TryLockError::WouldBlock) => tokio::time::sleep(Duration::from_millis(25)).await,
            }
        }
    })
    .await?
}

fn checkpoint(path: &Path, state: &PublisherState) -> Result<(), &'static str> {
    crate::store::write_atomic(path, state).map_err(|_| "could not save publisher state")
}

fn write_page(directory: &Path, board: &Board) -> io::Result<PathBuf> {
    let mut page = tempfile::Builder::new()
        .prefix("waiting-")
        .suffix(".html")
        .tempfile_in(directory)?;
    let html = crate::board_html::render(board);
    if html.len() > 2 * 1024 * 1024 {
        return Err(io::Error::other("HTML exceeds 2 MiB"));
    }
    page.write_all(html.as_bytes())?;
    // T3 pins the inode at PUT time. Keep each generation immutable.
    let (_, path) = page.keep()?;
    Ok(path)
}
