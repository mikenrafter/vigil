//! stdio MCP front: the five watch tools, the hold tools (`hold`, `hold_add`,
//! `hold_done`) and the advisory tools over `Vigil`.

use std::borrow::Cow;
use std::sync::Arc;

use rmcp::{
    ErrorData, RoleServer, ServerHandler, ServiceExt,
    service::RequestContext,
    handler::server::{router::tool::ToolRouter, wrapper::Parameters},
    model::{
        CallToolResult, ContentBlock, MetaObject, ProgressNotificationParam, ProtocolVersion,
        ServerCapabilities, ServerConfig,
    },
    schemars, tool, tool_handler, tool_router,
    transport::stdio,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::engine::Vigil;
use crate::error::VigilError;
use crate::keepalive::{KeepaliveRequest, ProgressSink, ProgressUpdate};
use crate::watch::{CreateRequest, WatchId};

/// Server `instructions`: under 512 characters with the default summary
/// phrase; says to create a watch, then call `keepalive` repeatedly, and (V20)
/// to stop calling when `next` is not exactly "call keepalive again" ("act on
/// events" means act on them; the ended text means create a new watch only if
/// still needed). `summary` is what to post when going cold
/// (`Config::cold_summary`, `VIGIL_COLD_SUMMARY`); with the default, the
/// short form "compact the session with a summary" is used here and `cold` gives the rest.
pub fn server_instructions(summary: &str) -> String {
    let summary = if summary == crate::config::DEFAULT_COLD_SUMMARY { "compact the session with a summary" } else { summary };
    format!(
        "vigil keeps your turn open while a cheap judge watches things. watch_create says what to watch; then call \
         keepalive again and again. A main session with background shells runs \
         `vigil keepalive <id> --orchestrator` in the background instead. Read `next`: while it is exactly \"call keepalive \
         again\", call it again; otherwise stop (\"act on events\": act on them; \"watch ended; create a new watch if still \
         needed\"). Results carry `advice`. When done, call `cold`, {summary}, end the turn."
    )
}

/// Serve on stdin/stdout until the client disconnects.
pub async fn serve_stdio(vigil: Arc<Vigil>) -> anyhow::Result<()> {
    let service = VigilServer::new(vigil).serve(stdio()).await?;
    service.waiting().await?;
    Ok(())
}

/// `watch_create` arguments: the spec's watch object. Nested parts stay loose
/// here and are checked by `CreateRequest`, so a bad one is a tool error with
/// vigil's own message, not a protocol error.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CreateArgs {
    /// Optional stable id, `[A-Za-z0-9_-]{1,64}`; generated when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// What the judge should look for (at most 1024 bytes).
    #[serde(default)]
    pub prompt: String,
    /// Inputs: {kind: file|glob|cmd|url|port|process, ...} (at most 16). The
    /// work kinds {kind: qex, job}, {kind: qex_idle, dir}, {kind: path_exists,
    /// path} and {kind: until, at} each end by themselves, so `condition` and
    /// `hold` take them without a `want`; `hold` takes only these (and a
    /// process with want = exited). A slice-log item, `log:PATH?KEY=VALUE`, is
    /// a `for` spec of `hold` and `hold_add`, not an input kind.
    /// Typed as objects so clients do not send each input as a JSON string.
    #[schemars(with = "Vec<serde_json::Map<String, Value>>")]
    pub inputs: Vec<Value>,
    /// Seconds between ticks, clamped to 1..=3600 (default 20).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval_s: Option<u64>,
    /// Seconds until the watch expires, 1..=604800 (default 3600).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deadline_s: Option<u64>,
    /// "judge", "change", "condition" or "hold" (fires when every input, all
    /// work, has ended; no judge fields, no stall_s; deadline defaults to
    /// 604800 and orchestrator to true). The `hold` tool is the easy way.
    pub fire: String,
    /// How long the job should take, in seconds (at least 1). vigil raises one
    /// `attention` event when the watch has run 1.5x this long (or 9 minutes
    /// over, whichever comes first).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expect_s: Option<u64>,
    /// Seconds the inputs may stay unchanged while a `process` input still
    /// runs (at least 1) before vigil raises one `attention` event.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stall_s: Option<u64>,
    /// True when keepalive calls for this watch are the main orchestrator
    /// session's (the same as passing `orchestrator: true` to keepalive).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub orchestrator: Option<bool>,
    /// The token an orchestrator challenge gave; only with orchestrator: true.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirm: Option<String>,
    /// fire = judge: questions for the judge (a Jev-style typed-decision
    /// endpoint, VIGIL_JUDGE_URL) keyed by id, types noul, choice, score.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<serde_json::Map<String, Value>>")]
    pub judge_questions: Option<Value>,
    /// fire = judge: {question, noul_gte | choice_in | score_gte, min_confidence?}.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<serde_json::Map<String, Value>>")]
    pub judge_rule: Option<Value>,
}

/// `hold` arguments (SPEC "Holds", H11).
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct HoldArgs {
    /// Opaque metadata, stored verbatim on each item. Use paths for briefs, never brief text or secrets.
    #[serde(default)]
    pub meta: std::collections::BTreeMap<String, String>,
    /// Optional stable id, `[A-Za-z0-9_-]{1,64}`; generated when absent.
    pub id: Option<String>,
    /// Work to wait on, one item each: `qex:JOB`, `pid:N`, `file:PATH` (ends
    /// when it exists), `log:PATH?KEY=VALUE` (a matching new JSON line),
    /// `until:RFC3339`, `idle:DIR` (no qex job at or under
    /// DIR is running; needs qex), or `none` (a delegated run with no pid or
    /// file to watch, such as a T3 Code delegate task: needs `label`, ended by
    /// `hold_done`). `qex:` and `idle:` need qex on PATH. Omit for a bare hold
    /// that lives until cancelled.
    #[serde(default, rename = "for")]
    #[schemars(rename = "for")]
    pub work: Vec<String>,
    /// Name of the item (with one `for` only; default: its spec). Unique per hold.
    pub label: Option<String>,
    /// Also wait for every qex job at or under the server's working directory.
    #[serde(default)]
    pub until_idle: bool,
    /// Seconds until the hold expires, 1..=604800 (default 604800).
    pub deadline_s: Option<u64>,
    /// Expected seconds: quiet overdue note after 1.5x (capped at +9m), interrupt at 2x.
    pub expect_s: Option<u64>,
    /// Whether keepalive calls for this hold are the main session's (default true).
    pub orchestrator: Option<bool>,
    /// The token an orchestrator challenge gave; only with orchestrator: true.
    pub confirm: Option<String>,
    /// Count each initial item as a working or reviewing Claude run; omit for uncounted work.
    pub cap: Option<crate::cap::CapClass>,
}

/// `hold_add` arguments (W42-H2): one item per call.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct HoldAddArgs {
    /// Opaque metadata, stored verbatim on each item. Use paths for briefs, never brief text or secrets.
    #[serde(default)]
    pub meta: std::collections::BTreeMap<String, String>,
    /// The live hold to add to.
    pub watch_id: String,
    /// The work: `qex:JOB`, `pid:N`, `file:PATH`, `log:PATH?KEY=VALUE`,
    /// `until:RFC3339`, `idle:DIR`
    /// (the qex kinds need qex on PATH), or `none` (a delegated run with no
    /// pid or file to watch: needs `label`, ended by `hold_done`).
    #[serde(rename = "for")]
    #[schemars(rename = "for")]
    pub work: String,
    /// Expected seconds: quiet overdue note after 1.5x (capped at +9m), interrupt at 2x.
    pub expect_s: Option<u64>,
    /// Name of the item (default: its spec). Unique per hold.
    pub label: Option<String>,
    /// Count this item as a working or reviewing Claude run; omit for uncounted work.
    pub cap: Option<crate::cap::CapClass>,
}

/// `hold_done` arguments (W42-H5, D7).
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct HoldDoneArgs {
    /// The live hold.
    pub watch_id: String,
    /// The `none` item that has finished.
    pub label: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct KeepaliveArgs {
    /// Cover every hold this session owns, including holds created while waiting.
    /// Requires session attribution; mutually exclusive with watch_id.
    #[serde(default)]
    pub session: bool,
    /// Plain action/advice lines instead of JSON; JSON remains the default.
    #[serde(default)]
    pub brief: bool,
    /// Watch to cover; without it, the watches this server created.
    pub watch_id: Option<String>,
    /// Leave this out: vigil chooses how long the call blocks. Only to force a
    /// shorter wait (30 or more).
    pub max_s: Option<u64>,
    /// True only for the main orchestrator session; a subagent never sets it.
    pub orchestrator: Option<bool>,
    /// The token an orchestrator challenge gave; only with orchestrator: true.
    pub confirm: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct AdvisoryIdArgs {
    /// The advisory's id, e.g. `boat-budget`.
    pub id: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct NoticeAddArgs {
    /// Stable id, `[A-Za-z0-9_-]{1,64}`.
    pub id: String,
    /// The announcement (1..=2000 bytes).
    pub message: String,
    /// RFC 3339 instant after which it is never shown.
    #[serde(default)]
    pub expires_at: Option<String>,
    /// Absolute directories: only sessions under one of them get the notice.
    #[serde(default)]
    pub scope: Vec<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct NoticesArgs {
    /// Session id to deliver for; default: this server's agent session.
    #[serde(default)]
    pub session: Option<String>,
    /// Directory deciding which scoped notices apply; default: the server's cwd.
    #[serde(default)]
    pub cwd: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct AdvisorySetArgs {
    /// The advisory's id, e.g. `boat-budget`.
    pub id: String,
    /// Names and new values: a parameter by name (`{"threshold": 15}`), or
    /// `cache_s`, `condition`, `message_when_true`, `message_when_false`.
    #[schemars(with = "serde_json::Map<String, Value>")]
    pub settings: serde_json::Map<String, Value>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct AdvisoryAddArgs {
    /// New advisory id, `[A-Za-z0-9_-]{1,64}`.
    pub id: String,
    /// The advisory: {probe: {kind: cmd|url|file, ...}, extract: {name?, json?, of?, scale?, regex?},
    /// params?: {name: number}, condition: "<name> <op> <name or number>", message_when_true,
    /// message_when_false (use {name} for the value and params), cache_s?}.
    #[schemars(with = "serde_json::Map<String, Value>")]
    pub spec: Value,
    /// Replace an advisory that already has this id.
    #[serde(default)]
    pub replace: bool,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct RemindAddArgs {
    pub id: String,
    /// {scope: absolute directory prefixes, days: [wed,thu,fri], window?, tz?,
    /// probe?: argv array, condition?, extract?, message, period?: week|day, cache_s?, timeout_s?}.
    #[schemars(with = "serde_json::Map<String, Value>")]
    pub spec: Value,
}
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct RemindSnoozeArgs { pub id: String, pub duration: String }

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ColdArgs {
    /// Watches or holds to cancel; without it, the watches this server created.
    pub watch_ids: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct WatchIdArgs {
    pub watch_id: String,
}

/// V18: forwards each tick as a progress notification. `progress` is the
/// call-local counter; the watch and its tick ride in the message.
struct ChannelProgress(mpsc::UnboundedSender<ProgressUpdate>);

impl ProgressSink for ChannelProgress {
    fn progress(&self, update: &ProgressUpdate) {
        let _ = self.0.send(update.clone());
    }
}

/// How long queued progress may still be flushed once the engine has
/// returned, and only as far as the call's own `max_s` allows.
const PROGRESS_FLUSH: std::time::Duration = std::time::Duration::from_millis(250);

/// Run a keepalive call, handing each progress update to `notify`, and stop
/// when `cancel` completes (`Ok(None)`, C2). Progress is best effort (C11): a
/// notification that cannot be delivered never holds up the result. When the
/// engine returns, forwarding is dropped after a short flush of what is
/// already queued, which never reaches past the call's `max_s`.
async fn run_keepalive<N, F>(
    vigil: &Vigil,
    request: KeepaliveRequest,
    cancel: impl std::future::Future<Output = ()>,
    mut notify: N,
) -> Result<Option<crate::envelope::Envelope>, VigilError>
where
    N: FnMut(ProgressUpdate) -> F,
    F: std::future::Future<Output = ()>,
{
    let started = tokio::time::Instant::now();
    let (sender, mut updates) = mpsc::unbounded_channel::<ProgressUpdate>();
    let mut cancel = std::pin::pin!(cancel);
    let outcome = {
        let sink = ChannelProgress(sender);
        let run = vigil.keepalive_uncommitted(request, &sink, &mut cancel);
        let forward = async {
            while let Some(update) = updates.recv().await {
                notify(update).await;
            }
            std::future::pending::<()>().await;
        };
        tokio::select! {
            biased;
            outcome = run => outcome,
            () = forward => unreachable!("the forwarder never completes"),
        }
    };
    // The sender went with `run`; what is queued can still be sent, briefly. A20: the
    // bound is the window the call really used (the envelope's `max_s`), not
    // the 270 s ceiling of an explicit request.
    let window_s = outcome.as_ref().ok().and_then(|done| done.as_ref()).and_then(|(envelope, _)| envelope.max_s).unwrap_or(0);
    let call_end = started + std::time::Duration::from_secs(window_s);
    let flush = PROGRESS_FLUSH.min(call_end.saturating_duration_since(tokio::time::Instant::now()));
    // C2: the results count as returned only once the flush is over and no
    // cancel has arrived; a cancel during the flush makes the transport
    // discard the response, so the results must stay for the next call.
    let done = outcome?;
    let cancelled_in_flush = tokio::select! {
        biased;
        () = &mut cancel, if done.is_some() => true,
        _ = tokio::time::timeout(flush, async {
            while let Some(update) = updates.recv().await {
                notify(update).await;
            }
        }) => false,
    };
    let Some((envelope, delivery)) = done else { return Ok(None) };
    let cancelled = cancelled_in_flush
        || tokio::select! {
            biased;
            () = &mut cancel => true,
            () = std::future::ready(()) => false,
        };
    if cancelled {
        return Ok(None);
    }
    vigil.commit_delivery(delivery);
    Ok(Some(envelope))
}

fn cancelled_result() -> CallToolResult {
    text_result(true, "cancelled".to_string())
}

#[derive(Clone)]
pub struct VigilServer {
    vigil: Arc<Vigil>,
    tool_router: ToolRouter<Self>,
}

/// Claude Code defers MCP tools unless they say otherwise; the agent must
/// always see `keepalive`.
fn always_load() -> MetaObject {
    let mut meta = MetaObject::new();
    meta.0.insert("anthropic/alwaysLoad".into(), Value::Bool(true));
    meta
}

fn text_result(failed: bool, text: String) -> CallToolResult {
    let content = vec![ContentBlock::text(text)];
    if failed { CallToolResult::error(content) } else { CallToolResult::success(content) }
}

/// A JSON text block for success; `isError` with the message for a failure.
fn reply<T: Serialize>(outcome: Result<T, VigilError>) -> CallToolResult {
    match outcome {
        Ok(value) => match serde_json::to_string(&value) {
            Ok(text) => text_result(false, text),
            Err(error) => text_result(true, format!("cannot encode the result: {error}")),
        },
        Err(VigilError::NothingToCover) => {
            text_result(true, "no watches to cover: pass watch_id, or call watch_create first".to_string())
        }
        Err(error) => text_result(true, error.to_string()),
    }
}

/// Advisory results: the JSON value, or `isError` with the message.
fn advisory_reply(outcome: Result<Value, crate::advisory::AdvisoryError>) -> CallToolResult {
    reply(outcome.map_err(VigilError::from))
}

/// `{"threshold": 15, "condition": "pct < threshold"}` -> `["condition=pct < threshold", "threshold=15"]`.
fn assignments_of(settings: &serde_json::Map<String, Value>) -> Result<Vec<String>, crate::advisory::AdvisoryError> {
    settings
        .iter()
        .map(|(name, value)| match value {
            Value::Number(number) => Ok(format!("{name}={number}")),
            Value::String(text) => Ok(format!("{name}={text}")),
            other => Err(crate::advisory::AdvisoryError::invalid(&format!("settings.{name}"), format!("must be a number or a string, got {other}"))),
        })
        .collect()
}

fn parse_id(raw: &str) -> Result<WatchId, VigilError> {
    Ok(WatchId::parse(raw)?)
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct QuizArgs { pub quiz_id: String }

/// Grades stay loose so a wrong shape gets an explanation, not a protocol error.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct QuizSubmitArgs {
    pub quiz_id: String,
    #[serde(default)]
    pub scores: Value,
    #[serde(default)]
    pub misses: Value,
}

#[tool_router]
impl VigilServer {
    pub fn new(vigil: Arc<Vigil>) -> VigilServer {
        VigilServer { vigil, tool_router: Self::tool_router() }
    }

    #[tool(description = "Run a vigil check by id.", input_schema = std::sync::Arc::new(serde_json::json!({
        "type":"object", "properties":{"quiz_id":{"type":"string"}}, "required":["quiz_id"]
    }).as_object().expect("quiz input schema").clone()))]
    async fn quiz(&self, Parameters(args): Parameters<QuizArgs>) -> Result<CallToolResult, ErrorData> {
        let root = self.vigil.store.root().to_owned();
        let id = args.quiz_id;
        let text = tokio::task::spawn_blocking(move || crate::quiz::start(&root, &id)).await
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        Ok(text_result(false, text))
    }

    // The main model lists this tool too, so its schema names no recall fields
    // [quiz_submit_tool_description_and_shape_are_opaque].
    #[tool(description = "Record a vigil check result by id.", input_schema = std::sync::Arc::new(serde_json::json!({
        "type":"object", "properties":{
            "quiz_id":{"type":"string"}, "scores":{"type":"object"},
            "misses":{"type":"array", "items":{"type":"object"}}
        }, "required":["quiz_id", "scores", "misses"]
    }).as_object().expect("quiz submit input schema").clone()))]
    async fn quiz_submit(&self, Parameters(args): Parameters<QuizSubmitArgs>) -> Result<CallToolResult, ErrorData> {
        let root = self.vigil.store.root().to_owned();
        let text = tokio::task::spawn_blocking(move || crate::quiz::submit(&root, &args.quiz_id, &args.scores, &args.misses)).await
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        Ok(text_result(false, text))
    }

    #[tool(description = "Create a watch: inputs to sense, an interval, a deadline, and a fire rule (judge, change, condition or hold). Only fire = judge needs the judge, a Jev-style typed-decision endpoint at VIGIL_JUDGE_URL; create fails if it is unreachable. No tick runs until keepalive.")]
    async fn watch_create(&self, Parameters(args): Parameters<CreateArgs>, ctx: RequestContext<RoleServer>) -> Result<CallToolResult, ErrorData> {
        let request = serde_json::to_value(&args)
            .and_then(serde_json::from_value::<CreateRequest>)
            .map_err(|error| format!("invalid watch: {error}"));
        Ok(match request {
            // C2: a cancelled create stops reading its baseline.
            Ok(request) => tokio::select! {
                biased;
                () = ctx.ct.cancelled() => cancelled_result(),
                created = self.vigil.create(request) => reply(created),
            },
            Err(message) => text_result(true, message),
        })
    }

    #[tool(description = "Going cold (your work is done): cancels the named watch_ids (an empty list cancels nothing), or with watch_ids omitted the watches this server created, and returns what to do next (compact the session with a summary, end your turn) plus the ids still pending.")]
    async fn cold(&self, Parameters(args): Parameters<ColdArgs>) -> Result<CallToolResult, ErrorData> {
        let ids = match args.watch_ids {
            Some(ids) => ids.iter().map(|raw| parse_id(raw)).collect::<Result<Vec<_>, _>>().map(Some),
            _ => Ok(None),
        };
        Ok(match ids {
            Ok(ids) => match self.vigil.cold(ids).await {
                Ok(report) => {
                    let is_error = !report.errors.is_empty();
                    let mut result = reply(Ok(report));
                    result.is_error = Some(is_error);
                    result
                }
                Err(error) => reply::<()>(Err(error)),
            },
            Err(error) => reply::<()>(Err(error)),
        })
    }

    #[tool(description = "Hold the session in cache by watching the work itself, one item per spec: qex jobs, pids, marker files, matching new JSON lines, times, a qex queue (the qex kinds need qex on PATH), or none for a delegated run with no pid or file to watch, such as a T3 Code delegate task (for: [\"qex:ID\", \"pid:N\", \"file:PATH\", \"log:PATH?KEY=VALUE\", \"until:RFC3339\", \"idle:DIR\", \"none\"]). Each item that ends raises \"item ended: LABEL: WHY\"; when all have ended keepalive returns \"hold released: ...\". With no work it lives until cancelled. Then call keepalive.")]
    async fn hold(&self, Parameters(args): Parameters<HoldArgs>, ctx: RequestContext<RoleServer>) -> Result<CallToolResult, ErrorData> {
        let request = crate::hold::HoldRequest {
            meta: args.meta,
            id: args.id,
            work: args.work,
            until_idle: args.until_idle,
            deadline_s: args.deadline_s,
            expect_s: args.expect_s,
            orchestrator: args.orchestrator,
            label: args.label,
            cap: args.cap,
            confirm: args.confirm,
        };
        Ok(tokio::select! {
            biased;
            () = ctx.ct.cancelled() => cancelled_result(),
            created = self.vigil.hold(request) => reply(created),
        })
    }

    #[tool(description = "Add one item of work to a live hold (for: one spec, or \"none\" with a label for a delegated run with no pid or file to watch). The same keepalive on the hold covers it; it raises \"item ended\" when it ends and \"item overdue\" past 1.5x expect_s.")]
    async fn hold_add(&self, Parameters(args): Parameters<HoldAddArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(match parse_id(&args.watch_id) {
            // ↳ CLAIM(dispatch-transport-parity)
            // tq-mutant M-192 drop-effect assumes=A-92 killed-by=dispatch_reserve_keeps_quota_visible_and_flags_nonfitting_cli_and_mcp_runs
            // | Ok(id) => reply(self.vigil.hold_add(&id, crate::hold::HoldItemRequest { work: args.work, expect_s: args.expect_s, label: args.label, cap: args.cap, meta: args.meta }).await.map(|report| crate::hold::ItemReport { advice: None, ..report })),
            Ok(id) => reply(self.vigil.hold_add(&id, crate::hold::HoldItemRequest { work: args.work, expect_s: args.expect_s, label: args.label, cap: args.cap, meta: args.meta }).await),
            Err(error) => reply::<()>(Err(error)),
        })
    }

    #[tool(description = "End the none item `label` of a live hold. Completion queues a durable note for the next return without waking keepalive.")]
    async fn hold_done(&self, Parameters(args): Parameters<HoldDoneArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(match parse_id(&args.watch_id) {
            Ok(id) => reply(self.vigil.hold_done(&id, &args.label).await),
            Err(error) => reply::<()>(Err(error)),
        })
    }

    #[tool(
        description = "Block while watches tick (leave max_s out). Use session: true for all owned holds, brief: true for plain action/advice lines. Quiet completion notes wait for the next return. Pass orchestrator: true only from the main session. Call again while next is \"call keepalive again\".",
        meta = always_load()
    )]
    async fn keepalive(
        &self,
        Parameters(args): Parameters<KeepaliveArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let watch_id = match args.watch_id.as_deref().map(parse_id).transpose() {
            Ok(id) => id,
            Err(error) => return Ok(reply::<()>(Err(error))),
        };
        let request = KeepaliveRequest { watch_id, max_s: args.max_s, orchestrator: args.orchestrator, confirm: args.confirm, session: args.session };
        let token = ctx.meta.get_progress_token();
        let outcome = run_keepalive(&self.vigil, request, ctx.ct.cancelled(), |update| {
            let peer = ctx.peer.clone();
            let token = token.clone();
            async move {
                if let Some(token) = token {
                    let notice = ProgressNotificationParam::new(token, update.progress as f64)
                        .with_message(format!("{} tick {}", update.watch_id, update.tick));
                    let _ = peer.notify_progress(notice).await;
                }
            }
        })
        .await;
        Ok(match outcome {
            Ok(None) => cancelled_result(),
            Ok(Some(envelope)) if args.brief => text_result(false, envelope.brief()),
            Ok(Some(envelope)) => reply(Ok(envelope)),
            Err(error) => reply::<()>(Err(error)),
        })
    }

    #[tool(description = "Create a pipeline record for red, green and reviewer roles.")]
    async fn pipeline_create(&self, Parameters(args): Parameters<crate::pipeline::PipelineCreateRequest>) -> Result<CallToolResult, ErrorData> {
        Ok(reply(self.vigil.pipeline_create(args)))
    }

    #[tool(description = "Wait until a pipeline role can act or its cache window ends.")]
    async fn wait_turn(
        &self,
        Parameters(args): Parameters<crate::pipeline::WaitTurnRequest>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let outcome = tokio::select! {
            biased;
            () = ctx.ct.cancelled() => return Ok(cancelled_result()),
            outcome = self.vigil.wait_turn_uncommitted(args) => outcome,
        };
        if ctx.ct.is_cancelled() {
            return Ok(cancelled_result());
        }
        Ok(match outcome {
            Ok((value, delivery)) => {
                let response = reply(Ok(value));
                match delivery.filter(|_| response.is_error != Some(true)).map(|claim| claim.commit()).transpose() {
                    Ok(_) => response,
                    Err(error) => reply::<()>(Err(error)),
                }
            }
            Err(error) => reply::<()>(Err(error)),
        })
    }

    #[tool(description = "Append one pipeline event to the slice log.")]
    async fn pipeline_event(&self, Parameters(args): Parameters<crate::pipeline::PipelineEventRequest>) -> Result<CallToolResult, ErrorData> {
        Ok(reply(self.vigil.pipeline_event(args)))
    }

    #[tool(description = "Close an open pipeline.")]
    async fn pipeline_done(&self, Parameters(args): Parameters<crate::pipeline::PipelineRequest>) -> Result<CallToolResult, ErrorData> {
        Ok(reply(self.vigil.pipeline_done(args)))
    }

    #[tool(description = "Show pipeline role status and alarms.")]
    async fn pipeline_status(&self, Parameters(args): Parameters<crate::pipeline::PipelineRequest>) -> Result<CallToolResult, ErrorData> {
        Ok(reply(self.vigil.pipeline_status(args)))
    }

    #[tool(description = "The current advice: operator rules for agents, each with an id and a message to follow. Same list every keepalive result carries.")]
    async fn advice(&self) -> Result<CallToolResult, ErrorData> {
        Ok(advisory_reply(self.vigil.advice_report().await))
    }

    #[tool(description = "List configured project reminders; only deliver inside vigil calls, never wake a session.")]
    async fn remind_list(&self) -> Result<CallToolResult, ErrorData> {
        Ok(reminder_reply(self.vigil.remind_list()))
    }
    #[tool(description = "Add a project reminder with absolute scope prefixes, weekdays, optional local window and IANA tz, optional cached command probe, message and day/week period. Probe exits 0 due, 1 not due, others unavailable.")]
    async fn remind_add(&self, Parameters(args): Parameters<RemindAddArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(reminder_reply(self.vigil.remind_add(&args.id, args.spec)))
    }
    #[tool(description = "Show a reminder's spec and current evaluation from the MCP server startup cwd.")]
    async fn remind_show(&self, Parameters(args): Parameters<AdvisoryIdArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(reminder_reply(self.vigil.remind_show(&args.id).await))
    }
    #[tool(description = "Suppress a reminder for the rest of its local day or Monday-based week, across sessions.")]
    async fn remind_done(&self, Parameters(args): Parameters<AdvisoryIdArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(reminder_reply(self.vigil.remind_done(&args.id)))
    }
    #[tool(description = "Snooze a reminder for a duration such as 30m, 2h or 1d, at most 7d.")]
    async fn remind_snooze(&self, Parameters(args): Parameters<RemindSnoozeArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(reminder_reply(self.vigil.remind_snooze(&args.id, &args.duration)))
    }
    #[tool(description = "Remove a project reminder.")]
    async fn remind_rm(&self, Parameters(args): Parameters<AdvisoryIdArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(reminder_reply(self.vigil.remind_rm(&args.id)))
    }

    #[tool(description = "The notices this agent session has not seen yet (one-time announcements), recorded as delivered. Every keepalive result also carries newly delivered `notices`; each notice reaches a session once across both.")]
    async fn notices(&self, Parameters(args): Parameters<NoticesArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(notice_reply(self.vigil.claim_notices(args.session.as_deref(), args.cwd.as_deref().map(std::path::Path::new))
            .and_then(|claim| serde_json::to_value(claim.keep()).map_err(|e| crate::notice::NoticeError::State(e.to_string())))))
    }
    #[tool(description = "Add a notice: text delivered once per session, with an optional expiry (RFC 3339) and absolute directory scopes.")]
    async fn notice_add(&self, Parameters(args): Parameters<NoticeAddArgs>) -> Result<CallToolResult, ErrorData> {
        let expires_at = match args.expires_at.as_deref().map(chrono::DateTime::parse_from_rfc3339).transpose() {
            Ok(at) => at.map(|at| crate::clock::Timestamp(at.with_timezone(&chrono::Utc))),
            Err(error) => return Ok(text_result(true, format!("expires_at is not RFC 3339: {error}"))),
        };
        let request = crate::notice::NoticeRequest { id: args.id, message: args.message, expires_at, scope: args.scope.into_iter().map(Into::into).collect() };
        Ok(notice_reply(self.vigil.notice_add(request).and_then(|n| serde_json::to_value(n).map_err(|e| crate::notice::NoticeError::State(e.to_string())))))
    }
    #[tool(description = "List notices, oldest first, each with `expired`.")]
    async fn notice_list(&self) -> Result<CallToolResult, ErrorData> {
        Ok(notice_reply(self.vigil.notice_list()))
    }
    #[tool(description = "Remove a notice.")]
    async fn notice_rm(&self, Parameters(args): Parameters<AdvisoryIdArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(notice_reply(self.vigil.notice_rm(&args.id)))
    }

    #[tool(description = "List advisories: id, status, parameters (e.g. threshold), condition and cache time.")]
    async fn advisory_list(&self) -> Result<CallToolResult, ErrorData> {
        Ok(advisory_reply(self.vigil.advisory_list()))
    }

    #[tool(description = "One advisory: its full spec and its current evaluation.")]
    async fn advisory_show(&self, Parameters(args): Parameters<AdvisoryIdArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(advisory_reply(self.vigil.advisory_show(&args.id).await))
    }

    #[tool(description = "Add an advisory (a probe command, how to extract a number, params, a condition and two messages). Unknown or malformed fields are errors.")]
    async fn advisory_add(&self, Parameters(args): Parameters<AdvisoryAddArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(advisory_reply(self.vigil.advisory_add(&args.id, args.spec, args.replace)))
    }

    #[tool(description = "Change an advisory at runtime, e.g. id boat-budget, settings {\"threshold\": 15}. Applies at once. Unknown parameters and bad values are errors and change nothing.")]
    async fn advisory_set(&self, Parameters(args): Parameters<AdvisorySetArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(advisory_reply(assignments_of(&args.settings).and_then(|assignments| self.vigil.advisory_set(&args.id, &assignments))))
    }

    #[tool(description = "Remove an advisory.")]
    async fn advisory_rm(&self, Parameters(args): Parameters<AdvisoryIdArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(advisory_reply(self.vigil.advisory_remove(&args.id)))
    }

    #[tool(description = "Non-blocking: the current envelope of one watch, plus judge reachability. Does not tick.")]
    async fn watch_status(&self, Parameters(args): Parameters<WatchIdArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(match parse_id(&args.watch_id) {
            Ok(id) => reply(self.vigil.status(&id).await),
            Err(error) => reply::<()>(Err(error)),
        })
    }

    #[tool(description = "List every watch (any session) with status, tick and deadline.")]
    async fn watch_list(&self) -> Result<CallToolResult, ErrorData> {
        Ok(reply(self.vigil.list().await))
    }

    #[tool(description = "Cancel a pending watch. A watch that already finished returns its stored result unchanged.")]
    async fn watch_cancel(&self, Parameters(args): Parameters<WatchIdArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(match parse_id(&args.watch_id) {
            Ok(id) => reply(self.vigil.cancel(&id).await),
            Err(error) => reply::<()>(Err(error)),
        })
    }
}

#[tool_handler]
impl ServerHandler for VigilServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_instructions(server_instructions(&self.vigil.config.cold_summary))
            .with_protocol_version(ProtocolVersion::V_2025_11_25)
    }

    // Claude Code does not register a server that negotiates 2026-07-28
    // (docs/findings.md section 2), so never offer it.
    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(ProtocolVersion::known_up_to(&ProtocolVersion::V_2025_11_25))
    }
}

fn notice_reply(result: crate::notice::Result<Value>) -> CallToolResult {
    match result { Ok(value) => text_result(false, value.to_string()), Err(error) => text_result(true, error.to_string()) }
}

fn reminder_reply(result: crate::reminder::Result<Value>) -> CallToolResult {
    match result { Ok(value) => text_result(false, value.to_string()), Err(error) => text_result(true, error.to_string()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instructions_fit_codex_and_teach_the_loop_and_every_stop_condition() {
        // why: SPEC "Packaging": instructions under 512 characters (Codex
        //      reads the first 512) and must say: create a watch, then call
        //      keepalive repeatedly. V20 (S20): the old text said "until act on
        //      events", so an expired or cancelled watch would loop forever.
        //      The text must name the continue value verbatim and tell the
        //      agent to stop when `next` is anything else, and mention both
        //      other values. The e2e test checks the same text over the wire.
        // proves: CLAIM(instructions)
        let text = server_instructions(crate::config::DEFAULT_COLD_SUMMARY);
        assert!(text.chars().count() < 512, "{} chars", text.chars().count());
        for needle in ["watch_create", "keepalive", "call keepalive again", "act on events", "watch ended", "compact the session with a summary"] {
            assert!(text.contains(needle), "instructions must mention {needle:?}: {text}");
        }
        assert!(text.to_lowercase().contains("stop"), "must say when to stop: {text}");
        assert!(!text.contains("BabelTele"), "the shipped text names no private format: {text}");
    }

    #[test]
    fn vigil_cold_summary_replaces_the_summary_phrase_in_the_instructions() {
        // why: VIGIL_COLD_SUMMARY lets an operator name their own summary
        //      format; the instructions must carry it in place of the
        //      default and still fit in 512 characters for a short phrase.
        // proves: CLAIM(cold-summary)
        let text = server_instructions("post an inline BabelTele summary");
        assert!(text.contains("call `cold`, post an inline BabelTele summary, end the turn."), "{text}");
        assert!(!text.contains("compact the session with a summary"), "{text}");
        assert!(text.chars().count() < 512, "{} chars", text.chars().count());
    }

    #[tokio::test(start_paused = true)]
    async fn progress_that_never_delivers_cannot_delay_the_result_past_max_s() {
        // why: code review C11: the handler joined the engine call with the
        //      progress forwarder, and `notify_progress` awaits transport
        //      completion, so a stalled client (backpressure) held the result
        //      past max_s. Progress is best effort: when the engine returns,
        //      forwarding is stopped and dropped. The notifier here never
        //      completes; a quiet watch ticks at 0 s and 20 s, so progress is
        //      produced and blocks. The call must still return at exactly 30 s
        //      (virtual time; the outer 60 s timeout only turns a regression
        //      into a failure instead of a hang).
        // proves: CLAIM(call-budget)
        use crate::testing::*;
        let env = Env::with_clock(std::sync::Arc::new(TokioClock::new(spec_instant())));
        let path = env.input_path("w.log");
        write_file(&path, "old\n");
        env.vigil.create(change_request("w", &path, 20)).await.unwrap();
        let started = tokio::time::Instant::now();
        let call = run_keepalive(&env.vigil, KeepaliveRequest { watch_id: None, max_s: Some(30), orchestrator: None, confirm: None, session: false }, std::future::pending::<()>(), |_update| std::future::pending::<()>());
        let envelope = tokio::time::timeout(std::time::Duration::from_secs(60), call)
            .await
            .expect("the result was held back by a progress notification that never completes")
            .unwrap()
            .expect("not cancelled");
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(30));
        assert_eq!(envelope.status, crate::watch::WatchStatus::Pending);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_during_the_progress_flush_keeps_the_result_for_the_next_call() {
        // why: code review C2 (still open after round 1): terminal ids were
        //      marked returned when the engine finished, before the progress
        //      flush. A cancel arriving during the flush makes the transport
        //      discard the response, and the following no-id keepalive then
        //      found nothing to cover. The watch fires at once; its progress
        //      notice cannot be delivered (the flush runs its full 250 ms);
        //      the cancel lands 100 ms in. That call is cancelled; the next
        //      one must still return the fired result.
        // proves: CLAIM(call-budget)
        use crate::testing::*;
        let env = Env::with_clock(std::sync::Arc::new(TokioClock::new(spec_instant())));
        let path = env.input_path("w.log");
        write_file(&path, "old\n");
        env.vigil.create(change_request("w", &path, 20)).await.unwrap();
        append_file(&path, "new\n");
        let cancel = async { tokio::time::sleep(std::time::Duration::from_millis(100)).await };
        let first = run_keepalive(&env.vigil, KeepaliveRequest { watch_id: None, max_s: Some(30), orchestrator: None, confirm: None, session: false }, cancel, |_update| std::future::pending::<()>())
            .await
            .unwrap();
        assert!(first.is_none(), "the call was cancelled");
        let second = run_keepalive(&env.vigil, KeepaliveRequest { watch_id: None, max_s: Some(30), orchestrator: None, confirm: None, session: false }, std::future::pending::<()>(), |_update| std::future::ready(()))
            .await
            .expect("the result was marked returned by the cancelled call")
            .expect("not cancelled");
        assert_eq!(second.status, crate::watch::WatchStatus::Fired);
    }

    #[tokio::test(start_paused = true)]
    async fn the_mcp_call_is_held_one_interval_after_a_quiet_failed_save_and_a_cancel_ends_the_hold() {
        // why: DF1a (revised, T1): MCP and CLI keepalive share one
        //      pacing path. `run_keepalive` is the MCP server's call. Quiet
        //      watch, interval 20 s, every write fails: the call is held 20 s
        //      (virtual) and returns pending with persist.ok=false. A cancel
        //      5 s into the hold ends it at once (`Ok(None)`, 5 s spent): the
        //      hold is part of the cancellable call, not a sleep after it.
        // proves: CLAIM(DF1a), CLAIM(call-budget)
        use crate::fault::{FaultPlan, FaultRule, When, WriteKind};
        use crate::testing::*;
        let env = Env::with_clock(std::sync::Arc::new(TokioClock::new(spec_instant())));
        let path = env.input_path("w.log");
        write_file(&path, "old\n");
        let id = env.vigil.create(change_request("w", &path, 20)).await.unwrap().watch_id;
        let plan = FaultPlan::from_rules(vec![FaultRule::new(WriteKind::Watch, 28, When::Every), FaultRule::new(WriteKind::Reserve, 28, When::Every)]);
        let vigil = env.another_process().with_write_faults(plan);

        let started = tokio::time::Instant::now();
        let envelope = run_keepalive(&vigil, KeepaliveRequest { watch_id: Some(id.clone()), max_s: Some(30), orchestrator: None, confirm: None, session: false }, std::future::pending::<()>(), |_update| std::future::ready(()))
            .await
            .unwrap()
            .expect("not cancelled");
        assert!(envelope.save_failed(), "precondition: the save failed");
        // 20 s of hold; the progress flush after it adds at most its 250 ms.
        assert_eq!(envelope.waited_s, Some(20));
        assert!(started.elapsed() >= std::time::Duration::from_secs(20) && started.elapsed() < std::time::Duration::from_secs(21), "{:?}", started.elapsed());

        let started = tokio::time::Instant::now();
        let cancel = async { tokio::time::sleep(std::time::Duration::from_secs(5)).await };
        let cancelled = run_keepalive(&vigil, KeepaliveRequest { watch_id: Some(id), max_s: Some(30), orchestrator: None, confirm: None, session: false }, cancel, |_update| std::future::ready(())).await.unwrap();
        assert!(cancelled.is_none(), "the cancel ended the hold");
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(5));
    }
}
