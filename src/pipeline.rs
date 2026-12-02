mod state;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep_until};

use crate::cache::{AgentEnv, CacheNote, WindowRequest, choose_window};
use crate::keepalive::OUTBOX_POLL;
use crate::store::{Store, WatchLock, write_atomic};
use crate::watch::{Event, EventDetail, WatchId};
use crate::{Timestamp, Vigil, VigilError};

use state::{Alarm, AlarmKind, Pipeline, RoleState, TurnReceipt};

const RECORD_RETRY_PAUSE: Duration = Duration::from_millis(10);
const RECORD_RETRY_PATIENCE: Duration = Duration::from_millis(1500);
const WINDOW_END_RECORD_GRACE: Duration = Duration::from_secs(10);
const PIPELINE_LEDGER_FILE: &str = "pipeline-ledger.jsonl";

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PipelineCreateRequest {
    pub id: String,
    pub feature: String,
    pub slice_log: PathBuf,
    pub roles: BTreeMap<String, PipelineRole>,
    pub ahead_max: Option<u64>,
    pub green_start_s: Option<u64>,
    pub reviewer_lag: Option<u64>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PipelineRole {
    pub provider: RoleProvider,
    pub thread: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PipelineRequest {
    pub pipeline: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct WaitTurnRequest {
    pub pipeline: String,
    pub role: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PipelineEventRequest {
    pub pipeline: String,
    pub role: String,
    pub kind: String,
    pub slice: u64,
    pub note: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum RoleProvider {
    Claude,
    Codex,
    Antigravity,
}

impl Vigil {
    pub fn pipeline_create(&self, mut request: PipelineCreateRequest) -> Result<Value, VigilError> {
        let id = pipeline_id(&request.id)?;
        let creator = self.session_key.clone().ok_or_else(|| {
            VigilError::Pipeline(
                "pipeline_create requires a session key to own the pipeline".into(),
            )
        })?;
        if request.feature.is_empty()
            || request.slice_log.as_os_str().is_empty()
            || request.roles.is_empty()
            || request.ahead_max == Some(0)
            || request.reviewer_lag == Some(0)
        {
            return Err(VigilError::Pipeline(
                "provide a feature, slice log, roles and positive ahead and reviewer limits".into(),
            ));
        }
        for name in request.roles.keys() {
            if !matches!(name.as_str(), "red" | "green")
                && !name
                    .strip_prefix("reviewer:")
                    .is_some_and(|name| !name.is_empty())
            {
                return Err(VigilError::Pipeline(format!(
                    "invalid pipeline role {name:?}, use red, green or reviewer:<name>"
                )));
            }
        }

        request.slice_log = self.cwd.join(request.slice_log);
        let store = self.pipeline_store();
        let _record = store.lock_watch(&id)?;
        let now = self.clock.now();
        if let Some(previous) = load(&store, &id)? {
            if !previous.expired(now) {
                return Err(VigilError::Pipeline(format!(
                    "pipeline {id} already exists, use a fresh id"
                )));
            }
            self.publish_pipeline_ledger(&store, &previous)?;
        }

        let mut pipeline = Pipeline::new(
            id,
            request,
            creator,
            self.agent.claude_session_id.clone(),
            now,
        );
        pipeline
            .refresh(now)
            .map_err(|error| log_error(&pipeline, error))?;
        save(&store, &pipeline)?;
        Ok(json!({"pipeline": pipeline.id}))
    }

    pub async fn wait_turn(&self, request: WaitTurnRequest) -> Result<Value, VigilError> {
        let (result, delivery) = self.wait_turn_uncommitted(request).await?;
        if let Some(delivery) = delivery {
            delivery.commit()?;
        }
        Ok(result)
    }

    pub async fn wait_turn_uncommitted(
        &self,
        request: WaitTurnRequest,
    ) -> Result<(Value, Option<TurnDelivery>), VigilError> {
        let started = Instant::now();
        let id = pipeline_id(&request.pipeline)?;
        let store = self.pipeline_store();
        let mut pipeline = require_pipeline(&store, &id)?;
        let role = require_role(&pipeline, &request.role)?;
        let cache = self.pipeline_window(&pipeline, role.provider);
        let budget_end = started + Duration::from_secs(cache.interval_s);
        let finishing_end = budget_end + WINDOW_END_RECORD_GRACE;
        let _waiting = take_role_lock(&store, &pipeline, &request.role)?.ok_or_else(|| {
            VigilError::Pipeline(format!(
                "{} already has a wait_turn call for {id}",
                request.role
            ))
        })?;
        let generation = pipeline.generation;
        let mut admitted = false;

        loop {
            let attempt_started = Instant::now();
            let finishing = attempt_started >= budget_end;
            let retry_until = if finishing {
                finishing_end
            } else {
                (attempt_started + RECORD_RETRY_PATIENCE).min(budget_end)
            };
            let record = retry_record_lock(&store, &id, retry_until, finishing).await?;
            if let Some(_record) = record {
                pipeline = require_pipeline(&store, &id)?;
                let now = self.clock.now();
                if pipeline.generation != generation || !pipeline.is_open(now) {
                    return Ok((json!({"next": "pipeline ended", "cache": cache}), None));
                }
                let role = pipeline
                    .roles
                    .get_mut(&request.role)
                    .expect("roles are fixed within a generation");
                let mut changed = !admitted;
                if !admitted {
                    role.last_wait = Some(now);
                    role.window_s = cache.interval_s;
                    admitted = true;
                }
                changed |= pipeline
                    .refresh(now)
                    .map_err(|error| log_error(&pipeline, error))?;
                let elapsed = Instant::now() >= budget_end;
                let event = if elapsed {
                    None
                } else {
                    pipeline
                        .next_turn(&request.role)
                        .map(|(receipt, event)| (receipt, event.clone()))
                };
                if event.is_some() || elapsed {
                    pipeline
                        .roles
                        .get_mut(&request.role)
                        .expect("roles are fixed within a generation")
                        .last_return = Some(self.clock.now());
                    changed = true;
                }
                if event.is_none() && elapsed {
                    pipeline.record("window-end", &request.role, None, now);
                }
                self.save_pipeline(&store, &mut pipeline, changed)?;
                if let Some((receipt, event)) = event {
                    return Ok((
                        json!({"next": "act", "event": event, "cache": cache}),
                        Some(TurnDelivery {
                            store,
                            id,
                            generation,
                            role: request.role,
                            receipt,
                            _waiting,
                        }),
                    ));
                }
                if elapsed {
                    break;
                }
            } else if finishing {
                // The generation's sequence needs the record lock. A fresh id
                // lets this single append run alongside the normal ledger publisher.
                let row = json!({
                    "id": format!("{generation}:{}", WatchId::generate()),
                    "event": "window-end-record-failed",
                    "pipeline": id,
                    "role": request.role,
                    "slice": null,
                    "ts": self.clock.now(),
                    "reason": "record lock unavailable",
                });
                let path = self.store.root().join(PIPELINE_LEDGER_FILE);
                if let Err(error) = crate::item_ledger::append(&path, &row) {
                    eprintln!(
                        "vigil: could not record window end for pipeline {id} ({:?}): record lock unavailable; ledger {}: {error}",
                        request.role,
                        path.display(),
                    );
                }
                break;
            }
            let now = Instant::now();
            if now < budget_end {
                sleep_until((now + OUTBOX_POLL).min(budget_end)).await;
            }
        }
        Ok((
            json!({"next": "call wait_turn again", "cache": cache}),
            None,
        ))
    }

    pub fn pipeline_event(&self, request: PipelineEventRequest) -> Result<Value, VigilError> {
        let id = pipeline_id(&request.pipeline)?;
        let store = self.pipeline_store();
        let _record = store.lock_watch(&id)?;
        let pipeline = require_pipeline(&store, &id)?;
        let now = self.clock.now();
        if !pipeline.is_open(now) {
            return Err(ended(&id));
        }
        let reviewer = request.role.starts_with("reviewer:");
        let valid_role = match request.kind.as_str() {
            "steer" => {
                self.require_creator(&pipeline)?;
                true
            }
            "pipeline-built" => {
                self.require_creator(&pipeline)?;
                request.role == "orchestrator" || reviewer
            }
            "green-start" | "green-done" => request.role == "green",
            "whitebox-inline" => request.role == "red",
            "review-done" => reviewer,
            "rotate" => true,
            kind => {
                return Err(VigilError::Pipeline(format!(
                    "invalid pipeline event {kind:?}"
                )));
            }
        };
        if !valid_role {
            return Err(VigilError::Pipeline(format!(
                "pipeline event {:?} does not accept role {:?}",
                request.kind, request.role
            )));
        }
        if request.role != "orchestrator" || request.kind != "pipeline-built" {
            require_role(&pipeline, &request.role)?;
        }
        let mut event = json!({
            "event": request.kind,
            "role": request.role,
            "slice": request.slice,
            "feature": pipeline.feature,
            "ts": now,
        });
        if let Some(note) = request.note {
            event["note"] = Value::String(note);
        }
        crate::log::append_record(&pipeline.slice_log, &event)
            .map_err(|error| log_error(&pipeline, error))?;
        Ok(event)
    }

    pub fn pipeline_done(&self, request: PipelineRequest) -> Result<Value, VigilError> {
        let id = pipeline_id(&request.pipeline)?;
        let store = self.pipeline_store();
        let _record = store.lock_watch(&id)?;
        let mut pipeline = require_pipeline(&store, &id)?;
        self.require_creator(&pipeline)?;
        if pipeline.is_open(self.clock.now()) {
            pipeline.closed_at = Some(self.clock.now());
            self.save_pipeline(&store, &mut pipeline, true)?;
        }
        Ok(json!({"pipeline": id, "open": false}))
    }

    pub fn pipeline_status(&self, request: PipelineRequest) -> Result<Value, VigilError> {
        let id = pipeline_id(&request.pipeline)?;
        let store = self.pipeline_store();
        let _record = store.lock_watch(&id)?;
        let mut pipeline = require_pipeline(&store, &id)?;
        let now = self.clock.now();
        let open = pipeline.is_open(now);
        if open {
            self.refresh_pipeline_alarms(&store, &mut pipeline, now)?;
        }
        let rows: Vec<_> = pipeline
            .roles
            .iter()
            .map(|(name, role)| {
                let cold = open
                    && role.is_cold(now, pipeline.created_at)
                    && !role_waiting(&store, &pipeline, name);
                role.status(name, cold)
            })
            .collect();
        let alarms: Vec<_> = pipeline
            .alarms
            .iter()
            .map(|alarm| {
                json!({
                    "kind": alarm.kind,
                    "pipeline": id,
                    "role": alarm.role,
                    "slice": alarm.slice,
                    "ts": alarm.at,
                })
            })
            .collect();
        Ok(
            json!({"pipeline": id, "feature": pipeline.feature, "open": open, "rows": rows, "alarms": alarms}),
        )
    }

    fn pipeline_window(&self, pipeline: &Pipeline, provider: RoleProvider) -> CacheNote {
        let mut caller = self.agent.clone();
        let shared = self.session_key.as_deref() == Some(&pipeline.creator)
            || caller
                .claude_session_id
                .as_ref()
                .is_some_and(|session| pipeline.creator_claude_session.as_ref() == Some(session));
        if shared && !caller.codex && !caller.antigravity {
            caller.claude_session_id = None;
        }
        let projects_dir = if provider == RoleProvider::Claude {
            self.config.claude_projects_dir.as_deref()
        } else {
            None
        };
        let caller_window = choose_window(&WindowRequest {
            explicit_s: None,
            orchestrator: true,
            agent: &caller,
            projects_dir,
        });

        let declared = match provider {
            RoleProvider::Claude => return caller_window,
            RoleProvider::Codex => AgentEnv {
                codex: true,
                ..AgentEnv::default()
            },
            RoleProvider::Antigravity => AgentEnv {
                antigravity: true,
                ..AgentEnv::default()
            },
        };
        let declared_window = choose_window(&WindowRequest {
            explicit_s: None,
            orchestrator: true,
            agent: &declared,
            projects_dir: None,
        });
        if caller_window.interval_s < declared_window.interval_s {
            caller_window
        } else {
            declared_window
        }
    }

    fn require_creator(&self, pipeline: &Pipeline) -> Result<(), VigilError> {
        if self.session_key.as_deref() != Some(&pipeline.creator) {
            return Err(VigilError::Pipeline(format!(
                "use the session that created pipeline {} to make this call",
                pipeline.id
            )));
        }
        Ok(())
    }

    fn pipeline_store(&self) -> Store {
        Store::new(self.store.root().join("pipelines"))
    }

    fn refresh_pipeline_alarms(
        &self,
        store: &Store,
        pipeline: &mut Pipeline,
        now: Timestamp,
    ) -> Result<(), VigilError> {
        let mut changed = pipeline
            .refresh(now)
            .map_err(|error| log_error(pipeline, error))?;
        // Role lock identities stay fixed for a generation even as its state changes.
        let role_store = role_store(store, pipeline);
        changed |= pipeline.evaluate_alarms(now, |name| {
            role_lock(&role_store, name).ok().flatten().is_none()
        });
        self.save_pipeline(store, pipeline, changed)
    }

    fn save_pipeline(
        &self,
        store: &Store,
        pipeline: &mut Pipeline,
        changed: bool,
    ) -> Result<(), VigilError> {
        if changed {
            save(store, pipeline)?;
        }
        if !pipeline.ledger.is_empty() {
            self.publish_pipeline_ledger(store, pipeline)?;
            pipeline.ledger.clear();
            save(store, pipeline)?;
        }
        Ok(())
    }

    fn publish_pipeline_ledger(
        &self,
        store: &Store,
        pipeline: &Pipeline,
    ) -> Result<(), VigilError> {
        if pipeline.ledger.is_empty() {
            return Ok(());
        }
        let _ledger = store.lock()?;
        let path = self.store.root().join(PIPELINE_LEDGER_FILE);
        let map_error = |error: io::Error| {
            VigilError::Pipeline(format!("pipeline ledger {}: {error}", path.display()))
        };
        // CLAIM(pipeline-ledger-retry): a saved batch can be replayed after an
        // interrupted publish without duplicate ids [D7; record generation + sequence under the ledger lock].
        let mut written = ledger_ids(&path).map_err(map_error)?;
        for row in &pipeline.ledger {
            let id = row["id"].as_str().expect("a ledger row has an id");
            if written.insert(id.to_owned()) {
                crate::item_ledger::append(&path, row).map_err(map_error)?;
            }
        }
        Ok(())
    }

    pub(crate) fn pipeline_alarm_claims(&self, watch_id: &WatchId) -> Vec<AlarmDelivery> {
        let Some(session) = &self.session_key else {
            return Vec::new();
        };
        let store = self.pipeline_store();
        let Ok(entries) = std::fs::read_dir(store.watches_dir()) else {
            return Vec::new();
        };
        let mut ids: Vec<_> = entries
            .flatten()
            .filter_map(|entry| {
                pipeline_id(entry.file_name().to_str()?.strip_suffix(".json")?).ok()
            })
            .collect();
        ids.sort_unstable();
        let now = self.clock.now();
        ids.into_iter()
            .filter_map(|id| {
                let mut pipeline = load(&store, &id).ok()??;
                if pipeline.creator != *session || !pipeline.is_open(now) {
                    return None;
                }
                let _record = store.try_lock_watch(&id).ok()??;
                pipeline = require_pipeline(&store, &id).ok()?;
                if pipeline.creator != *session || !pipeline.is_open(now) {
                    return None;
                }
                self.refresh_pipeline_alarms(&store, &mut pipeline, now)
                    .ok()?;
                let alarms: Vec<_> = pipeline
                    .alarms
                    .iter()
                    .enumerate()
                    .filter(|(_, alarm)| !alarm.delivered)
                    .map(|(index, alarm)| (index, alarm_event(&pipeline, alarm, index, watch_id)))
                    .collect();
                if alarms.is_empty() {
                    return None;
                }
                let delivery_store = Store::new(store.root().join("delivery"));
                let claim = delivery_store.try_lock_watch(&pipeline.generation).ok()??;
                Some(AlarmDelivery {
                    store: store.clone(),
                    id,
                    generation: pipeline.generation,
                    alarms,
                    _claim: claim,
                })
            })
            .collect()
    }
}

async fn retry_record_lock(
    store: &Store,
    id: &WatchId,
    retry_until: Instant,
    hard_deadline: bool,
) -> Result<Option<WatchLock>, VigilError> {
    loop {
        let attempt = store.try_lock_watch_async(id);
        let lock = if hard_deadline {
            // Opening a missing lock file can wait for disk-space recovery.
            tokio::select! {
                biased;
                () = sleep_until(retry_until) => return Ok(None),
                lock = attempt => lock?,
            }
        } else {
            attempt.await?
        };
        let now = Instant::now();
        if lock.is_some() || now >= retry_until {
            return Ok(lock);
        }
        sleep_until((now + RECORD_RETRY_PAUSE).min(retry_until)).await;
    }
}

fn pipeline_id(raw: &str) -> Result<WatchId, VigilError> {
    WatchId::parse(raw).map_err(|_| {
        VigilError::Pipeline(format!(
            "invalid pipeline id {raw:?}, use 1–64 letters, digits, underscores or hyphens"
        ))
    })
}

fn load(store: &Store, id: &WatchId) -> Result<Option<Pipeline>, VigilError> {
    let path = store.watch_path(id);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|error| {
            VigilError::Pipeline(format!(
                "cannot read pipeline record {}: {error}",
                path.display()
            ))
        }),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(VigilError::Pipeline(format!(
            "cannot read pipeline record {}: {error}",
            path.display()
        ))),
    }
}

fn require_pipeline(store: &Store, id: &WatchId) -> Result<Pipeline, VigilError> {
    load(store, id)?.ok_or_else(|| {
        VigilError::Pipeline(format!(
            "pipeline {id} not found, call pipeline_create first"
        ))
    })
}

fn require_role<'a>(pipeline: &'a Pipeline, role: &str) -> Result<&'a RoleState, VigilError> {
    pipeline.roles.get(role).ok_or_else(|| {
        VigilError::Pipeline(format!(
            "pipeline {} has no role {role:?}, check pipeline_status",
            pipeline.id
        ))
    })
}

fn save(store: &Store, pipeline: &Pipeline) -> Result<(), VigilError> {
    let path = store.watch_path(&pipeline.id);
    std::fs::create_dir_all(store.watches_dir()).map_err(crate::StoreError::io)?;
    Ok(write_atomic(&path, pipeline)?)
}

fn log_error(pipeline: &Pipeline, error: io::Error) -> VigilError {
    VigilError::Pipeline(format!(
        "pipeline {} slice log {}: {error}",
        pipeline.id,
        pipeline.slice_log.display()
    ))
}

fn ended(id: &WatchId) -> VigilError {
    VigilError::Pipeline(format!(
        "pipeline {id} has ended, call pipeline_create with a fresh id"
    ))
}

fn role_store(store: &Store, pipeline: &Pipeline) -> Store {
    Store::new(
        store
            .root()
            .join("active")
            .join(pipeline.generation.as_str()),
    )
}

fn role_lock(store: &Store, role: &str) -> Result<Option<WatchLock>, VigilError> {
    // Role names are user-defined and may contain path separators.
    use sha2::{Digest, Sha256};
    let id: String = Sha256::digest(role.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(store.try_lock_watch(&WatchId::parse(&id).expect("SHA-256 hex is a valid id"))?)
}

fn take_role_lock(
    store: &Store,
    pipeline: &Pipeline,
    role: &str,
) -> Result<Option<WatchLock>, VigilError> {
    role_lock(&role_store(store, pipeline), role)
}

fn role_waiting(store: &Store, pipeline: &Pipeline, role: &str) -> bool {
    take_role_lock(store, pipeline, role)
        .ok()
        .flatten()
        .is_none()
}

fn ledger_ids(path: &Path) -> io::Result<BTreeSet<String>> {
    let file = match crate::inputs::open_regular_file(path) {
        Ok((file, _)) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
        Err(error) => return Err(error),
    };
    let mut ids = BTreeSet::new();
    for line in BufReader::new(file).lines() {
        let line = line?;
        if let Ok(row) = serde_json::from_str::<Value>(&line)
            && let Some(id) = row["id"].as_str()
        {
            ids.insert(id.to_owned());
        }
    }
    Ok(ids)
}

fn alarm_event(pipeline: &Pipeline, alarm: &Alarm, index: usize, watch_id: &WatchId) -> Event {
    let id = pipeline.id.as_str().to_owned();
    let detail = match alarm.kind {
        AlarmKind::GreenLate => EventDetail::GreenLate {
            pipeline: id,
            slice: alarm.slice.unwrap_or_default(),
        },
        AlarmKind::RedAhead => EventDetail::RedAhead {
            pipeline: id,
            slice: alarm.slice.unwrap_or_default(),
        },
        AlarmKind::ReviewerLate => EventDetail::ReviewerLate {
            pipeline: id,
            role: alarm.role.clone(),
        },
        AlarmKind::RoleCold => EventDetail::RoleCold {
            pipeline: id,
            role: alarm.role.clone(),
        },
    };
    let subject = alarm
        .slice
        .map_or_else(|| alarm.role.clone(), |slice| format!("slice {slice}"));
    Event {
        event_id: format!("pipeline:{}:{index}", pipeline.generation),
        tick: 0,
        watch_id: watch_id.to_string(),
        input: format!("pipeline:{}", pipeline.id),
        summary: format!(
            "{} for {subject} in pipeline {}",
            alarm.kind.name(),
            pipeline.id
        ),
        judge: None,
        redelivered: false,
        detail: Some(detail),
    }
}

#[must_use = "commit the turn once its response is handed over"]
pub struct TurnDelivery {
    store: Store,
    id: WatchId,
    generation: WatchId,
    role: String,
    receipt: TurnReceipt,
    _waiting: WatchLock,
}

impl TurnDelivery {
    pub fn commit(self) -> Result<(), VigilError> {
        let _record = self.store.lock_watch(&self.id)?;
        let mut pipeline = require_pipeline(&self.store, &self.id)?;
        if pipeline.generation == self.generation {
            pipeline
                .roles
                .get_mut(&self.role)
                .expect("roles are fixed within a generation")
                .accept(self.receipt);
            save(&self.store, &pipeline)?;
        }
        Ok(())
    }
}

pub(crate) struct AlarmDelivery {
    store: Store,
    id: WatchId,
    generation: WatchId,
    alarms: Vec<(usize, Event)>,
    _claim: WatchLock,
}

impl AlarmDelivery {
    pub(crate) fn events(&self) -> impl Iterator<Item = &Event> {
        self.alarms.iter().map(|(_, event)| event)
    }

    pub(crate) fn commit(self) -> Result<(), VigilError> {
        let _record = self.store.lock_watch(&self.id)?;
        let mut pipeline = require_pipeline(&self.store, &self.id)?;
        if pipeline.generation == self.generation {
            for (index, _) in &self.alarms {
                pipeline.alarms[*index].delivered = true;
            }
            save(&self.store, &pipeline)?;
        }
        Ok(())
    }
}
