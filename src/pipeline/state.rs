use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{PipelineCreateRequest, RoleProvider};
use crate::cache::{ANTIGRAVITY_WINDOW_S, DEFAULT_WINDOW_S};
use crate::clock::Timestamp;
use crate::watch::{InputState, WatchId};

const LIFETIME_S: u64 = crate::watch::MAX_DEADLINE_S;
const COLD_GRACE_S: u64 = 60;

#[derive(Serialize, Deserialize)]
pub(super) struct Pipeline {
    pub id: WatchId,
    pub generation: WatchId,
    pub creator: String,
    pub creator_claude_session: Option<String>,
    pub feature: String,
    pub slice_log: PathBuf,
    pub created_at: Timestamp,
    pub closed_at: Option<Timestamp>,
    pub roles: BTreeMap<String, RoleState>,
    pub alarms: Vec<Alarm>,
    pub ledger: Vec<Value>,
    pub scan: InputState,
    ahead_max: u64,
    green_start_s: u64,
    reviewer_lag: u64,
    red_finished: u64,
    green_finished: u64,
    gates: BTreeMap<u64, Gate>,
    completions: BTreeMap<u64, Value>,
    built_event: Option<Value>,
    red_slot: Option<RedSlot>,
    ledger_sequence: u64,
}

#[derive(Serialize, Deserialize)]
pub(super) struct RoleState {
    pub provider: RoleProvider,
    pub thread: Option<String>,
    pub window_s: u64,
    pub last_wait: Option<Timestamp>,
    pub last_return: Option<Timestamp>,
    last_event_at: Option<Timestamp>,
    last_event: Option<String>,
    slice: Option<u64>,
    recovery_position: u64,
    recovery: VecDeque<Recovery>,
    reviewed: u64,
    delivered: DeliveredTurns,
    cold_since: Option<Timestamp>,
}

#[derive(Serialize, Deserialize)]
struct Recovery {
    position: u64,
    event: Value,
}

#[derive(Serialize, Deserialize)]
struct RedSlot {
    red_finished: u64,
    event: Value,
}

#[derive(Default, Serialize, Deserialize)]
struct DeliveredTurns {
    green: BTreeSet<u64>,
    red: Option<u64>,
    review: u64,
    built: bool,
}

pub(super) enum TurnReceipt {
    Recovery(u64),
    Green(u64),
    Red(u64),
    Review(u64),
    Built,
}

#[derive(Default, Serialize, Deserialize)]
struct Gate {
    red_at: Option<Timestamp>,
    spec_passed: bool,
    ready: Option<Value>,
    started: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum AlarmKind {
    GreenLate,
    RedAhead,
    ReviewerLate,
    RoleCold,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Alarm {
    pub kind: AlarmKind,
    pub role: String,
    pub slice: Option<u64>,
    pub at: Timestamp,
    pub delivered: bool,
}

impl AlarmKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::GreenLate => "green-late",
            Self::RedAhead => "red-ahead",
            Self::ReviewerLate => "reviewer-late",
            Self::RoleCold => "role-cold",
        }
    }
}

impl Pipeline {
    pub fn new(
        id: WatchId,
        request: PipelineCreateRequest,
        creator: String,
        creator_claude_session: Option<String>,
        now: Timestamp,
    ) -> Self {
        Self {
            id,
            generation: WatchId::generate(),
            creator,
            creator_claude_session,
            feature: request.feature,
            slice_log: request.slice_log,
            created_at: now,
            closed_at: None,
            roles: request
                .roles
                .into_iter()
                .map(|(name, role)| (name, RoleState::new(role.provider, role.thread)))
                .collect(),
            alarms: Vec::new(),
            ledger: Vec::new(),
            scan: InputState::default(),
            ahead_max: request.ahead_max.unwrap_or(2),
            green_start_s: request.green_start_s.unwrap_or(300),
            reviewer_lag: request.reviewer_lag.unwrap_or(3),
            red_finished: 0,
            green_finished: 0,
            gates: BTreeMap::new(),
            completions: BTreeMap::new(),
            built_event: None,
            red_slot: None,
            ledger_sequence: 0,
        }
    }

    pub fn expired(&self, now: Timestamp) -> bool {
        now >= self.created_at.plus_secs(LIFETIME_S)
    }

    pub fn is_open(&self, now: Timestamp) -> bool {
        self.closed_at.is_none() && !self.expired(now)
    }

    pub fn refresh(&mut self, now: Timestamp) -> std::io::Result<bool> {
        let first_scan = self.scan.log.is_none();
        let previous = self.scan.clone();
        let next = crate::log::scan(
            &self.slice_log.clone(),
            &previous,
            true,
            |line, position, stamp| {
                if let Ok(event) = serde_json::from_slice::<Value>(line) {
                    let mtime =
                        chrono::DateTime::from_timestamp(stamp.mtime_secs, stamp.mtime_nanos)
                            .map(Timestamp)
                            .unwrap_or(now);
                    self.observe(event, position, mtime, now, first_scan);
                }
                false
            },
        )?;
        if first_scan {
            self.mark_baseline_delivered(next.offset.unwrap_or(0));
        }
        let changed = next.offset != previous.offset || next.file != previous.file || first_scan;
        self.scan = next;
        Ok(changed)
    }

    fn observe(
        &mut self,
        event: Value,
        position: u64,
        mtime: Timestamp,
        now: Timestamp,
        baseline: bool,
    ) {
        if event["feature"]
            .as_str()
            .is_some_and(|feature| feature != self.feature)
        {
            return;
        }
        let kind = match event["event"].as_str() {
            Some("gate") if event["outcome"] == "fail" => "gate-fail",
            Some(kind) => kind,
            None => return,
        };
        let slice = event["slice"].as_u64();
        let after_green = event["after_green"].as_bool().unwrap_or(false);
        let at = event
            .get("ts")
            .and_then(|stamp| serde_json::from_value(stamp.clone()).ok())
            .unwrap_or(mtime);
        let sender = match kind {
            "gate-ok" | "gate-fail" => Some(if after_green { "green" } else { "red" }),
            "whitebox-inline" => Some("red"),
            "green-start" | "green-done" => Some("green"),
            "review-done" | "rotate" => event["role"].as_str(),
            _ => None,
        };
        if !baseline && let Some(role) = sender.and_then(|role| self.roles.get_mut(role)) {
            role.last_event_at = Some(role.last_event_at.map_or(at, |last| last.max(at)));
            role.last_event = Some(kind.into());
            role.slice = slice.or(role.slice);
        }

        match (kind, slice) {
            ("gate-ok" | "spec-pass", Some(slice)) if !after_green => {
                let gate = self.gates.entry(slice).or_default();
                if kind == "gate-ok" {
                    self.red_finished = self.red_finished.max(slice);
                    gate.red_at.get_or_insert(at);
                } else {
                    gate.spec_passed = true;
                }
                if gate.red_at.is_some() && gate.spec_passed {
                    gate.ready.get_or_insert_with(|| event.clone());
                }
                if kind == "gate-ok"
                    && !baseline
                    && slice > self.green_finished.saturating_add(self.ahead_max)
                {
                    self.raise_once(AlarmKind::RedAhead, "red", Some(slice), now);
                }
            }
            ("green-start" | "green-done", Some(slice)) => {
                self.gates.entry(slice).or_default().started = true;
                if kind == "green-done" {
                    let before = self.green_finished;
                    self.green_finished = self.green_finished.max(slice);
                    self.completions
                        .entry(slice)
                        .or_insert_with(|| event.clone());
                    if self.red_finished.saturating_sub(before) >= self.ahead_max
                        && self.red_finished.saturating_sub(self.green_finished) < self.ahead_max
                    {
                        self.red_slot = Some(RedSlot {
                            red_finished: self.red_finished,
                            event,
                        });
                    }
                }
            }
            ("review-done", Some(slice)) => {
                if let Some(role) = sender.and_then(|role| self.roles.get_mut(role)) {
                    role.reviewed = role.reviewed.max(slice);
                }
            }
            ("gate-fail", Some(slice)) if !baseline => {
                if after_green {
                    self.queue_recovery("green", position, event);
                } else if slice == self.red_finished.saturating_add(1) {
                    self.queue_recovery("red", position, event);
                }
            }
            ("steer", _) if !baseline => {
                if let Some(role) = event["role"]
                    .as_str()
                    .and_then(|name| self.roles.get_mut(name))
                {
                    role.queue_recovery(position, event);
                }
            }
            ("pipeline-built", _) => {
                self.built_event.get_or_insert(event);
            }
            _ => {}
        }
    }

    fn mark_baseline_delivered(&mut self, position: u64) {
        for (name, role) in &mut self.roles {
            role.recovery_position = position;
            match name.as_str() {
                "green" => role.delivered.green.extend(
                    self.gates
                        .iter()
                        .filter(|(_, gate)| gate.ready.is_some())
                        .map(|(&slice, _)| slice),
                ),
                "red" => role.delivered.red = self.red_slot.as_ref().map(|slot| slot.red_finished),
                _ => {
                    role.delivered.review = self.green_finished;
                    role.delivered.built = self.built_event.is_some();
                }
            }
        }
    }

    fn queue_recovery(&mut self, role: &str, position: u64, event: Value) {
        if let Some(role) = self.roles.get_mut(role) {
            role.queue_recovery(position, event);
        }
    }

    pub fn next_turn(&self, name: &str) -> Option<(TurnReceipt, &Value)> {
        let role = self.roles.get(name)?;
        if let Some(recovery) = role.recovery.front() {
            return Some((TurnReceipt::Recovery(recovery.position), &recovery.event));
        }
        match name {
            "green" => self.green_turn(role),
            "red" => self.red_turn(role),
            _ => self.reviewer_turn(role),
        }
    }

    fn green_turn(&self, role: &RoleState) -> Option<(TurnReceipt, &Value)> {
        let slice = self.green_finished.checked_add(1)?;
        let gate = self.gates.get(&slice)?;
        if gate.started || role.delivered.green.contains(&slice) {
            return None;
        }
        Some((TurnReceipt::Green(slice), gate.ready.as_ref()?))
    }

    fn red_turn(&self, role: &RoleState) -> Option<(TurnReceipt, &Value)> {
        let slot = self.red_slot.as_ref()?;
        if slot.red_finished != self.red_finished
            || role.delivered.red == Some(slot.red_finished)
            || self.red_finished.saturating_sub(self.green_finished) >= self.ahead_max
        {
            return None;
        }
        Some((TurnReceipt::Red(slot.red_finished), &slot.event))
    }

    fn reviewer_turn(&self, role: &RoleState) -> Option<(TurnReceipt, &Value)> {
        if let Some(target) = role.reviewed.checked_add(self.reviewer_lag)
            && target > role.delivered.review
            && let Some((&slice, event)) = self.completions.range(target..).next()
        {
            return Some((TurnReceipt::Review(slice), event));
        }
        let built = self.built_event.as_ref()?;
        if role.delivered.built
            || built["slice"]
                .as_u64()
                .is_some_and(|slice| role.reviewed > 0 && role.reviewed >= slice)
        {
            return None;
        }
        Some((TurnReceipt::Built, built))
    }

    pub fn evaluate_alarms(&mut self, now: Timestamp, active: impl Fn(&str) -> bool) -> bool {
        let before = self.alarms.len();
        let late_gates: Vec<_> = self
            .gates
            .iter()
            .filter_map(|(&slice, gate)| {
                (!gate.started
                    && slice > self.green_finished
                    && gate
                        .red_at
                        .is_some_and(|gate_ok| now >= gate_ok.plus_secs(self.green_start_s)))
                .then_some(slice)
            })
            .collect();
        for slice in late_gates {
            self.raise_once(AlarmKind::GreenLate, "green", Some(slice), now);
        }

        let mut alarms = Vec::new();
        for (name, role) in &mut self.roles {
            if name.starts_with("reviewer:")
                && role.last_wait.is_none()
                && self.completions.len() as u64 >= self.reviewer_lag
                && !active(name)
            {
                alarms.push((AlarmKind::ReviewerLate, name.clone()));
            }
            let last_activity = role.last_activity(self.created_at);
            if role.cold_since != Some(last_activity)
                && role.is_cold(now, self.created_at)
                && !active(name)
            {
                role.cold_since = Some(last_activity);
                alarms.push((AlarmKind::RoleCold, name.clone()));
            }
        }
        for (kind, role) in alarms {
            match kind {
                AlarmKind::RoleCold => self.raise(kind, &role, None, now),
                _ => self.raise_once(kind, &role, None, now),
            }
        }
        self.alarms.len() != before
    }

    fn raise_once(&mut self, kind: AlarmKind, role: &str, slice: Option<u64>, now: Timestamp) {
        if !self
            .alarms
            .iter()
            .any(|alarm| (alarm.kind, alarm.role.as_str(), alarm.slice) == (kind, role, slice))
        {
            self.raise(kind, role, slice, now);
        }
    }

    fn raise(&mut self, kind: AlarmKind, role: &str, slice: Option<u64>, now: Timestamp) {
        self.alarms.push(Alarm {
            kind,
            role: role.into(),
            slice,
            at: now,
            delivered: false,
        });
        self.record(kind.name(), role, slice, now);
    }

    pub fn record(&mut self, event: &str, role: &str, slice: Option<u64>, now: Timestamp) {
        self.ledger_sequence += 1;
        self.ledger.push(json!({
            "id": format!("{}:{}", self.generation, self.ledger_sequence),
            "event": event,
            "pipeline": self.id,
            "role": role,
            "slice": slice,
            "ts": now,
        }));
    }
}

impl RoleState {
    fn new(provider: RoleProvider, thread: Option<String>) -> Self {
        Self {
            provider,
            thread,
            window_s: if provider == RoleProvider::Antigravity {
                ANTIGRAVITY_WINDOW_S
            } else {
                DEFAULT_WINDOW_S
            },
            last_wait: None,
            last_return: None,
            last_event_at: None,
            last_event: None,
            slice: None,
            recovery_position: 0,
            recovery: VecDeque::new(),
            reviewed: 0,
            delivered: DeliveredTurns::default(),
            cold_since: None,
        }
    }

    fn queue_recovery(&mut self, position: u64, event: Value) {
        if position > self.recovery_position {
            self.recovery.push_back(Recovery { position, event });
        }
    }

    pub fn accept(&mut self, receipt: TurnReceipt) {
        match receipt {
            TurnReceipt::Recovery(position) => {
                if self
                    .recovery
                    .front()
                    .is_some_and(|event| event.position == position)
                {
                    self.recovery.pop_front();
                    self.recovery_position = position;
                }
            }
            TurnReceipt::Green(slice) => {
                self.delivered.green.insert(slice);
            }
            TurnReceipt::Red(slice) => self.delivered.red = Some(slice),
            TurnReceipt::Review(slice) => self.delivered.review = slice,
            TurnReceipt::Built => self.delivered.built = true,
        }
    }

    fn last_activity(&self, created: Timestamp) -> Timestamp {
        [self.last_wait, self.last_return, self.last_event_at]
            .into_iter()
            .flatten()
            .max()
            .map_or(created, |at| at.max(created))
    }

    pub fn is_cold(&self, now: Timestamp, created: Timestamp) -> bool {
        now > self
            .last_activity(created)
            .plus_secs(self.window_s + COLD_GRACE_S)
    }

    pub fn status(&self, role: &str, cold: bool) -> Value {
        json!({
            "role": role,
            "thread": self.thread,
            "slice": self.slice,
            "last_event": self.last_event,
            "last_wait": self.last_wait,
            "last_return": self.last_return,
            "window_s": self.window_s,
            "cold": cold,
        })
    }
}
