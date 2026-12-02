use std::fs::{File, FileTimes};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::time::{Instant, sleep, timeout};

use crate::cache::AgentEnv;
use crate::credit::CreditSource;
use crate::pipeline::{
    PipelineCreateRequest, PipelineEventRequest, PipelineRequest, WaitTurnRequest,
};
use crate::testing::{
    Env, ManualClock, ScriptedCreditProbe, TokioClock, append_file, assistant_line, credit_state,
    default_config, spec_instant, write_file, write_transcript,
};
use crate::{Clock, HoldRequest, KeepaliveRequest, Vigil};

const PIPELINE: &str = "watchdog";
const POLL: Duration = Duration::from_secs(5);

struct Pipeline {
    env: Env,
    log: PathBuf,
    projects: tempfile::TempDir,
    orchestrator: Vigil,
}

impl Pipeline {
    fn new(roles: Value) -> Self {
        Self::with_clock(Arc::new(TokioClock::new(spec_instant())), roles)
    }

    fn with_clock(clock: Arc<dyn Clock>, roles: Value) -> Self {
        let pipeline = Self::unregistered(clock);
        pipeline.create(roles, json!({}));
        pipeline
    }

    fn unregistered(clock: Arc<dyn Clock>) -> Self {
        let projects = tempfile::tempdir().unwrap();
        let env = Env::with_clock_and_config(
            clock,
            crate::Config {
                claude_projects_dir: Some(projects.path().to_owned()),
                uw_command: PathBuf::from("/nonexistent/vigil-test-must-not-run-uw"),
                ..default_config()
            },
        );
        let log = env.input_path("slice.jsonl");
        write_file(&log, "");
        let orchestrator = env
            .another_process()
            .with_agent_env(claude("orchestrator"))
            .with_session_key(Some("orchestrator".into()))
            .with_credit_probe(ScriptedCreditProbe::new(credit_state(
                false,
                CreditSource::Uw,
            )));
        Self {
            env,
            log,
            projects,
            orchestrator,
        }
    }

    fn create(&self, roles: Value, tuning: Value) {
        let mut request = json!({
            "id": PIPELINE, "feature": "watchdog", "slice_log": self.log, "roles": roles
        });
        request
            .as_object_mut()
            .unwrap()
            .extend(tuning.as_object().unwrap().clone());
        self.orchestrator
            .pipeline_create(serde_json::from_value::<PipelineCreateRequest>(request).unwrap())
            .unwrap();
    }

    fn caller(&self, agent: AgentEnv) -> Vigil {
        let session = agent
            .claude_session_id
            .clone()
            .unwrap_or_else(|| "worker".into());
        self.env
            .another_process()
            .with_agent_env(agent)
            .with_session_key(Some(session))
    }

    fn append(&self, row: Value) {
        append_file(&self.log, &format!("{row}\n"));
        File::open(&self.log)
            .unwrap()
            .set_times(FileTimes::new().set_modified(self.env.clock.now().0.into()))
            .unwrap();
    }

    fn gate(&self, slice: u64) {
        // tq's gate-ok record has no timestamp or role.
        self.append(json!({
            "event": "gate-ok", "feature": "watchdog", "slice": slice,
            "commit": "0123456789abcdef", "after_green": false
        }));
    }

    fn status(&self) -> Value {
        self.orchestrator
            .pipeline_status(PipelineRequest {
                pipeline: PIPELINE.into(),
            })
            .unwrap()
    }

    async fn hold(&self) {
        self.orchestrator
            .hold(HoldRequest {
                id: Some("watchdog-main".into()),
                orchestrator: Some(true),
                ..HoldRequest::default()
            })
            .await
            .unwrap();
    }

    async fn keepalive(&self) -> Value {
        let envelope = self
            .orchestrator
            .keepalive(KeepaliveRequest {
                session: true,
                orchestrator: Some(true),
                max_s: Some(600),
                ..KeepaliveRequest::default()
            })
            .await
            .unwrap();
        serde_json::to_value(envelope).unwrap()
    }
}

fn claude(session_id: &str) -> AgentEnv {
    AgentEnv {
        claude_session_id: Some(session_id.into()),
        ..AgentEnv::default()
    }
}

fn codex() -> AgentEnv {
    AgentEnv {
        codex: true,
        ..AgentEnv::default()
    }
}

async fn wait(vigil: &Vigil, role: &str) -> Value {
    vigil
        .wait_turn(WaitTurnRequest {
            pipeline: PIPELINE.into(),
            role: role.into(),
        })
        .await
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn pipeline_windows_follow_the_role_session_and_bound_the_actual_wait() {
    // why: spec §§2–3, the selected cache budget is also the real timeout.
    // catches: W1 windows of 170/3300, W10 a shared session inheriting the
    // creator's transcript, and W12 a Codex caller inheriting Claude's limit.
    let cases = [
        ("red", "codex", codex(), None, "5m", "codex-default", 270),
        (
            "green",
            "antigravity",
            AgentEnv {
                antigravity: true,
                ..AgentEnv::default()
            },
            None,
            "5m",
            "antigravity-measured",
            150,
        ),
        (
            "reviewer:long",
            "claude",
            claude("own-long"),
            Some((900, 0)),
            "1h",
            "claude-transcript",
            3000,
        ),
        (
            "reviewer:short",
            "claude",
            claude("own-short"),
            Some((0, 500)),
            "5m",
            "claude-transcript",
            270,
        ),
        (
            "reviewer:default",
            "claude",
            claude("missing"),
            None,
            "unknown",
            "default",
            270,
        ),
        (
            "reviewer:shared",
            "claude",
            claude("orchestrator"),
            None,
            "unknown",
            "default",
            270,
        ),
        (
            "reviewer:mismatch",
            "claude",
            codex(),
            None,
            "5m",
            "codex-default",
            270,
        ),
    ];
    for (role, provider, agent, write, ttl, source, seconds) in cases {
        let pipeline = Pipeline::new(json!({(role): {"provider": provider}}));
        write_transcript(
            pipeline.projects.path(),
            "p",
            "orchestrator",
            &[assistant_line(900, 0)],
        );
        if let Some((one_hour, five_minutes)) = write {
            write_transcript(
                pipeline.projects.path(),
                "p",
                agent.claude_session_id.as_deref().unwrap(),
                &[assistant_line(one_hour, five_minutes)],
            );
        }
        let vigil = pipeline.caller(agent);
        let started = Instant::now();
        let reply = timeout(Duration::from_secs(seconds + 1), wait(&vigil, role)).await;
        assert_eq!(
            (
                started.elapsed(),
                reply.ok().map(|reply| json!([
                    reply["next"],
                    reply["event"],
                    reply["cache"]["ttl"],
                    reply["cache"]["source"],
                    reply["cache"]["interval_s"],
                ]))
            ),
            (
                Duration::from_secs(seconds),
                Some(json!(["call wait_turn again", null, ttl, source, seconds])),
            ),
            "{role} ({provider})"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn pipeline_only_reads_the_claude_transcript_for_a_claude_role() {
    // why: the Codex and Antigravity role caps already bound any Claude caller.
    // catches: opening a Claude transcript for a role whose window cannot benefit.
    for (provider, expected_opens, expected_window) in [
        ("claude", 1, 3000),
        ("codex", 0, 270),
        ("antigravity", 0, 150),
    ] {
        let pipeline = Pipeline::new(json!({"green":{"provider":provider}}));
        let transcript = write_transcript(
            pipeline.projects.path(),
            "p",
            "worker",
            &[assistant_line(900, 0)],
        );
        let tap = crate::meter::ReadTap::on(pipeline.projects.path());
        let steer = emit(&pipeline.orchestrator, "green", "steer", 1).unwrap();
        let worker = pipeline.caller(claude("worker"));
        let reply = timeout(POLL, wait(&worker, "green")).await.unwrap();
        assert_eq!(reply["event"], steer);
        assert_eq!(reply["cache"]["interval_s"], expected_window);
        assert_eq!(tap.of(&transcript).opens, expected_opens, "{provider}");
    }
}

async fn expect_turn(
    pipeline: &Pipeline,
    role: &str,
    while_waiting: impl FnOnce(),
    wake: impl FnOnce(),
    event: &str,
    slice: Option<u64>,
) {
    let vigil = pipeline.caller(codex());
    let waiting = wait(&vigil, role);
    tokio::pin!(waiting);
    let before_append = timeout(POLL * 2, &mut waiting).await;
    assert!(
        before_append.is_err(),
        "{role} returned before any append: {before_append:?}"
    );
    while_waiting();
    let before_turn = timeout(POLL * 2, &mut waiting).await;
    assert!(
        before_turn.is_err(),
        "{role} returned before its turn: {before_turn:?}"
    );
    wake();
    let reply = timeout(POLL + Duration::from_millis(1), waiting)
        .await
        .unwrap_or_else(|_| panic!("{role} missed {event} after one poll"));
    assert_eq!(reply["next"], "act", "{reply}");
    assert_eq!(reply["event"]["event"], event, "{reply}");
    assert_eq!(reply["event"]["slice"].as_u64(), slice, "{reply}");
}

#[tokio::test(start_paused = true)]
async fn pipeline_red_wakes_when_green_frees_a_slot_at_the_ahead_limit() {
    // why: spec §2, with two gated slices red has to wait for green's slice 1.
    // catches: requiring red to exceed the limit, using newest red slice as
    // the required completion, or interpreting green-start as green-done.
    let pipeline = Pipeline::new(json!({"red": {"provider": "codex"}}));
    pipeline.gate(1);
    pipeline.gate(2);
    expect_turn(
        &pipeline,
        "red",
        || pipeline.append(json!({"event": "green-start", "role": "green", "slice": 1})),
        || pipeline.append(json!({"event": "green-done", "role": "green", "slice": 1})),
        "green-done",
        Some(1),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_red_wakes_on_its_gate_failure_or_addressed_steer() {
    // why: spec §2, either recovery event independently hands red its turn.
    // catches: waking red on the wrong slice, an after-green failure, or an unaddressed steer.
    for wake in [
        json!({"event": "gate-fail", "slice": 3}),
        json!({"event": "steer", "role": "red", "slice": 3}),
    ] {
        let pipeline = Pipeline::new(json!({"red": {"provider": "codex"}}));
        pipeline.append(json!({"event":"green-done", "slice":1, "role":"green"}));
        pipeline.gate(1);
        pipeline.gate(2);
        expect_turn(
            &pipeline,
            "red",
            || {
                pipeline.append(json!({"event": "steer", "role": "green", "slice": 3}));
                pipeline.append(json!({"event": "gate-fail", "slice": 2, "after_green": false}));
                pipeline.append(json!({"event": "gate-fail", "slice": 3, "after_green": true}));
            },
            || pipeline.append(wake.clone()),
            wake["event"].as_str().unwrap(),
            Some(3),
        )
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn pipeline_green_needs_both_gates_for_its_next_slice_in_either_order() {
    // why: spec §2 and "The pipeline", both proofs belong to the same slice.
    // catches: an OR between the gates, accepting a different slice's spec
    // pass, or only waking when gate-ok is the last event.
    for (first, last) in [("gate-ok", "spec-pass"), ("spec-pass", "gate-ok")] {
        let pipeline = Pipeline::new(json!({"green": {"provider": "codex"}}));
        // Slice 1 is already built. A pending slice 3 must not skip slice 2.
        pipeline.append(json!({"event":"green-done", "slice":1, "role":"green"}));
        expect_turn(
            &pipeline,
            "green",
            || {
                pipeline.append(json!({"event": first, "slice": 2}));
                pipeline.append(json!({"event": "gate-ok", "slice": 3}));
                pipeline.append(json!({"event": "spec-pass", "slice": 3}));
            },
            || pipeline.append(json!({"event": last, "slice": 2})),
            last,
            Some(2),
        )
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn pipeline_reviewer_wakes_at_the_lag_or_when_the_pipeline_is_built() {
    // why: spec §2, the third completed slice opens review, with pipeline-built
    // as the escape hatch for a feature shorter than the lag.
    // catches: an off-by-one lag, counting gate-ok as green completion, or
    // blocking short pipelines that cannot reach the lag.
    for (event, slice) in [("green-done", Some(3)), ("pipeline-built", None)] {
        let pipeline = Pipeline::new(json!({"reviewer:rhea": {"provider": "codex"}}));
        pipeline.append(json!({"event":"green-done", "slice":1, "role":"green"}));
        expect_turn(
            &pipeline,
            "reviewer:rhea",
            || {
                pipeline.append(json!({"event":"green-done", "slice":2, "role":"green"}));
                pipeline.gate(3);
            },
            || match slice {
                Some(slice) => {
                    pipeline.append(json!({"event":event, "slice":slice, "role":"green"}))
                }
                None => {
                    let worker = pipeline.caller(codex());
                    assert!(emit(&worker, "reviewer:rhea", "pipeline-built", 2).is_err());
                    emit(&pipeline.orchestrator, "reviewer:rhea", "pipeline-built", 2).unwrap();
                }
            },
            event,
            slice.or(Some(2)),
        )
        .await;
    }
}

async fn alarm_pipeline(roles: Value) -> (Pipeline, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new(spec_instant()));
    let pipeline = Pipeline::with_clock(clock.clone(), roles);
    pipeline.hold().await;
    (pipeline, clock)
}

async fn expect_alarm(
    pipeline: &Pipeline,
    clock: &ManualClock,
    name: &str,
    boundary: (u64, u64),
    reach_threshold: impl FnOnce(),
    subject: Value,
) {
    let keeping = pipeline.keepalive();
    tokio::pin!(keeping);
    // Give the hold time to see the opening log with wall time fixed at zero.
    let initial = timeout(POLL * 2, &mut keeping).await;
    assert!(
        initial.is_err(),
        "{name} woke the hold on opening: {initial:?}"
    );

    // Freeze wall time on either side of the boundary while polling proceeds.
    let (last_quiet_second, first_due_second) = boundary;
    clock.set(spec_instant().plus_secs(last_quiet_second));
    let early = timeout(POLL * 2, &mut keeping).await;
    assert!(early.is_err(), "{name} woke the hold early: {early:?}");
    assert!(
        alarm_rows(&pipeline.status(), "alarms", name).is_empty(),
        "{name} was visible before its threshold"
    );

    clock.set(spec_instant().plus_secs(first_due_second));
    reach_threshold();
    let reply = timeout(POLL + Duration::from_millis(1), keeping).await;
    assert!(
        reply.is_ok(),
        "the session hold failed to deliver {name} at its threshold"
    );
    check_alarm(pipeline, name, &reply.unwrap(), &subject).await;
}

fn alarm_rows(reply: &Value, key: &str, name: &str) -> Vec<Value> {
    reply[key]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["kind"] == name)
        .cloned()
        .collect()
}

async fn check_alarm(pipeline: &Pipeline, name: &str, reply: &Value, subject: &Value) {
    let events = alarm_rows(reply, "events", name);
    assert_eq!(events.len(), 1, "{reply}");
    assert_eq!(events[0]["pipeline"], PIPELINE, "{events:?}");
    for (key, value) in subject.as_object().unwrap() {
        assert_eq!(&events[0][key], value, "{events:?}");
    }
    assert_eq!(
        alarm_rows(&pipeline.status(), "alarms", name).len(),
        1,
        "status must show the alarm even after delivery"
    );
    assert_ledger(pipeline, name, subject, 1).await;
    // catches: W7 re-emitting each alarm on the next keepalive.
    let duplicate = timeout(POLL * 2, pipeline.keepalive()).await;
    assert!(
        duplicate.is_err(),
        "{name} woke the hold twice: {duplicate:?}"
    );
    assert_ledger(pipeline, name, subject, 1).await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_green_late_begins_at_300_seconds_for_the_gated_slice() {
    // why: spec §5, observe the real untimestamped gate-ok on the live hold.
    // catches: firing at 299 s, looking for a timestamp tq omits, or
    // considering green-start on another slice sufficient to suppress it.
    let (pipeline, clock) = alarm_pipeline(json!({"green": {"provider": "claude"}})).await;
    pipeline.gate(1);
    pipeline.append(json!({"event": "green-start", "role": "green", "slice": 2}));
    expect_alarm(
        &pipeline,
        &clock,
        "green-late",
        (299, 300),
        || {},
        json!({"slice": 1}),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_red_ahead_begins_when_red_crosses_the_two_slice_limit() {
    // why: spec §5, green at slice 1 allows red through 3, but not 4.
    // catches: >= instead of >, comparing red with ahead_max alone, or W7 firing the same alarm twice.
    let (pipeline, clock) = alarm_pipeline(json!({"red": {"provider": "claude"}})).await;
    pipeline.gate(1);
    pipeline.append(json!({"event":"green-done", "role":"green", "slice":1}));
    pipeline.gate(2);
    pipeline.gate(3);
    expect_alarm(
        &pipeline,
        &clock,
        "red-ahead",
        (10, 10),
        || pipeline.gate(4),
        json!({"slice": 4}),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_reviewer_late_begins_on_the_third_green_completion() {
    // why: spec §5, a second completion is quiet and the third alarms.
    // catches: > instead of >=, or counting gate-ok as a completion.
    let (pipeline, clock) = alarm_pipeline(json!({"reviewer:rhea": {"provider": "claude"}})).await;
    for slice in 1..=2 {
        pipeline.gate(slice);
        pipeline.append(json!({"event":"green-done", "role":"green", "slice":slice}));
    }
    pipeline.gate(3);
    expect_alarm(
        &pipeline,
        &clock,
        "reviewer-late",
        (10, 10),
        || pipeline.append(json!({"event":"green-done", "role":"green", "slice":3})),
        json!({"role": "reviewer:rhea"}),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_role_cold_begins_strictly_after_window_plus_grace() {
    // why: spec §5, 270 + 60 = 330 s is still within grace, 331 is past it.
    // catches: adding no grace, using >=, or using the main Claude window.
    let (pipeline, clock) = alarm_pipeline(json!({"red": {"provider": "codex"}})).await;
    expect_alarm(
        &pipeline,
        &clock,
        "role-cold",
        (330, 331),
        || {},
        json!({"role": "red"}),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_event_appends_one_json_line_and_refuses_a_worker_steer() {
    // why: spec §4, preserve prior bytes, write one full record, and keep
    // rejected steering out of the log.
    // catches: truncation, a literal newline in a note, double append, or
    // accepting steer with a regular role.
    let pipeline = Pipeline::new(json!({
        "red": {"provider": "codex"}, "green": {"provider": "codex"}
    }));
    pipeline.gate(1);
    let before = std::fs::read_to_string(&pipeline.log).unwrap();
    let worker = pipeline.caller(codex());
    worker
        .pipeline_event(PipelineEventRequest {
            pipeline: PIPELINE.into(),
            role: "green".into(),
            kind: "green-start".into(),
            slice: 1,
            note: Some("starting\nwith a note".into()),
        })
        .unwrap();
    let after = std::fs::read_to_string(&pipeline.log).unwrap();
    let appended = after
        .strip_prefix(&before)
        .and_then(|line| line.strip_suffix('\n'));
    let row = appended.and_then(|line| serde_json::from_str::<Value>(line).ok());
    let refused = worker.pipeline_event(PipelineEventRequest {
        pipeline: PIPELINE.into(),
        role: "red".into(),
        kind: "steer".into(),
        slice: 1,
        note: None,
    });
    let after_refusal = std::fs::read_to_string(&pipeline.log).unwrap();
    assert_eq!(
        (
            appended.map(|line| line.lines().count()),
            row.map(|row| json!([row["event"], row["role"], row["slice"], row["note"]])),
            refused.is_err(),
            after_refusal
        ),
        (
            Some(1),
            Some(json!(["green-start", "green", 1, "starting\nwith a note"])),
            true,
            after
        ),
    );
}

#[tokio::test(start_paused = true)]
async fn pipeline_event_refuses_wrong_roles_before_appending() {
    // why: role attribution drives progress and alarms, so an invalid pair cannot reach the log.
    // catches: checking that a role exists while allowing it to log another role's progress.
    let pipeline = Pipeline::new(json!({
        "red":{"provider":"codex"}, "green":{"provider":"codex"},
        "reviewer:rhea":{"provider":"codex"}
    }));
    let worker = pipeline.caller(codex());
    for (caller, kind, correct, wrong) in [
        (&worker, "green-start", "green", "red"),
        (&worker, "green-done", "green", "reviewer:rhea"),
        (&worker, "whitebox-inline", "red", "green"),
        (&worker, "review-done", "reviewer:rhea", "red"),
        (
            &pipeline.orchestrator,
            "pipeline-built",
            "orchestrator",
            "red",
        ),
        (
            &pipeline.orchestrator,
            "pipeline-built",
            "orchestrator",
            "green",
        ),
    ] {
        let written = emit(caller, correct, kind, 1).unwrap();
        assert_eq!(written["role"], correct);
        let before = std::fs::read_to_string(&pipeline.log).unwrap();
        assert!(emit(caller, wrong, kind, 1).is_err(), "{wrong} sent {kind}");
        assert_eq!(std::fs::read_to_string(&pipeline.log).unwrap(), before);
    }
}

#[tokio::test(start_paused = true)]
async fn pipeline_session_hold_delivers_alarms_in_pipeline_id_order() {
    // why: a batch of alarms from one hold has a stable pipeline order.
    // catches: yielding directory iteration order or sorting filenames that still include .json.
    let roles = json!({"red":{"provider":"codex"}});
    let pipeline = Pipeline::unregistered(Arc::new(TokioClock::new(spec_instant())));
    for id in ["zulu", "alpha-next", "charlie", "alpha"] {
        pipeline.create(roles.clone(), json!({"id":id}));
    }
    pipeline.hold().await;
    pipeline.gate(3);
    let reply = timeout(POLL, pipeline.keepalive()).await.unwrap();
    let alarms = alarm_rows(&reply, "events", "red-ahead");
    let ids: Vec<_> = alarms.iter().map(|alarm| &alarm["pipeline"]).collect();
    assert_eq!(
        ids,
        [
            &json!("alpha"),
            &json!("alpha-next"),
            &json!("charlie"),
            &json!("zulu")
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn pipeline_status_shows_distinct_rows_with_live_role_progress() {
    // why: spec §6, status follows separate activity sources for each role.
    // catches: emitting one summary row, copying one role's progress or
    // window to every role, or dropping the time of a wait that found work.
    let pipeline = Pipeline::new(json!({
        "red": {"provider": "claude"},
        "green": {"provider": "codex"},
        "reviewer:rhea": {"provider": "antigravity"}
    }));
    pipeline.gate(1);
    let worker = pipeline.caller(codex());
    let waiting = wait(&worker, "green");
    let ready = async {
        sleep(Duration::from_secs(10)).await;
        pipeline.append(json!({"event":"spec-pass", "slice":1}));
    };
    let (reply, ()) = tokio::join!(timeout(POLL * 4, waiting), ready);
    pipeline.append(json!({"event":"green-start", "role":"green", "slice":1}));
    let rows = pipeline.status()["rows"].clone();
    let mut projected: Vec<_> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            json!([
                row["role"],
                row["slice"],
                row["last_event"],
                row["last_wait"],
                row["window_s"],
                row["cold"],
            ])
        })
        .collect();
    projected.sort_by(|left, right| left[0].as_str().cmp(&right[0].as_str()));
    assert_eq!(
        projected,
        [
            json!(["green", 1, "green-start", spec_instant(), 270, false]),
            json!(["red", 1, "gate-ok", null, 270, false]),
            json!(["reviewer:rhea", null, null, null, 150, false]),
        ]
    );
    assert_eq!(reply.unwrap()["next"], "act");
}

async fn assert_ledger(pipeline: &Pipeline, event: &str, subject: &Value, count: usize) {
    let path = pipeline.env.root().join("pipeline-ledger.jsonl");
    let matching = || -> Vec<Value> {
        std::fs::read_to_string(&path)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|row| row["event"] == event && row["pipeline"] == PIPELINE)
            .filter(|row| {
                subject
                    .as_object()
                    .unwrap()
                    .iter()
                    .all(|(key, value)| &row[key] == value)
            })
            .collect()
    };
    // The ledger can publish on a blocking worker after the reply.
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    let mut saved = matching();
    while saved.len() < count && std::time::Instant::now() < deadline {
        tokio::task::yield_now().await;
        saved = matching();
    }
    assert_eq!(saved.len(), count, "ledger {path:?} for {event}: {saved:?}");
}

#[tokio::test(start_paused = true)]
async fn pipeline_ledger_keeps_each_window_end_even_across_calls() {
    // why: acceptance §3, successive waits each leave independent evidence.
    // catches: retaining only the most recent window end or missing timeout
    // records when no event wakes the role.
    let pipeline = Pipeline::new(json!({"red": {"provider": "codex"}}));
    let worker = pipeline.caller(codex());
    for _ in 0..2 {
        let _ = timeout(Duration::from_secs(271), wait(&worker, "red")).await;
    }
    assert_ledger(&pipeline, "window-end", &json!({"role": "red"}), 2).await;
}

fn pipeline_record_lock(pipeline: &Pipeline) -> Option<crate::store::WatchLock> {
    let store = crate::store::Store::new(pipeline.env.root().join("pipelines"));
    store
        .try_lock_watch(&crate::WatchId::parse(PIPELINE).unwrap())
        .unwrap()
}

async fn poll_wait_once<F: Future>(
    mut waiting: std::pin::Pin<&mut F>,
) -> std::task::Poll<F::Output> {
    std::future::poll_fn(|cx| std::task::Poll::Ready(waiting.as_mut().poll(cx))).await
}

#[tokio::test(start_paused = true)]
async fn pipeline_two_waits_record_window_end_during_a_contended_event() {
    // why: S1, both roles must record their return even when a writer owns the record at expiry.
    // catches: giving up at the deadline, waiting another full poll after the retry window,
    // waking only one role, or blocking the async executor.
    let pipeline = Pipeline::new(json!({
        "green":{"provider":"codex"}, "red":{"provider":"codex"}
    }));
    let green = pipeline.caller(codex());
    let red = pipeline.caller(codex());
    let green_wait = green.wait_turn(WaitTurnRequest {
        pipeline: PIPELINE.into(),
        role: "green".into(),
    });
    let red_wait = red.wait_turn(WaitTurnRequest {
        pipeline: PIPELINE.into(),
        role: "red".into(),
    });
    tokio::pin!(green_wait, red_wait);
    assert!(poll_wait_once(green_wait.as_mut()).await.is_pending());
    assert!(poll_wait_once(red_wait.as_mut()).await.is_pending());

    let log = File::options().write(true).open(&pipeline.log).unwrap();
    log.lock().unwrap();
    let writer = pipeline.caller(codex());
    let event = tokio::task::spawn_blocking(move || emit(&writer, "green", "rotate", 1));
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while pipeline_record_lock(&pipeline).is_some() {
        assert!(
            std::time::Instant::now() < deadline,
            "pipeline_event never took the record lock"
        );
        tokio::task::yield_now().await;
    }

    tokio::time::advance(Duration::from_secs(270)).await;
    assert!(poll_wait_once(green_wait.as_mut()).await.is_pending());
    assert!(poll_wait_once(red_wait.as_mut()).await.is_pending());
    tokio::time::advance(Duration::from_millis(1500)).await;
    assert!(poll_wait_once(green_wait.as_mut()).await.is_pending());
    assert!(poll_wait_once(red_wait.as_mut()).await.is_pending());
    drop(log);
    assert_eq!(event.await.unwrap().unwrap()["event"], "rotate");

    let (green_reply, red_reply) = timeout(Duration::from_secs(1), async {
        tokio::join!(green_wait, red_wait)
    })
    .await
    .unwrap();
    let status = pipeline.status();
    let rows = status["rows"].as_array().unwrap();
    for (role, reply, row) in [
        ("green", green_reply, &rows[0]),
        ("red", red_reply, &rows[1]),
    ] {
        assert_eq!(reply.unwrap()["next"], "call wait_turn again");
        assert_eq!(row["role"], role);
        assert_eq!(row["last_return"], json!(pipeline.env.clock.now()));
        assert_ledger(&pipeline, "window-end", &json!({"role": role}), 1).await;
    }
}

#[tokio::test(start_paused = true)]
async fn pipeline_window_end_stops_retrying_a_busy_record_at_the_deadline() {
    // why: S4, Codex's 270 s window leaves 10 s to record its return.
    // why: checkpoint 6c, a missed window end must be visible while the record is still locked.
    // catches: returning early or late, or leaving the failed window end in stderr only.
    let pipeline = Pipeline::new(json!({"red":{"provider":"codex"}}));
    let worker = pipeline.caller(codex());
    let started = Instant::now();
    let waiting = wait(&worker, "red");
    tokio::pin!(waiting);
    assert!(poll_wait_once(waiting.as_mut()).await.is_pending());

    tokio::time::advance(Duration::from_secs(269)).await;
    let lock = pipeline_record_lock(&pipeline).unwrap();
    let store = crate::store::Store::new(pipeline.env.root().join("pipelines"));
    let ledger_lock = store.lock().unwrap();
    let holder = async {
        sleep(Duration::from_secs(30)).await;
        drop(lock);
    };
    let bounded_wait = async {
        let deadline = started + Duration::from_secs(280);
        let reply = tokio::time::timeout_at(deadline + Duration::from_millis(20), waiting)
            .await
            .expect("wait_turn exceeded the finishing deadline");
        assert!(Instant::now() >= deadline, "wait_turn cut the grace short");
        assert_eq!(reply["next"], "call wait_turn again");
        assert_eq!(reply["cache"]["interval_s"], 270);
        assert!(pipeline_record_lock(&pipeline).is_none());
        assert_ledger(
            &pipeline,
            "window-end-record-failed",
            &json!({
                "role": "red",
                "slice": null,
                "ts": pipeline.env.clock.now(),
                "reason": "record lock unavailable",
            }),
            1,
        )
        .await;
    };
    tokio::join!(bounded_wait, holder);
    drop(ledger_lock);

    assert_eq!(pipeline.status()["rows"][0]["last_return"], Value::Null);
    assert_ledger(&pipeline, "window-end", &json!({"role": "red"}), 0).await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_immediate_retry_keeps_role_cold_quiet_after_unrecorded_return() {
    // why: S4 and D8, the next wait's role lock protects a caller whose last return was lost.
    // catches: extending the deadline after a late wake or alarming before retry admission.
    let clock = Arc::new(ManualClock::new(spec_instant()));
    let pipeline = Pipeline::with_clock(
        clock.clone(),
        json!({"green":{"provider":"codex"}, "red":{"provider":"codex"}}),
    );
    let worker = pipeline.caller(codex());
    let first = wait(&worker, "red");
    tokio::pin!(first);
    assert!(poll_wait_once(first.as_mut()).await.is_pending());

    let lock = pipeline_record_lock(&pipeline).unwrap();
    tokio::time::advance(Duration::from_secs(274)).await;
    let reply = timeout(Duration::from_millis(6_020), first)
        .await
        .expect("wait_turn did not return while the record was locked");
    assert_eq!(reply["next"], "call wait_turn again");

    let retry = wait(&worker, "red");
    tokio::pin!(retry);
    assert!(poll_wait_once(retry.as_mut()).await.is_pending());
    drop(lock);
    // Drive wall time past the 270 s window plus 60 s of grace without polling the retry.
    clock.set(spec_instant().plus_secs(331));
    let status = pipeline.status();
    assert_eq!(status["rows"][1]["last_wait"], json!(spec_instant()));
    assert_eq!(status["rows"][1]["last_return"], Value::Null);
    assert_eq!(status["rows"][1]["cold"], false);
    let alarms: Vec<_> = status["alarms"]
        .as_array()
        .unwrap()
        .iter()
        .map(|alarm| (&alarm["kind"], &alarm["role"]))
        .collect();
    assert_eq!(alarms, [(&json!("role-cold"), &json!("green"))]);
}

#[tokio::test(start_paused = true)]
async fn pipeline_due_turn_retries_a_busy_record_at_admission() {
    // why: D1 and S1, a due turn should survive short contention without one full poll of delay.
    // catches: sleeping for OUTBOX_POLL after the first contention at admission.
    let pipeline = Pipeline::new(json!({"green":{"provider":"codex"}}));
    pipeline.gate(1);
    pipeline.append(json!({"event":"spec-pass","slice":1}));
    let lock = pipeline_record_lock(&pipeline).unwrap();
    let worker = pipeline.caller(codex());
    let waiting = wait(&worker, "green");
    tokio::pin!(waiting);
    assert!(poll_wait_once(waiting.as_mut()).await.is_pending());
    tokio::time::advance(Duration::from_millis(100)).await;
    drop(lock);
    let reply = timeout(Duration::from_secs(1), waiting).await.unwrap();
    assert_eq!(reply["next"], "act");
    assert_eq!(reply["event"]["slice"], 1);
}

#[tokio::test(start_paused = true)]
async fn pipeline_reviewer_blocked_at_admission_does_not_alarm() {
    // why: S1, the active role lock witnesses a wait even before last_wait can be saved.
    // catches: alarming based on the missing last_wait alone when status wins the record lock.
    let pipeline = Pipeline::new(json!({
        "reviewer:waiting":{"provider":"codex"}, "reviewer:absent":{"provider":"codex"}
    }));
    let lock = pipeline_record_lock(&pipeline).unwrap();
    let worker = pipeline.caller(codex());
    let waiting = wait(&worker, "reviewer:waiting");
    tokio::pin!(waiting);
    assert!(poll_wait_once(waiting.as_mut()).await.is_pending());
    for slice in 1..=3 {
        pipeline.append(json!({"event":"green-done","slice":slice}));
    }
    drop(lock);
    let status = pipeline.status();
    let reviewers: Vec<_> = status["alarms"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|alarm| alarm["kind"] == "reviewer-late")
        .map(|alarm| &alarm["role"])
        .collect();
    assert_eq!(reviewers, [&json!("reviewer:absent")]);
    let reply = timeout(Duration::from_secs(1), waiting).await.unwrap();
    assert_eq!(reply["next"], "act");
    assert_eq!(reply["event"]["slice"], 3);
}

#[tokio::test(start_paused = true)]
async fn pipeline_turn_cursor_survives_windows_and_delivers_each_turn_once() {
    // why: D1, eligible events can arrive when the role has no call in flight.
    // catches: W2 taking a fresh log baseline on each call or replaying an act.
    for prior_window in [false, true] {
        let pipeline = Pipeline::unregistered(Arc::new(TokioClock::new(spec_instant())));
        pipeline.append(json!({"event":"steer", "role":"green", "slice":99}));
        pipeline.create(json!({"green":{"provider":"codex"}}), json!({}));
        let worker = pipeline.caller(codex());
        if prior_window {
            let quiet = timeout(Duration::from_secs(271), wait(&worker, "green"))
                .await
                .unwrap();
            assert_eq!(quiet["next"], "call wait_turn again", "{quiet}");
        }
        pipeline.gate(1);
        let pass = json!({"event":"spec-pass", "slice":1});
        pipeline.append(pass.clone());
        let reply = timeout(POLL, wait(&worker, "green")).await;
        assert!(reply.is_ok(), "ready turn went missing between calls");
        let reply = reply.unwrap();
        assert_eq!(
            (reply["next"].clone(), reply["event"].clone()),
            (json!("act"), pass)
        );

        let next_process = pipeline.caller(codex());
        let repeat = timeout(POLL * 2, wait(&next_process, "green")).await;
        assert!(
            repeat.is_err(),
            "a new process replayed the consumed turn: {repeat:?}"
        );
    }
}

fn emit(vigil: &Vigil, role: &str, kind: &str, slice: u64) -> Result<Value, crate::VigilError> {
    vigil.pipeline_event(PipelineEventRequest {
        pipeline: PIPELINE.into(),
        role: role.into(),
        kind: kind.into(),
        slice,
        note: None,
    })
}

#[tokio::test(start_paused = true)]
async fn pipeline_creator_steer_appends_one_line_and_wakes_its_target() {
    // why: D3, the creator's persisted session key authorizes a steer.
    // catches: W8 refusing all steers and W11 omitting green's steer turn.
    for (target, other) in [("red", "green"), ("green", "red")] {
        let pipeline = Pipeline::new(json!({
            "red": {"provider":"codex"}, "green":{"provider":"codex"}
        }));
        let creator = pipeline.caller(claude("orchestrator"));
        expect_turn(
            &pipeline,
            target,
            || {
                emit(&creator, other, "steer", 1).unwrap();
            },
            || {
                let before = std::fs::read_to_string(&pipeline.log).unwrap();
                emit(&creator, target, "steer", 1).unwrap();
                let after = std::fs::read_to_string(&pipeline.log).unwrap();
                let appended = after
                    .strip_prefix(&before)
                    .unwrap()
                    .strip_suffix('\n')
                    .unwrap();
                assert_eq!(appended.lines().count(), 1, "{appended}");
                let row: Value = serde_json::from_str(appended).unwrap();
                assert_eq!(row["role"], target);
            },
            "steer",
            Some(1),
        )
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn pipeline_reviewer_turn_advances_relative_to_last_review_and_configured_lag() {
    // why: D4, successive review batches count from the last reviewed slice.
    // catches: W11 waking only on the first batch and W9 using the default lag.
    for lag in [2, 3] {
        let pipeline = Pipeline::unregistered(Arc::new(TokioClock::new(spec_instant())));
        pipeline.create(
            json!({"reviewer:rhea":{"provider":"codex"}}),
            json!({"reviewer_lag":lag}),
        );
        for slice in 1..=lag {
            pipeline.append(json!({"event":"green-done", "role":"green", "slice":slice}));
        }
        let reviewer = pipeline.caller(codex());
        let reply = timeout(POLL, wait(&reviewer, "reviewer:rhea"))
            .await
            .unwrap();
        assert_eq!(reply["event"]["slice"], lag, "{reply}");
        emit(&reviewer, "reviewer:rhea", "review-done", lag).unwrap();
        expect_turn(
            &pipeline,
            "reviewer:rhea",
            || {
                for slice in (lag + 1)..(lag * 2) {
                    pipeline.append(json!({"event":"green-done", "role":"green", "slice":slice}));
                }
            },
            || pipeline.append(json!({"event":"green-done", "role":"green", "slice":lag * 2})),
            "green-done",
            Some(lag * 2),
        )
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn pipeline_reviewer_gets_the_slice_zero_built_event_once_after_a_review() {
    // why: the final two of five slices cannot reach the next review batch at slice six.
    // catches: treating the pipeline-wide slice zero as already reviewed or replaying its receipt.
    let pipeline = Pipeline::unregistered(Arc::new(TokioClock::new(spec_instant())));
    pipeline.create(
        json!({"green":{"provider":"codex"}, "reviewer:rhea":{"provider":"codex"}}),
        json!({"reviewer_lag":3}),
    );
    let worker = pipeline.caller(codex());
    for slice in 1..=3 {
        emit(&worker, "green", "green-done", slice).unwrap();
    }
    let first = timeout(POLL, wait(&worker, "reviewer:rhea")).await.unwrap();
    assert_eq!(first["event"]["slice"], 3);
    emit(&worker, "reviewer:rhea", "review-done", 3).unwrap();
    for slice in 4..=5 {
        emit(&worker, "green", "green-done", slice).unwrap();
    }
    expect_turn(
        &pipeline,
        "reviewer:rhea",
        || {},
        || {
            emit(&pipeline.orchestrator, "orchestrator", "pipeline-built", 0).unwrap();
        },
        "pipeline-built",
        Some(0),
    )
    .await;
    let next = timeout(Duration::from_secs(271), wait(&worker, "reviewer:rhea"))
        .await
        .unwrap();
    assert_eq!(next["next"], "call wait_turn again");
}

#[tokio::test(start_paused = true)]
async fn pipeline_reviewer_skips_built_at_an_already_reviewed_positive_slice() {
    // why: an explicit final slice that has already been reviewed adds no work.
    // catches: using the delivery receipt as the only check for every built event.
    let pipeline = Pipeline::new(json!({"reviewer:rhea":{"provider":"codex"}}));
    for slice in 1..=3 {
        pipeline.append(json!({"event":"green-done","slice":slice}));
    }
    let worker = pipeline.caller(codex());
    let first = timeout(POLL, wait(&worker, "reviewer:rhea")).await.unwrap();
    assert_eq!(first["event"]["slice"], 3);
    emit(&worker, "reviewer:rhea", "review-done", 3).unwrap();
    emit(&pipeline.orchestrator, "orchestrator", "pipeline-built", 3).unwrap();

    let next = timeout(Duration::from_secs(271), wait(&worker, "reviewer:rhea"))
        .await
        .unwrap();
    assert_eq!(next["next"], "call wait_turn again");
}

#[tokio::test(start_paused = true)]
async fn pipeline_green_skips_a_slice_started_by_hand_after_green_late() {
    // why: S2, a manual handoff after an alarm advances green to the next unfinished slice.
    // catches: replaying the prior queued green turn or marking a new turn delivered on scan.
    let pipeline = Pipeline::new(json!({"green":{"provider":"codex"}}));
    let worker = pipeline.caller(codex());
    pipeline.gate(1);
    pipeline.append(json!({"event":"spec-pass","slice":1}));
    tokio::time::advance(Duration::from_secs(300)).await;
    let status = pipeline.status();
    assert_eq!(status["alarms"][0]["kind"], "green-late");
    assert_eq!(status["alarms"][0]["slice"], 1);

    emit(&worker, "green", "green-start", 1).unwrap();
    emit(&worker, "green", "green-done", 1).unwrap();
    pipeline.gate(2);
    pipeline.append(json!({"event":"spec-pass","slice":2}));
    let (reply, uncommitted) = timeout(
        POLL,
        worker.wait_turn_uncommitted(WaitTurnRequest {
            pipeline: PIPELINE.into(),
            role: "green".into(),
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reply["event"]["slice"], 2);
    drop(uncommitted.expect("an act carries a delivery to commit"));
    let reply = timeout(POLL, wait(&worker, "green")).await.unwrap();
    assert_eq!(reply["next"], "act");
    assert_eq!(reply["event"]["slice"], 2);
}

#[tokio::test(start_paused = true)]
async fn pipeline_reviewer_skips_the_batch_reviewed_after_reviewer_late() {
    // why: S2 and D4, a completed manual review moves the lag threshold forward.
    // catches: replaying the prior batch, or requiring completion exactly at the lag threshold.
    let pipeline = Pipeline::new(json!({"reviewer:rhea":{"provider":"codex"}}));
    for slice in 1..=3 {
        pipeline.append(json!({"event":"green-done","slice":slice}));
    }
    let status = pipeline.status();
    assert_eq!(status["alarms"][0]["kind"], "reviewer-late");
    assert_eq!(status["alarms"][0]["role"], "reviewer:rhea");

    let worker = pipeline.caller(codex());
    emit(&worker, "reviewer:rhea", "review-done", 3).unwrap();
    for slice in [4, 5, 7] {
        pipeline.append(json!({"event":"green-done","slice":slice}));
    }
    let reply = timeout(POLL, wait(&worker, "reviewer:rhea")).await.unwrap();
    assert_eq!(reply["next"], "act");
    assert_eq!(reply["event"]["slice"], 7);
}

#[tokio::test(start_paused = true)]
async fn pipeline_red_waits_for_a_new_slot_after_red_advances_by_hand() {
    // why: S2, a freed slot stops being actionable when red refills the lead.
    // catches: replaying a vacancy from the previous lead, even after green opens a new one.
    let pipeline = Pipeline::new(json!({"red":{"provider":"codex"}}));
    pipeline.gate(1);
    pipeline.gate(2);
    pipeline.append(json!({"event":"green-done","slice":1}));
    assert_eq!(pipeline.status()["rows"][0]["slice"], 2);

    pipeline.gate(3);
    expect_turn(
        &pipeline,
        "red",
        || {},
        || pipeline.append(json!({"event":"green-done","slice":2})),
        "green-done",
        Some(2),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_steer_between_gates_and_green_done_keeps_the_next_slice() {
    // why: S2, a steer committed after slice 2's gates advances only the recovery cursor.
    // catches: reusing the steer cursor as a cutoff for gates and replaying a hand-started slice.
    let pipeline = Pipeline::new(json!({"green":{"provider":"codex"}}));
    let worker = pipeline.caller(codex());
    for slice in 1..=2 {
        pipeline.gate(slice);
        pipeline.append(json!({"event":"spec-pass","slice":slice}));
    }
    emit(&worker, "green", "green-start", 1).unwrap();
    let steer = emit(&pipeline.orchestrator, "green", "steer", 1).unwrap();
    let reply = timeout(POLL, wait(&worker, "green")).await.unwrap();
    assert_eq!(reply["event"], steer);

    emit(&worker, "green", "green-done", 1).unwrap();
    let reply = timeout(POLL, wait(&worker, "green")).await.unwrap();
    assert_eq!(reply["next"], "act");
    assert_eq!(reply["event"], json!({"event":"spec-pass","slice":2}));
}

#[tokio::test(start_paused = true)]
async fn pipeline_ready_baseline_slice_stays_delivered_after_later_gate_ok() {
    // why: S2 and D1, an already-ready slice belongs to the admission baseline.
    // catches: offering baseline gates when a later duplicate gate-ok wakes a fresh scan.
    let pipeline = Pipeline::unregistered(Arc::new(TokioClock::new(spec_instant())));
    pipeline.gate(1);
    pipeline.append(json!({"event":"spec-pass","slice":1}));
    pipeline.create(json!({"green":{"provider":"codex"}}), json!({}));
    pipeline.gate(1);
    expect_turn(
        &pipeline,
        "green",
        || pipeline.gate(2),
        || {
            pipeline.append(json!({"event":"green-done","slice":1}));
            pipeline.append(json!({"event":"spec-pass","slice":2}));
        },
        "spec-pass",
        Some(2),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_active_reviewer_suppresses_reviewer_late() {
    // why: spec §5, a reviewer watching for the third completion is on pace.
    // catches: W6 alarming at the lag even though the reviewer is waiting.
    let (pipeline, _) = alarm_pipeline(json!({"reviewer:rhea":{"provider":"codex"}})).await;
    let worker = pipeline.caller(codex());
    let waiting = wait(&worker, "reviewer:rhea");
    tokio::pin!(waiting);
    let pending = timeout(POLL * 2, &mut waiting).await;
    assert!(
        pending.is_err(),
        "reviewer must be blocked before completion: {pending:?}"
    );
    for slice in 1..=3 {
        pipeline.append(json!({"event":"green-done", "role":"green", "slice":slice}));
    }
    let (turn, alarm) = tokio::join!(
        timeout(POLL + Duration::from_millis(1), waiting),
        timeout(POLL * 2, pipeline.keepalive()),
    );
    assert_eq!(turn.unwrap()["event"]["slice"], 3);
    assert!(
        alarm.is_err(),
        "active reviewer interrupted the hold: {alarm:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn pipeline_role_cold_uses_wait_return_or_own_event_and_skips_a_blocked_role() {
    // why: D8, the inactivity clock runs from the last role activity.
    // catches: W3 measuring only from creation, counting only wait start,
    // ignoring role events, or alarming while a role is blocked.
    for own_event in [false, true] {
        let role = if own_event { "green" } else { "red" };
        let (pipeline, clock) = alarm_pipeline(json!({(role):{"provider":"codex"}})).await;
        let worker = pipeline.caller(codex());
        let waiting = wait(&worker, role);
        tokio::pin!(waiting);
        let pending = timeout(POLL * 2, &mut waiting).await;
        assert!(pending.is_err(), "{role} should be blocked: {pending:?}");
        clock.set(spec_instant().plus_secs(500));
        let (blocked, alarm) = tokio::join!(
            timeout(POLL * 2, &mut waiting),
            timeout(POLL * 2, pipeline.keepalive()),
        );
        assert!(
            blocked.is_err(),
            "{role} returned before its window: {blocked:?}"
        );
        assert!(alarm.is_err(), "blocked {role} was called cold: {alarm:?}");

        let returned = timeout(Duration::from_secs(270), waiting).await.unwrap();
        assert_eq!(returned["next"], "call wait_turn again", "{returned}");
        let mut last_activity = 500;
        if own_event {
            last_activity += 200;
            clock.set(spec_instant().plus_secs(last_activity));
            emit(&worker, "green", "green-start", 1).unwrap();
        }
        expect_alarm(
            &pipeline,
            &clock,
            "role-cold",
            (last_activity + 330, last_activity + 331),
            || {},
            json!({"role":role}),
        )
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn pipeline_green_late_uses_gate_time_and_suppresses_a_started_slice() {
    // why: D6, a valid green-start satisfies its own gate and the clock for
    // another gate is anchored to that gate's timestamp or first-seen mtime.
    // catches: W4 ignoring green-start and W5 timing from pipeline creation.
    for timestamped in [false, true] {
        let (pipeline, clock) = alarm_pipeline(json!({"green":{"provider":"codex"}})).await;
        pipeline.gate(1);
        let keeping = pipeline.keepalive();
        tokio::pin!(keeping);
        let initial = timeout(POLL * 2, &mut keeping).await;
        assert!(
            initial.is_err(),
            "initial gate was already overdue: {initial:?}"
        );
        clock.set(spec_instant().plus_secs(200));
        emit(&pipeline.caller(codex()), "green", "green-start", 1).unwrap();
        clock.set(spec_instant().plus_secs(300));
        let quiet = timeout(POLL * 2, keeping).await;
        assert!(
            quiet.is_err(),
            "green-start failed to suppress green-late: {quiet:?}"
        );

        clock.set(spec_instant().plus_secs(1000));
        // Refresh green at the new boundary without starting the gated slice.
        pipeline.append(json!({"event":"green-done", "role":"green", "slice":1}));
        if timestamped {
            pipeline
                .append(json!({"event":"gate-ok", "slice":2, "ts":spec_instant().plus_secs(1000)}));
            clock.set(spec_instant().plus_secs(1010));
            pipeline.append(json!({"event":"spec-pass", "slice":2}));
        } else {
            pipeline.gate(2);
        }
        expect_alarm(
            &pipeline,
            &clock,
            "green-late",
            (1299, 1300),
            || {},
            json!({"slice":2}),
        )
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn pipeline_custom_ahead_and_green_start_limits_control_alarms() {
    // why: spec §1, both limits are part of create.
    // catches: W9 hard-coding either the two-slice lead or the 300 s grace.
    let clock = Arc::new(ManualClock::new(spec_instant()));
    let ahead = Pipeline::unregistered(clock.clone());
    ahead.create(json!({"red":{"provider":"codex"}}), json!({"ahead_max":1}));
    ahead.hold().await;
    ahead.gate(1);
    expect_alarm(
        &ahead,
        &clock,
        "red-ahead",
        (10, 10),
        || ahead.gate(2),
        json!({"slice":2}),
    )
    .await;

    clock.set(spec_instant());
    let late = Pipeline::unregistered(clock.clone());
    late.create(
        json!({"green":{"provider":"codex"}}),
        json!({"green_start_s":120}),
    );
    late.hold().await;
    late.gate(1);
    expect_alarm(
        &late,
        &clock,
        "green-late",
        (119, 120),
        || {},
        json!({"slice":1}),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_done_and_expired_records_stop_raising_alarms() {
    // why: spec gate G12, a closed pipeline no longer monitors its slice log.
    // catches: scanning live and closed records identically.
    for explicit in [true, false] {
        let clock = Arc::new(ManualClock::new(spec_instant()));
        let pipeline = Pipeline::with_clock(clock.clone(), json!({"red":{"provider":"codex"}}));
        if explicit {
            pipeline
                .orchestrator
                .pipeline_done(PipelineRequest {
                    pipeline: PIPELINE.into(),
                })
                .unwrap();
            clock.set(spec_instant().plus_secs(331));
        } else {
            clock.set(spec_instant().plus_secs(7 * 24 * 60 * 60));
        }
        pipeline.hold().await;
        for slice in 1..=3 {
            pipeline.gate(slice);
        }
        let inactive = timeout(POLL * 2, pipeline.keepalive()).await;
        assert!(
            inactive.is_err(),
            "done or expired pipeline interrupted the hold: {inactive:?}"
        );
        let ledger = pipeline.env.root().join("pipeline-ledger.jsonl");
        assert!(
            std::fs::read_to_string(ledger)
                .unwrap_or_default()
                .is_empty()
        );
    }

    let (open, clock) = alarm_pipeline(json!({"red":{"provider":"codex"}})).await;
    open.gate(1);
    open.gate(2);
    expect_alarm(
        &open,
        &clock,
        "red-ahead",
        (10, 10),
        || open.gate(3),
        json!({"slice":3}),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pipeline_wait_turn_does_not_create_a_watch() {
    // why: spec gate G13, role blocking must leave real watch coverage alone.
    // catches: implementing a role wait by registering a hidden or visible hold.
    let (pipeline, _) = alarm_pipeline(json!({"green":{"provider":"codex"}})).await;
    let worker = pipeline.caller(codex());
    let waiting = wait(&worker, "green");
    tokio::pin!(waiting);
    let pending = timeout(POLL * 2, &mut waiting).await;
    assert!(pending.is_err(), "no active wait to inspect: {pending:?}");

    let watches: Vec<_> = worker
        .list()
        .await
        .unwrap()
        .into_iter()
        .map(|watch| watch.id)
        .collect();
    let board: Vec<_> = worker
        .board()
        .await
        .holds
        .into_iter()
        .map(|hold| hold.id)
        .collect();
    assert_eq!(watches, [crate::WatchId::parse("watchdog-main").unwrap()]);
    assert_eq!(board, ["watchdog-main"]);

    pipeline.gate(1);
    pipeline.append(json!({"event":"spec-pass", "slice":1}));
    let (reply, hold) = tokio::join!(
        timeout(POLL + Duration::from_millis(1), waiting),
        timeout(POLL * 2, pipeline.keepalive()),
    );
    assert_eq!(reply.unwrap()["next"], "act");
    assert!(
        hold.is_err(),
        "a role turn interrupted the session hold: {hold:?}"
    );
}
