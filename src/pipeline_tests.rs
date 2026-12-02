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
        orchestrator
            .pipeline_create(
                serde_json::from_value::<PipelineCreateRequest>(json!({
                    "id": PIPELINE, "feature": "watchdog", "slice_log": log, "roles": roles
                }))
                .unwrap(),
            )
            .unwrap();

        Self {
            env,
            log,
            projects,
            orchestrator,
        }
    }

    fn append(&self, row: Value) {
        append_file(&self.log, &format!("{row}\n"));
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
    // catches: using keepalive's 270 s window for every provider, using the
    // creator's transcript, trusting the provider default over a measured 5m,
    // or reporting the right interval while returning early or blocking longer.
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
            170,
        ),
        (
            "reviewer:long",
            "claude",
            claude("own-long"),
            Some((900, 0)),
            "1h",
            "claude-transcript",
            3300,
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
            "1h",
            "default",
            3300,
        ),
    ];
    for (role, provider, agent, write, ttl, source, seconds) in cases {
        let pipeline =
            Pipeline::new(json!({(role): {"provider": provider, "thread": "role-thread"}}));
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
        let vigil = pipeline
            .env
            .another_process()
            .with_agent_env(agent)
            .with_session_key(Some("role-thread".into()));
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

async fn expect_turn(
    pipeline: &Pipeline,
    role: &str,
    while_waiting: impl FnOnce(),
    wake: impl FnOnce(),
    event: &str,
    slice: Option<u64>,
) {
    let vigil = pipeline.env.another_process().with_agent_env(codex());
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
    // catches: only watching for green-done, or waking on a steer for green.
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
            || pipeline.append(json!({"event": "steer", "role": "green", "slice": 3})),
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
                None => pipeline.append(json!({"event":event})),
            },
            event,
            slice,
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
    assert!(initial.is_err(), "{name} woke the hold on opening: {initial:?}");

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
    assert!(reply.is_ok(), "the session hold failed to deliver {name} at its threshold");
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
    // catches: >= instead of >, or comparing red with ahead_max alone.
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
    let worker = pipeline.env.another_process().with_agent_env(codex());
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
    let worker = pipeline.env.another_process().with_agent_env(codex());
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
            json!(["red", 1, "gate-ok", null, 3300, false]),
            json!(["reviewer:rhea", null, null, null, 170, false]),
        ]
    );
    assert_eq!(reply.unwrap()["next"], "act");
}

async fn assert_ledger(pipeline: &Pipeline, event: &str, subject: &Value, count: usize) {
    let path = pipeline.env.root().join("pipeline-ledger.jsonl");
    let rows = || -> Vec<Value> {
        std::fs::read_to_string(&path)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    // The existing ledger writes on a blocking worker, separate from the reply.
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    let mut saved = rows();
    while saved.len() < count && std::time::Instant::now() < deadline {
        tokio::task::yield_now().await;
        saved = rows();
    }
    let matching: Vec<_> = saved
        .iter()
        .filter(|row| row["event"] == event && row["pipeline"] == PIPELINE)
        .filter(|row| {
            subject
                .as_object()
                .unwrap()
                .iter()
                .all(|(key, value)| &row[key] == value)
        })
        .collect();
    assert_eq!(matching.len(), count, "ledger {path:?}: {saved:?}");
}

#[tokio::test(start_paused = true)]
async fn pipeline_ledger_keeps_each_window_end_even_across_calls() {
    // why: acceptance §3, successive waits each leave independent evidence.
    // catches: retaining only the most recent window end or missing timeout
    // records when no event wakes the role.
    let pipeline = Pipeline::new(json!({"red": {"provider": "codex"}}));
    let worker = pipeline.env.another_process().with_agent_env(codex());
    for _ in 0..2 {
        let _ = timeout(Duration::from_secs(271), wait(&worker, "red")).await;
    }
    assert_ledger(&pipeline, "window-end", &json!({"role": "red"}), 2).await;
}
