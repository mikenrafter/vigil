//! Slice 7 at the CLI boundary, with synthetic provider transcripts in a private HOME.
mod common;
#[path = "usage_context_e2e/holdouts.rs"]
mod holdouts;

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use common::{Sandbox, change_watch_json, output_within, stdout_json};
use serde_json::{Value, json};
use std::{
    fs::{self, FileTimes, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::Command,
    sync::Barrier,
    time::{Duration, SystemTime},
};

const CLAUDE: &str = "00000000-0000-4000-8000-000000000001";
const CODEX: &str = "00000000-0000-4000-8000-000000000002";
const OTHER_CODEX: &str = "00000000-0000-4000-8000-000000000004";
const NEON: &str = "00000000-0000-4000-8000-000000000003";
const AGENT: &str = "abc123def456";
const CLAUDE_MODEL: &str = "claude-opus-5-5";

struct ContextRig {
    sandbox: Sandbox,
    identity: (&'static str, &'static str),
    now: DateTime<Utc>,
}

impl ContextRig {
    fn new(identity: (&'static str, &'static str)) -> Self {
        Self {
            sandbox: Sandbox::new(),
            identity,
            now: Utc::now(),
        }
    }

    fn claude() -> Self {
        Self::new(("CLAUDE_CODE_SESSION_ID", CLAUDE))
    }

    fn stamp(&self, age_s: i64) -> String {
        (self.now - TimeDelta::seconds(age_s)).to_rfc3339_opts(SecondsFormat::Secs, true)
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = self.sandbox.command();
        command
            .args(args)
            .env(self.identity.0, self.identity.1)
            .env("AGENTPACE_T3_DB", self.t3_db());
        command
    }

    fn run(&self, args: &[&str]) -> Value {
        let output = output_within(self.command(args), Duration::from_secs(20));
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        stdout_json(&output)
    }

    fn hold(&self) {
        self.run(&["hold", "--id", "work", "--orchestrator", "false"]);
        self.run(&[
            "hold",
            "add",
            "work",
            "--for",
            "none",
            "--label",
            "work-item",
        ]);
    }

    fn add_run(&self, label: &str, run: &str) {
        self.run(&[
            "hold",
            "add",
            "work",
            "--for",
            "none",
            "--label",
            label,
            "--meta",
            &format!("run={run}"),
        ]);
    }

    fn prepare_tick(&self, id: &str) {
        let path = self.sandbox.input(id);
        fs::write(&path, "before").unwrap();
        self.run(&["create", &change_watch_json(id, &path, 1)]);
        fs::write(path, "after").unwrap();
    }

    fn tick(&self, id: &str, max_s: &str) -> Value {
        self.prepare_tick(id);
        let envelope = self.run(&["keepalive", id, "--max-s", max_s]);
        assert_eq!(envelope["status"], "fired");
        envelope
    }

    fn usage(&self) -> Value {
        self.run(&["usage", "--json"])
    }

    fn claude_path(&self) -> PathBuf {
        self.sandbox
            .home()
            .join(format!(".claude/projects/project/{CLAUDE}.jsonl"))
    }

    fn claude_turn(&self, path: &Path, tokens: u64, age_s: i64, write_5m: u64, write_1h: u64) {
        let writes = write_5m + write_1h;
        append_record(
            path,
            json!({
                "type": "assistant", "timestamp": self.stamp(age_s),
                "isSidechain": path != self.claude_path(),
                "message": {"role": "assistant", "model": CLAUDE_MODEL, "usage": {
                    "input_tokens": 3000, "cache_read_input_tokens": tokens - 3000 - writes,
                    "cache_creation_input_tokens": writes, "output_tokens": 10000,
                    "cache_creation": {"ephemeral_5m_input_tokens": write_5m, "ephemeral_1h_input_tokens": write_1h}
                }}
            }),
        );
    }

    fn codex_session_path(&self, session: &str) -> PathBuf {
        self.sandbox.home().join(format!(
            ".codex/sessions/2026/12/03/rollout-2026-12-03T00-00-00-{session}.jsonl"
        ))
    }

    fn codex_path(&self) -> PathBuf {
        self.codex_session_path(CODEX)
    }

    fn codex_turn(&self, tokens: u64, window: u64) {
        self.codex_count(CODEX, tokens, Some(window));
    }

    fn codex_count(&self, session: &str, tokens: u64, window: Option<u64>) {
        let path = self.codex_session_path(session);
        append_record(
            &path,
            json!({
                "type": "event_msg", "timestamp": self.stamp(5), "payload": {
                    "type": "token_count", "info": {
                        "model_context_window": window,
                        "last_token_usage": {"input_tokens": tokens - 750, "cached_input_tokens": 50000,
                            "output_tokens": 750, "reasoning_output_tokens": 250, "total_tokens": tokens},
                        "total_token_usage": {"total_tokens": 5_000_000}
                    }
                }
            }),
        );
    }

    fn t3_db(&self) -> PathBuf {
        self.sandbox.dir.path().join("t3.sqlite")
    }

    fn neon_db(&self) -> PathBuf {
        self.sandbox
            .home()
            .join(format!(".gemini/antigravity-acp/conversations/{NEON}.db"))
    }
}

fn append_record(path: &Path, record: Value) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(file, "{record}").unwrap();
}

fn sqlite_fixture(kind: &str, path: &Path, fields: &[&str]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut command = Command::new("python3");
    command
        .arg("-c")
        .arg(include_str!("fixtures/usage_context/databases.py"))
        .arg(kind)
        .arg(path)
        .args(fields);
    let output = output_within(command, Duration::from_secs(10));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn context_advice(report: &Value) -> Vec<(&str, Option<f64>, &Value)> {
    report["advice"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let id = entry["id"].as_str()?.strip_prefix("context:")?;
            Some((id, entry["value"].as_f64(), &entry["message"]))
        })
        .collect()
}

fn thresholds(report: &Value) -> Vec<(&str, Option<f64>)> {
    context_advice(report)
        .into_iter()
        .filter(|(id, _, _)| id.ends_with(":notice") || id.ends_with(":advise"))
        .map(|(id, value, _)| (id, value))
        .collect()
}

fn reading<'a>(report: &'a Value, session: &str) -> &'a Value {
    report["context"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|row| row["session_id"] == session)
        .unwrap_or(&Value::Null)
}

#[test]
fn claude_latest_input_crosses_notice_and_advice_on_both_agent_surfaces() {
    // why: current input includes cache reads and writes, while output and accumulated turns are spend.
    // proves: CLAIM(context-claude-input), CLAIM(context-agent-delivery)
    // catches: M-220 use input alone, omit cache writes, sum the transcript, or include output.
    // catches: M-221 skip the 400k tier, merge it with 500k, or omit one agent surface.
    // reaches: when the latest assistant input crosses 400k and 500k separately, then each tier appears on its crossing.
    let rig = ContextRig::claude();
    rig.hold();
    let notice = format!("{CLAUDE}:notice");
    let advise = format!("{CLAUDE}:advise");
    for (tokens, keepalive, usage) in [
        (99_000, vec![], vec![]),
        (101_000, vec![], vec![]),
        (399_000, vec![], vec![]),
        (401_000, vec![notice.as_str()], vec![notice.as_str()]),
        (499_000, vec![], vec![notice.as_str()]),
        (
            501_000,
            vec![advise.as_str()],
            vec![notice.as_str(), advise.as_str()],
        ),
    ] {
        // 3k input + remaining cache read + 4k cache write = the specified context.
        rig.claude_turn(&rig.claude_path(), tokens, 2, 0, 4000);
        // The CLI snapshot must not consume a crossing before keepalive can deliver it.
        let snapshot = rig.usage();
        let envelope = rig.tick(&format!("claude-{tokens}"), "30");
        let count = json!(tokens);
        let expected = |ids: Vec<&str>| {
            ids.into_iter()
                .map(|id| (id.to_owned(), Some(tokens as f64)))
                .collect::<Vec<_>>()
        };
        let observed = |report: &Value| {
            let mut rows = thresholds(report)
                .into_iter()
                .map(|(id, value)| (id.to_owned(), value))
                .collect::<Vec<_>>();
            rows.sort_by(|left, right| left.0.cmp(&right.0));
            rows
        };
        let mut expected_usage = expected(usage);
        expected_usage.sort_by(|left, right| left.0.cmp(&right.0));
        let compaction_guidance = context_advice(&envelope)
            .into_iter()
            .any(|(id, _, message)| {
                id == advise
                    && message.as_str().is_some_and(|text| {
                        text.to_ascii_lowercase().contains("compact or hand off")
                    })
            });
        assert_eq!(
            (
                &reading(&snapshot, CLAUDE)["context_tokens"],
                observed(&envelope),
                observed(&snapshot),
                compaction_guidance
            ),
            (
                &count,
                expected(keepalive),
                expected_usage,
                tokens == 501_000
            ),
            "{tokens}: {snapshot} / {envelope}"
        );
    }
}

#[test]
fn codex_uses_last_token_count_and_each_recorded_context_window() {
    // why: lifetime totals and a global window warn on otherwise small turns.
    // proves: CLAIM(context-codex-window)
    // catches: M-222 use cumulative tokens, treat cached input as additional, or use one hard-coded window.
    // catches: M-232 reset remaining cache life to the full TTL on every read.
    // reaches: when the recorded window is 125k or 625k, then the first crossing is near 100k or 500k respectively.
    for (window, cases) in [
        (
            125_000,
            [
                (99_000, false),
                (101_000, true),
                (499_000, false),
                (501_000, false),
            ],
        ),
        (
            625_000,
            [
                (99_000, false),
                (101_000, false),
                (499_000, false),
                (501_000, true),
            ],
        ),
    ] {
        let rig = ContextRig::new(("CODEX_THREAD_ID", CODEX));
        rig.hold();
        let advice = format!("{CODEX}:advise");
        for (tokens, crosses) in cases {
            rig.codex_turn(tokens, window);
            let envelope = rig.tick(&format!("codex-{tokens}"), "30");
            let snapshot = rig.usage();
            let count = json!(tokens);
            let expected = if crosses {
                vec![(advice.as_str(), Some(tokens as f64))]
            } else {
                vec![]
            };
            let codex = reading(&snapshot, CODEX);
            let remaining_from_turn = codex["cache_expires_in_s"]
                .as_u64()
                .is_some_and(|s| (275..=295).contains(&s));
            assert_eq!(
                (
                    thresholds(&envelope),
                    &codex["context_tokens"],
                    &codex["cache_ttl_s"],
                    remaining_from_turn
                ),
                (expected, &count, &json!(300), true),
                "{tokens}/{window}: {snapshot} / {envelope}"
            );
        }
    }
}

#[test]
fn neon_uses_latest_db_context_and_names_the_fresh_agent_rule() {
    // why: gen_metadata's current context is independent of its usage counter and historical peak.
    // proves: CLAIM(context-neon-rule)
    // catches: M-223 use usage fields or historical maximum, reuse Claude's threshold, or tell Neon to compact.
    // catches: M-232 reset remaining cache life to the full TTL on every read.
    // reaches: when the latest context drops from an older 501k row to 99k and climbs, then 101k alone triggers advice.
    let rig = ContextRig::new(("ANTIGRAVITY_CONVERSATION_ID", NEON));
    rig.hold();
    let path = rig.neon_db();
    sqlite_fixture("neon", &path, &["1", "501000"]);
    let id = format!("{NEON}:advise");
    let rule = json!(
        "context: this session (Antigravity) at 101k ≥ 100k — Start a fresh agent. Its cache lasts about 4–5 min, so a long context re-reads uncached each turn."
    );
    for (idx, tokens, crosses) in [
        (2, 99_000, false),
        (3, 101_000, true),
        (4, 499_000, false),
        (5, 501_000, false),
    ] {
        sqlite_fixture("neon", &path, &[&idx.to_string(), &tokens.to_string()]);
        fs::File::open(&path)
            .unwrap()
            .set_times(FileTimes::new().set_modified(SystemTime::now() - Duration::from_secs(30)))
            .unwrap();
        let envelope = rig.tick(&format!("neon-{tokens}"), "30");
        let snapshot = rig.usage();
        let count = json!(tokens);
        let expected = if crosses {
            vec![(id.as_str(), Some(tokens as f64), &rule)]
        } else {
            vec![]
        };
        let neon = reading(&snapshot, NEON);
        let remaining_from_db_write = neon["cache_expires_in_s"]
            .as_u64()
            .is_some_and(|s| (195..=210).contains(&s));
        assert_eq!(
            (
                context_advice(&envelope),
                &neon["context_tokens"],
                &neon["cache_ttl_s"],
                remaining_from_db_write
            ),
            (expected, &count, &json!(240), true),
            "{tokens}: {snapshot} / {envelope}"
        );
    }
}

#[test]
fn a_claude_model_on_antigravity_gets_the_fresh_agent_rule_not_the_claude_tiers() {
    // why: Claude-on-Antigravity has not been shown to cache like Claude Code, so the harness decides (spec ruling 1).
    // proves: CLAIM(context-antigravity-harness)
    // catches: M-233 pick thresholds and cache clock from the model name instead of the Antigravity harness.
    // reaches: when an Antigravity conversation runs claude-opus-5-5 at 101k, then the fresh-agent rule fires and no Claude tier does.
    let rig = ContextRig::new(("ANTIGRAVITY_CONVERSATION_ID", NEON));
    rig.hold();
    let path = rig.neon_db();
    let rule = json!(
        "context: this session (Antigravity) at 101k ≥ 100k — Start a fresh agent. Its cache lasts about 4–5 min, so a long context re-reads uncached each turn."
    );
    let advise = format!("{NEON}:advise");
    for (idx, tokens, expected) in [
        (1, 99_000, vec![]),
        (2, 101_000, vec![(advise.as_str(), Some(101_000.0), &rule)]),
        (3, 501_000, vec![]),
    ] {
        sqlite_fixture(
            "neon",
            &path,
            &[&idx.to_string(), &tokens.to_string(), "claude-opus-5-5"],
        );
        let envelope = rig.tick(&format!("agy-claude-{tokens}"), "30");
        let snapshot = rig.usage();
        assert_eq!(
            (
                context_advice(&envelope),
                &reading(&snapshot, NEON)["context_tokens"],
                &reading(&snapshot, NEON)["cache_ttl_s"],
            ),
            (expected, &json!(tokens), &json!(240)),
            "{tokens}: {snapshot} / {envelope}"
        );
    }
}

#[test]
fn held_claude_subagent_crosses_independently_of_its_small_parent() {
    // why: the parent's context and an unheld sibling's context say nothing about the held sidechain.
    // proves: CLAIM(context-held-subagent)
    // catches: M-224 inspect only top-level Claude transcripts, reuse the parent count, or advise every sibling.
    // reaches: when a 30k parent owns two large sidechains and only one is held, then only that child is reported.
    let rig = ContextRig::claude();
    let parent = rig.claude_path();
    rig.claude_turn(&parent, 30_000, 2, 0, 0);
    let subagents = parent.with_extension("").join("subagents");
    rig.claude_turn(
        &subagents.join(format!("agent-{AGENT}.jsonl")),
        501_000,
        2,
        2000,
        0,
    );
    rig.claude_turn(&subagents.join("agent-decoy.jsonl"), 801_000, 2, 0, 2000);
    rig.hold();
    rig.add_run("subagent", AGENT);
    let envelope = rig.tick("child", "30");
    let snapshot = rig.usage();
    let mut entries = thresholds(&envelope);
    entries.sort_by_key(|(id, _)| *id);
    assert_eq!(
        (
            entries,
            &reading(&snapshot, CLAUDE)["context_tokens"],
            &reading(&snapshot, AGENT)["context_tokens"],
            &reading(&snapshot, AGENT)["cache_ttl_s"],
            reading(&snapshot, "decoy"),
        ),
        (
            vec![
                ("abc123def456:advise", Some(501_000.0)),
                ("abc123def456:notice", Some(501_000.0))
            ],
            &json!(30_000),
            &json!(501_000),
            &json!(300),
            &Value::Null,
        )
    );
}

#[test]
fn delegated_t3_run_and_child_thread_resolve_to_one_native_transcript() {
    // why: T3's run, application thread, and provider thread ids are different from the Codex rollout id.
    // proves: CLAIM(context-t3-provider-resolution)
    // catches: M-225 assume a T3 id is native, ignore child thread ids, duplicate aliases, or mutate the database.
    // reaches: when each reference is held alone and both are held together, then each case resolves the same large rollout.
    let run = "run:child-test";
    let thread = "thread:delegated-task:child-test";
    let expected = json!(501_000);
    for references in [vec![run], vec![thread], vec![run, thread]] {
        let rig = ContextRig::claude();
        rig.claude_turn(&rig.claude_path(), 30_000, 2, 0, 0);
        rig.codex_turn(501_000, 625_000);
        let db = rig.t3_db();
        sqlite_fixture("t3", &db, &[run, thread, CODEX, &rig.stamp(4)]);
        let before = fs::read(&db).unwrap();
        rig.hold();
        for (index, reference) in references.iter().enumerate() {
            rig.add_run(&format!("child-{index}"), reference);
        }
        let envelope = rig.tick("delegate", "30");
        let snapshot = rig.usage();
        let codex_rows = snapshot["context"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["session_id"] == CODEX)
            .count();
        assert_eq!(
            (
                thresholds(&envelope),
                &reading(&snapshot, CLAUDE)["context_tokens"],
                &reading(&snapshot, CODEX)["context_tokens"],
                codex_rows,
                fs::read(&db).unwrap() == before,
            ),
            (
                vec![(
                    "00000000-0000-4000-8000-000000000002:advise",
                    Some(501_000.0)
                )],
                &json!(30_000),
                &expected,
                1,
                true
            ),
            "{references:?}: {snapshot} / {envelope}",
        );
    }
}

#[test]
fn threshold_rearms_after_a_drop_and_keeps_notice_and_advice_separate() {
    // why: the high tier re-arms after compaction that leaves the lower tier active.
    // proves: CLAIM(context-crossing-rearm)
    // catches: M-226 advise on every return, never re-arm, or re-arm both tiers after dropping below only the upper one.
    // reaches: when 501k falls to 499k and rises again, then only the upper tier re-arms until a later drop to 399k.
    let rig = ContextRig::claude();
    rig.hold();
    let advise = format!("{CLAUDE}:advise");
    let notice = format!("{CLAUDE}:notice");
    for (step, tokens, mut expected) in [
        (1, 501_000, vec![advise.as_str(), notice.as_str()]),
        (2, 509_000, vec![]),
        (3, 499_000, vec![]),
        (4, 501_000, vec![advise.as_str()]),
        (5, 399_000, vec![]),
        (6, 401_000, vec![notice.as_str()]),
    ] {
        rig.claude_turn(&rig.claude_path(), tokens, 2, 0, 0);
        let envelope = rig.tick(&format!("rearm-{step}"), "30");
        expected.sort();
        let mut actual = thresholds(&envelope);
        actual.sort_by_key(|(id, _)| *id);
        assert_eq!(
            actual,
            expected
                .into_iter()
                .map(|id| (id, Some(tokens as f64)))
                .collect::<Vec<_>>(),
            "step {step}"
        );
    }
}

#[test]
fn concurrent_keepalives_claim_a_context_crossing_once() {
    // why: two processes can both return a notice if delivery precedes the ledger claim.
    // proves: CLAIM(context-agent-delivery)
    // catches: M-262 return context notices without acquiring the crossing ledger lock.
    // reaches: when two keepalives find the same crossing, then only a committed claim can announce it.
    let rig = ContextRig::claude();
    rig.hold();
    rig.claude_turn(&rig.claude_path(), 401_000, 2, 0, 0);
    let race = |ids: [&str; 2]| {
        for id in ids {
            rig.prepare_tick(id);
        }
        let start = Barrier::new(2);
        std::thread::scope(|scope| {
            let workers = ids.map(|id| {
                let start = &start;
                let rig = &rig;
                scope.spawn(move || {
                    start.wait();
                    rig.run(&["keepalive", id, "--max-s", "30"])
                })
            });
            workers.map(|worker| worker.join().unwrap())
        })
    };
    let lock = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(rig.sandbox.state_root().join("context-crossings.json.lock"))
        .unwrap();
    lock.lock().unwrap();
    let blocked = race(["blocked-left", "blocked-right"]);
    lock.unlock().unwrap();

    let released = race(["released-left", "released-right"]);
    let notices = |envelopes: &[Value; 2]| {
        envelopes
            .iter()
            .flat_map(thresholds)
            .map(|(id, value)| (id.to_owned(), value))
            .collect::<Vec<_>>()
    };
    let statuses =
        [&blocked, &released].map(|pair| pair.each_ref().map(|report| &report["status"]));
    let notice = format!("{CLAUDE}:notice");
    assert_eq!(
        (statuses, notices(&blocked), notices(&released)),
        (
            [[&json!("fired"); 2]; 2],
            vec![],
            vec![(notice, Some(401_000.0))],
        )
    );
}

#[test]
fn cache_expiry_follows_the_last_write_and_the_keepalive_window() {
    // why: a fresh read does not reset cache age, and lifetime alone does not tell the agent when it goes cold.
    // proves: CLAIM(context-cache-expiry)
    // catches: M-227 use the last read, the file mtime, a fixed lifetime, or warn when the next return precedes expiry.
    // reaches: when a 5m write is 240s old, then a 120s wait warns and a 30s wait stays quiet.
    let rig = ContextRig::claude();
    rig.hold();
    let transcript = rig.claude_path();
    rig.claude_turn(&transcript, 70_000, 500, 0, 2000);
    rig.claude_turn(&transcript, 75_000, 240, 2000, 0);
    rig.claude_turn(&transcript, 81_000, 1, 0, 0);
    let short = rig.tick("short-window", "30");
    let snapshot = rig.usage();
    let long = rig.tick("long-window", "120");
    rig.claude_turn(&transcript, 82_000, 1, 0, 2000);
    let fresh = rig.tick("fresh-cache", "120");
    let after = rig.usage();
    let short_cache = reading(&snapshot, CLAUDE);
    let long_cache = reading(&after, CLAUDE);
    let value = json!("cache expires in ~1 min; compacting after expiry costs a cold read");
    let id = format!("{CLAUDE}:cache-expiry");
    assert_eq!(
        (
            &short_cache["cache_ttl_s"],
            short_cache["cache_expires_in_s"]
                .as_u64()
                .is_some_and(|s| (49..=60).contains(&s)),
            context_advice(&short),
            context_advice(&long)
                .iter()
                .map(|(id, _, message)| (*id, *message))
                .collect::<Vec<_>>(),
            &long_cache["cache_ttl_s"],
            long_cache["cache_expires_in_s"]
                .as_u64()
                .is_some_and(|s| (3588..=3600).contains(&s)),
            context_advice(&fresh),
        ),
        (
            &json!(300),
            true,
            vec![],
            vec![(id.as_str(), &value)],
            &json!(3600),
            true,
            vec![]
        ),
    );
}

#[test]
fn unrecognised_context_and_an_unresolved_run_have_distinct_diagnostics() {
    // why: a zero count or a silently dropped reference lets the agent keep working on unknown context.
    // proves: CLAIM(context-unknown-diagnostic)
    // catches: M-228 coerce a bad transcript to zero or silently drop a run that has no transcript.
    // reaches: when the local format is unknown and the held run lacks a file, then each gets its own diagnostic.
    let rig = ContextRig::claude();
    append_record(
        &rig.claude_path(),
        json!({"type": "unrecognised", "tokens": 501000}),
    );
    rig.hold();
    rig.add_run("lost-child", "missing-run");
    let envelope = rig.tick("unknown", "30");
    let snapshot = rig.usage();
    let mut diagnostics: Vec<_> = context_advice(&envelope)
        .into_iter()
        .map(|(id, _, message)| (id, message.as_str().unwrap_or_default()))
        .collect();
    diagnostics.sort_unstable();
    assert_eq!(
        (
            diagnostics,
            &reading(&snapshot, CLAUDE)["context_tokens"],
            &reading(&snapshot, CLAUDE)["cache_ttl_s"],
            &reading(&snapshot, CLAUDE)["cache_expires_in_s"],
            &reading(&snapshot, CLAUDE)["error"],
            &reading(&snapshot, "missing-run")["error"],
        ),
        (
            vec![
                (
                    "00000000-0000-4000-8000-000000000001:unknown",
                    "context unknown (unrecognised transcript format)"
                ),
                ("missing-run:unresolved", "unresolved run (missing-run)"),
            ],
            &Value::Null,
            &Value::Null,
            &Value::Null,
            &json!("context unknown (unrecognised transcript format)"),
            &json!("unresolved run (missing-run)"),
        ),
    );
}

#[test]
fn an_unheld_session_stays_quiet_and_a_finished_child_is_no_longer_measured() {
    // why: a recent write cannot stand in for a live hold, and a finished child can still have an over-limit transcript.
    // proves: CLAIM(context-live-hold-gate)
    // catches: M-229 infer liveness from transcript freshness, scan ended items, or consume a crossing when idle.
    // reaches: when a hold opens and then closes, then the large transcript is visible only during the hold.
    let rig = ContextRig::claude();
    rig.claude_turn(&rig.claude_path(), 501_000, 2, 0, 0);
    let idle = rig.tick("idle", "30");
    let idle_report = rig.usage();
    rig.hold();
    let subagent = rig
        .claude_path()
        .with_extension("")
        .join("subagents")
        .join(format!("agent-{AGENT}.jsonl"));
    rig.claude_turn(&subagent, 501_000, 2, 0, 2000);
    rig.add_run("finished-child", AGENT);
    let active = rig.tick("active", "30");
    let active_report = rig.usage();
    rig.run(&["hold", "done", "work", "finished-child"]);
    let done = rig.tick("done", "30");
    let done_report = rig.usage();
    rig.run(&["cancel", "work"]);
    let cancelled = rig.tick("cancelled", "30");
    let cancelled_report = rig.usage();
    assert_eq!(
        (
            thresholds(&idle).len(),
            reading(&idle_report, CLAUDE).is_null(),
            thresholds(&active).len(),
            &reading(&active_report, AGENT)["context_tokens"],
            thresholds(&done).len(),
            reading(&done_report, AGENT).is_null(),
            thresholds(&cancelled).len(),
            reading(&cancelled_report, CLAUDE).is_null(),
        ),
        (0, true, 4, &json!(501_000), 0, true, 0, true),
    );
}

#[test]
fn a_model_override_changes_only_that_models_thresholds() {
    // why: a custom limit applies to the configured provider/model and does not leak to its sibling model.
    // proves: CLAIM(context-model-config)
    // catches: M-230 ignore threshold config or apply one model's limits to every model of its provider.
    // reaches: when two models have 101k context, then only the configured model crosses its override.
    let rig = ContextRig::claude();
    let path = rig.sandbox.dir.path().join("config/vigil/context.toml");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(
        &path,
        format!("[claude.\"{CLAUDE_MODEL}\"]\nnotice_tokens = 95000\nadvise_tokens = 100000\n"),
    )
    .unwrap();
    rig.hold();
    rig.claude_turn(&rig.claude_path(), 101_000, 2, 0, 0);
    let sibling = rig
        .claude_path()
        .with_extension("")
        .join("subagents/agent-other.jsonl");
    append_record(
        &sibling,
        json!({
            "type": "assistant", "isSidechain": true, "timestamp": rig.stamp(2),
            "message": {"model": "claude-haiku-5-5", "usage": {"input_tokens": 101000}}
        }),
    );
    rig.add_run("other-model", "other");
    let envelope = rig.tick("configured", "30");
    let mut actual = thresholds(&envelope);
    actual.sort_by_key(|(id, _)| *id);
    assert_eq!(
        actual,
        vec![
            (
                "00000000-0000-4000-8000-000000000001:advise",
                Some(101_000.0)
            ),
            (
                "00000000-0000-4000-8000-000000000001:notice",
                Some(101_000.0)
            ),
        ],
    );
}

#[cfg(target_os = "linux")]
#[test]
fn idle_cli_and_keepalive_do_not_open_the_context_transcript() {
    // why: filtering after collection would still poll a provider source without a live hold.
    // proves: CLAIM(context-hold-gates-transcript-io)
    // catches: M-231 open the transcript before checking for a hold and suppress only the returned advice.
    // reaches: when an idle and then a live call see the same transcript, then only the live call opens it.
    let rig = ContextRig::claude();
    let transcript = rig.claude_path();
    rig.claude_turn(&transcript, 501_000, 2, 0, 0);
    let python = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join("python3"))
        .find(|path| path.is_file())
        .expect("python3 for the transcript observer");
    let observe = |args: &[&str]| {
        let vigil = rig.command(args);
        let mut monitor = Command::new(&python);
        rig.sandbox.configure(&mut monitor);
        monitor
            .envs(
                vigil
                    .get_envs()
                    .filter_map(|(key, value)| value.map(|value| (key, value))),
            )
            .arg("-c")
            .arg(include_str!("fixtures/usage_context/observe_reads.py"))
            .arg(&transcript)
            .arg(vigil.get_program())
            .args(vigil.get_args());
        let result = output_within(monitor, Duration::from_secs(20));
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        stdout_json(&result)
    };
    rig.prepare_tick("idle-access");
    let idle_tick = observe(&["keepalive", "idle-access", "--max-s", "30"]);
    let idle_usage = observe(&["usage", "--json"]);
    rig.hold();
    rig.prepare_tick("live-access");
    let live_tick = observe(&["keepalive", "live-access", "--max-s", "30"]);
    let live_usage = observe(&["usage", "--json"]);
    assert_eq!(
        (
            &idle_tick["report"]["status"],
            &live_tick["report"]["status"],
            &idle_tick["opened"],
            &idle_usage["opened"],
            &live_tick["opened"],
            &live_usage["opened"],
        ),
        (
            &json!("fired"),
            &json!("fired"),
            &json!(false),
            &json!(false),
            &json!(true),
            &json!(true)
        ),
    );
}

#[test]
fn full_task_ids_resolve_their_bound_runs_on_a_reused_child_thread() {
    // catches: M-263 use the current child thread binding or treat a task id as a run id.
    // reaches: when two tasks share a child thread, then each task ID uses its bound provider session.
    let rig = ContextRig::claude();
    let initial = "task-6ef52517-4acb-4c4b-9405-d12d557e725b";
    let followup = "task-62af271d-c9e7-4637-a632-ad5fdc3e2a9a";
    rig.hold();
    rig.codex_turn(101_000, 125_000);
    rig.codex_count(OTHER_CODEX, 102_000, Some(125_000));
    sqlite_fixture(
        "task",
        &rig.t3_db(),
        &[initial, followup, CODEX, OTHER_CODEX],
    );
    rig.add_run("initial", initial);
    rig.add_run("followup", followup);

    let report = rig.usage();
    assert_eq!(
        (
            &reading(&report, CODEX)["label"],
            &reading(&report, OTHER_CODEX)["label"]
        ),
        (&json!("initial"), &json!("followup")),
        "{report}"
    );
}

#[test]
fn delegated_antigravity_uses_its_bound_profile() {
    // catches: M-264 look in the caller's Antigravity profile for a bound T3 session.
    // reaches: when the caller and delegated instance both have the conversation ID, then the bound profile supplies the count.
    let rig = ContextRig::claude();
    let instance = "antigravity-review";
    let run = "run-1b490c57-531a-492e-ad43-26ff30a5d2ca";
    rig.hold();
    let db = rig.t3_db();
    sqlite_fixture("profile", &db, &[run, NEON, instance]);
    let profile = db.parent().unwrap().join(
        "providers/antigravity/894a5d6e18aa556feb621d53f0d8d50b7be87ef3efeb52cd6990457022cdfbed",
    );
    sqlite_fixture(
        "neon",
        &profile.join(format!("antigravity-acp/conversations/{NEON}.db")),
        &["1", "101000"],
    );
    sqlite_fixture("neon", &rig.neon_db(), &["1", "99000"]);
    rig.add_run("delegated-antigravity", run);

    let report = rig.usage();
    assert_eq!(
        reading(&report, NEON)["context_tokens"],
        101_000,
        "{report}"
    );
}

#[test]
fn codex_missing_window_reuses_same_model_window_without_rearming() {
    // catches: M-265 clear a claim when the newest count omits its window, or reuse a window after a model switch.
    // reaches: when a count omits the window before and after a model switch, then the old window applies only before the switch and the claim survives both.
    let rig = ContextRig::new(("CODEX_THREAD_ID", CODEX));
    let model = |name| {
        append_record(
            &rig.codex_path(),
            json!({"type":"turn_context", "payload":{"model":name}}),
        );
    };
    rig.hold();
    model("first");
    rig.codex_turn(101_000, 125_000);
    let first = rig.tick("known-first", "5");
    rig.codex_count(CODEX, 102_000, None);
    let intermediate = rig.tick("missing-window", "5");
    let snapshot = rig.usage();
    model("second");
    rig.codex_count(CODEX, 99_000, None);
    let switched = rig.tick("switched", "5");
    let switched_snapshot = rig.usage();
    rig.codex_turn(103_000, 125_000);
    let known_again = rig.tick("known-again", "5");
    rig.codex_turn(99_000, 125_000);
    let dropped = rig.tick("dropped", "5");
    rig.codex_turn(104_000, 125_000);
    let crossed = rig.tick("crossed-again", "5");

    let advise = format!("{CODEX}:advise");
    assert_eq!(
        (
            thresholds(&first),
            thresholds(&intermediate),
            thresholds(&switched),
            thresholds(&known_again),
            thresholds(&dropped),
            thresholds(&crossed),
            &reading(&snapshot, CODEX)["context_window"],
            &reading(&switched_snapshot, CODEX)["context_window"],
        ),
        (
            vec![(advise.as_str(), Some(101_000.0))],
            vec![],
            vec![],
            vec![],
            vec![],
            vec![(advise.as_str(), Some(104_000.0))],
            &json!(125_000),
            &Value::Null,
        )
    );
}

#[test]
fn a_nearly_full_crossing_ledger_retires_old_claims_and_keeps_live_claims() {
    // catches: M-266 keep retired sessions until new writes fail, or discard live claims to make room.
    // reaches: when the ledger is nearly full, then retired claims free room and the live child claim survives.
    let rig = ContextRig::claude();
    rig.hold();
    let child = rig
        .claude_path()
        .with_extension("")
        .join(format!("subagents/agent-{AGENT}.jsonl"));
    rig.claude_turn(&child, 501_000, 2, 0, 0);
    rig.add_run("active-child", AGENT);
    let path = rig.sandbox.state_root().join("context-crossings.json");
    const CAP: usize = 1024 * 1024;
    let entry = json!({"above":["notice","advise"],"cache_warned":"2026-12-03T00:00:00Z"});
    let mut states = serde_json::Map::new();
    let row_len = json!({"00000000-0000-4000-8000-000000000000": entry})
        .to_string()
        .len()
        - 1;
    let live_len = json!({AGENT: entry}).to_string().len() - 1;
    for index in 0..(CAP - live_len - 1) / row_len {
        states.insert(
            format!("10000000-0000-4000-8000-{index:012x}"),
            entry.clone(),
        );
    }
    states.insert(AGENT.into(), entry);
    fs::write(&path, serde_json::to_vec(&states).unwrap()).unwrap();
    rig.claude_turn(&rig.claude_path(), 501_000, 600, 1000, 0);

    let first = rig.tick("full-ledger", "5");
    let second = rig.tick("already-claimed", "5");
    let saved: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(
        (
            thresholds(&first),
            thresholds(&second),
            saved.as_object().unwrap().len()
        ),
        (
            vec![
                (
                    "00000000-0000-4000-8000-000000000001:notice",
                    Some(501_000.0)
                ),
                (
                    "00000000-0000-4000-8000-000000000001:advise",
                    Some(501_000.0)
                ),
            ],
            vec![],
            2
        )
    );
}

#[test]
fn a_crossing_ledger_write_failure_is_reported_without_claiming_the_notice() {
    // catches: M-267 swallow a ledger error or deliver a notice before its claim commits.
    // reaches: when a directory blocks the ledger write, then the error is visible and a later retry can claim the crossing.
    let rig = ContextRig::claude();
    rig.hold();
    rig.claude_turn(&rig.claude_path(), 501_000, 2, 0, 0);
    let path = rig.sandbox.state_root().join("context-crossings.json");
    fs::create_dir(&path).unwrap();
    let blocked = rig.tick("write-blocked", "5");
    fs::remove_dir(&path).unwrap();
    let retried = rig.tick("write-retried", "5");
    assert_eq!(
        (
            context_advice(&blocked)
                .iter()
                .map(|(id, _, _)| *id)
                .collect::<Vec<_>>(),
            thresholds(&retried).len()
        ),
        (vec!["ledger:unavailable"], 2),
    );
}

#[test]
fn antigravity_advice_identifies_the_session_count_and_threshold_on_both_surfaces() {
    // catches: M-268 call the caller Neon and omit its measured context.
    // reaches: when Claude on Antigravity crosses the fresh-agent tier, then both surfaces report the harness, session, count, and limit.
    let rig = ContextRig::new(("ANTIGRAVITY_CONVERSATION_ID", NEON));
    rig.hold();
    sqlite_fixture("neon", &rig.neon_db(), &["1", "101000", "claude-opus-5-5"]);
    let message = json!(
        "context: this session (Antigravity) at 101k ≥ 100k — Start a fresh agent. Its cache lasts about 4–5 min, so a long context re-reads uncached each turn."
    );
    let id = format!("{NEON}:advise");
    for report in [rig.usage(), rig.tick("antigravity-advice", "5")] {
        assert_eq!(
            context_advice(&report),
            vec![(id.as_str(), Some(101_000.0), &message)]
        );
    }
}

#[test]
fn codex_override_advice_names_the_effective_threshold_on_both_surfaces() {
    // catches: M-269 claim a token override is 80% of the recorded window.
    // reaches: when a configured 100k tier triggers in a 250k window, then both surfaces report the effective threshold.
    let rig = ContextRig::new(("CODEX_THREAD_ID", CODEX));
    rig.hold();
    let path = rig.sandbox.dir.path().join("config/vigil/context.toml");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, "[codex.test-codex]\nadvise_tokens = 100000\n").unwrap();
    append_record(
        &rig.codex_path(),
        json!({"type":"turn_context","payload":{"model":"test-codex"}}),
    );
    rig.codex_turn(101_000, 250_000);
    let message = json!("context: this session at 101k ≥ 100k — compact or hand off");
    let id = format!("{CODEX}:advise");
    for report in [rig.usage(), rig.tick("codex-override", "5")] {
        assert_eq!(
            context_advice(&report),
            vec![(id.as_str(), Some(101_000.0), &message)]
        );
    }
}

#[test]
fn t3_prefix_checks_all_distinct_bindings_and_prefers_an_exact_id() {
    // catches: M-270 truncate repeated aliases before testing uniqueness, or let prefixes hide an exact id.
    // reaches: when sixteen aliases of one provider thread precede a different binding, then the prefix is ambiguous and the full ID still resolves.
    let rig = ContextRig::claude();
    rig.hold();
    rig.codex_turn(101_000, 125_000);
    rig.codex_count(OTHER_CODEX, 102_000, Some(125_000));
    sqlite_fixture("prefix", &rig.t3_db(), &[CODEX, OTHER_CODEX]);
    rig.add_run("ambiguous", "common-prefix-");
    rig.add_run("exact", "common-prefix-z");
    let report = rig.usage();
    assert_eq!(
        (
            &reading(&report, "common-prefix-")["error"],
            &reading(&report, OTHER_CODEX)["label"]
        ),
        (
            &json!("unresolved run (common-prefix-): ambiguous"),
            &json!("exact")
        ),
        "{report}",
    );
}

#[test]
fn caller_crossing_survives_a_hold_handoff_between_keepalive_processes() {
    // catches: M-273 prune a caller's crossing when its original hold ends while another hold is live.
    // reaches: when a caller crosses both tiers with two live holds, then ending its own hold leaves it eligible under the other.
    let mut rig = ContextRig::claude();
    rig.hold();
    rig.identity.1 = OTHER_CODEX;
    rig.run(&["hold", "--id", "replacement", "--orchestrator", "false"]);
    rig.run(&["hold", "add", "replacement", "--for", "none", "--label", "work"]);
    rig.identity.1 = CLAUDE;
    rig.claude_turn(&rig.claude_path(), 501_000, 2, 0, 0);
    let first = rig.tick("first-crossing", "5");
    let notice = format!("{CLAUDE}:notice");
    let advise = format!("{CLAUDE}:advise");
    assert_eq!(
        thresholds(&first),
        vec![(notice.as_str(), Some(501_000.0)), (advise.as_str(), Some(501_000.0))]
    );

    rig.run(&["cancel", "work"]);
    assert_eq!(reading(&rig.usage(), CLAUDE)["context_tokens"], 501_000);
    rig.identity.1 = OTHER_CODEX;
    rig.tick("other-caller", "5");
    rig.identity.1 = CLAUDE;
    let repeat = rig.tick("same-reading", "5");
    assert_eq!(thresholds(&repeat), vec![], "{repeat}");
}

#[test]
fn t3_task_prefixes_detect_distinct_bindings_and_prefer_full_ids() {
    // catches: M-274 omit app-owned task IDs from prefix resolution.
    // reaches: full_task_ids_resolve_their_bound_runs_on_a_reused_child_thread
    let rig = ContextRig::claude();
    let prefix = "task-distinct-child-";
    let initial = "task-distinct-child-1";
    let followup = "task-distinct-child-10";
    rig.hold();
    rig.codex_turn(101_000, 125_000);
    rig.codex_count(OTHER_CODEX, 102_000, Some(125_000));
    sqlite_fixture("task", &rig.t3_db(), &[initial, followup, CODEX, OTHER_CODEX]);
    rig.add_run("initial", initial);
    rig.add_run("followup", followup);
    rig.add_run("ambiguous", prefix);

    let report = rig.usage();
    assert_eq!(reading(&report, CODEX)["label"], "initial", "{report}");
    assert_eq!(reading(&report, OTHER_CODEX)["label"], "followup", "{report}");
    assert_eq!(
        reading(&report, prefix)["error"],
        format!("unresolved run ({prefix}): ambiguous"),
        "{report}"
    );
}

#[test]
fn real_claude_model_name_gets_the_default_tiers() {
    // Claude Code records the API model ID even in a 1M-context session.
    // catches: M-281 suppress the defaults for the bare API model ID.
    let rig = ContextRig::claude();
    rig.hold();
    append_record(
        &rig.claude_path(),
        json!({
            "type": "assistant", "timestamp": rig.stamp(2),
            "message": {"model": "claude-opus-5-5", "usage": {"input_tokens": 510000}},
        }),
    );
    assert_eq!(
        thresholds(&rig.usage()),
        vec![
            ("00000000-0000-4000-8000-000000000001:notice", Some(510_000.0)),
            ("00000000-0000-4000-8000-000000000001:advise", Some(510_000.0)),
        ],
    );
}

#[test]
fn claude_short_context_model_can_set_a_lower_threshold() {
    // catches: M-285 ignore the configured notice threshold.
    let rig = ContextRig::claude();
    rig.hold();
    append_record(
        &rig.claude_path(),
        json!({
            "type": "assistant", "timestamp": rig.stamp(2),
            "message": {"model": "claude-haiku-5-5", "usage": {"input_tokens": 180000}},
        }),
    );
    assert!(thresholds(&rig.usage()).is_empty());
    let path = rig.sandbox.dir.path().join("config/vigil/context.toml");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, "[claude.\"claude-haiku-5-5\"]\nnotice_tokens = 150000\n").unwrap();

    assert_eq!(
        thresholds(&rig.usage()),
        vec![("00000000-0000-4000-8000-000000000001:notice", Some(180_000.0))],
    );
}
