//! Dispatch and automatic advice through the shipped CLI and stdio MCP.
mod common;

use chrono::{DateTime, TimeDelta, Utc};
use common::*;
use rmcp::{
    ServiceExt, model::CallToolRequestParams, transport::TokioChildProcess,
};
use serde_json::{Value, json};
use std::{fs, path::PathBuf, time::Duration};
use vigil::testing::write_script;

struct ForecastRig {
    sandbox: Sandbox,
    bin: PathBuf,
    at: DateTime<Utc>,
}

impl ForecastRig {
    fn new() -> Self {
        let sandbox = Sandbox::new();
        let bin = sandbox.dir.path().join("bin");
        fs::create_dir(&bin).unwrap();
        let at = Utc::now();
        Self { sandbox, bin, at }
    }

    fn run(&self, args: &[&str]) -> Value {
        let mut command = self.sandbox.command();
        command.args(args).env("PATH", &self.bin);
        let output = output_within(command, Duration::from_secs(20));
        assert!(output.status.success(), "{args:?}: {}", String::from_utf8_lossy(&output.stderr));
        stdout_json(&output)
    }

    fn hold(&self, id: &str) {
        self.run(&["hold", "--id", id, "--orchestrator", "false"]);
    }

    fn add(&self, hold: &str, label: &str, p50: u32, p80: u32, extra: &[&str]) -> Value {
        let p50 = format!("p50={p50}");
        let p80 = format!("p80={p80}");
        let mut args = vec![
            "hold", "add", hold, "--for", "none", "--label", label,
            "--meta", &p50, "--meta", &p80, "--meta", "model=gpt-6-sol",
        ];
        args.extend_from_slice(extra);
        self.run(&args)
    }

    fn stamp(&self, offset_s: i64) -> String {
        (self.at + TimeDelta::seconds(offset_s)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    }

    fn reset(&self) -> String {
        self.stamp(9600)
    }

    fn usage_state(&self) -> PathBuf {
        self.sandbox.state_root().join("usage-state.json")
    }

    fn save_usage(&self, state: &Value) {
        let path = self.usage_state();
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, serde_json::to_vec(state).unwrap()).unwrap();
    }

    fn seed(&self, observations: &[(i64, u32)]) {
        let samples: Vec<_> = observations.iter().map(|&(offset, used_pct)| {
            json!({"at": self.stamp(offset), "used_pct": used_pct, "resets_at": self.reset()})
        }).collect();
        let mut state = fs::read(self.usage_state()).map_or_else(
            |_| json!({"accounts": [{"provider": "codex", "id": "default", "windows": [
                {"window": {"rolling": 300}}
            ]}]}),
            |bytes| serde_json::from_slice(&bytes).unwrap(),
        );
        state["accounts"][0]["polled_at"] = json!(self.stamp(0));
        state["accounts"][0]["windows"][0]["samples"] = json!(samples);
        self.save_usage(&state);
    }

    fn tick(&self, id: &str) -> Value {
        let input = self.sandbox.input(id);
        fs::write(&input, "before").unwrap();
        self.run(&["create", &change_watch_json(id, &input, 1)]);
        fs::write(&input, "after").unwrap();
        let report = self.run(&["keepalive", id, "--max-s", "30"]);
        assert_eq!(report["status"], "fired");
        report
    }

    fn write_plan(&self, id: &str, next_s: u32) -> String {
        let path = self.sandbox.home().join(format!("{id}.json"));
        fs::write(&path, json!({
            "id": id,
            "tasks": [
                {"id": "running", "status": "running", "forecast_s": 1100},
                {"id": "next", "status": "todo", "forecast_s": next_s},
                {"id": "obsolete", "status": "removed", "forecast_s": 12000},
                {"id": "finished", "status": "done", "forecast_s": 12000}
            ]
        }).to_string()).unwrap();
        format!("task={}/running", path.display())
    }
}

fn dispatch_lines(report: &Value) -> Vec<&str> {
    report["advice"].as_array().into_iter().flatten()
        .flat_map(|entry| entry["message"].as_str().or_else(|| entry.as_str()))
        .flat_map(str::lines)
        .collect()
}

fn fits(lines: &[&str]) -> bool {
    matches!(lines, [line] if line.to_ascii_lowercase().contains("fits"))
}

fn does_not_fit(lines: &[&str]) -> bool {
    matches!(lines, [line] if line.to_ascii_lowercase().contains("does not fit"))
}

#[tokio::test]
async fn dispatch_reserve_keeps_quota_visible_and_flags_nonfitting_cli_and_mcp_runs() {
    // why: the new run's P50, quota reserve and same verdict must reach both pre-dispatch callers.
    // proves: CLAIM(dispatch-reserve), CLAIM(dispatch-transport-parity)
    // catches: M-190 disclose above reserve; M-191 omit CLI advice; M-192 omit MCP advice.
    // catches: M-193 use remaining as used; M-194 duplicate the forecast line; M-195 omit the non-fitting flag.
    // reaches: when the same 2400 s run would exhaust quota at 16% and 14%, then only the 14% dispatch gets a flag.
    let rig = ForecastRig::new();
    rig.hold("work");

    // 2 points in 240 s = 30 points/h. Exhaustion in 1920 s or 1680 s.
    rig.seed(&[(-240, 82), (0, 84)]);
    let high = rig.run(&["usage", "--json"]);
    let above = rig.add("work", "above", 2400, 3600, &[]);
    rig.run(&["hold", "done", "work", "above"]);

    rig.seed(&[(-240, 84), (0, 86)]);
    let low = rig.run(&["usage", "--json"]);
    let below = rig.add("work", "below", 2400, 3600, &[]);
    rig.run(&["hold", "done", "work", "below"]);
    let transport = TokioChildProcess::new({
        let mut command = rig.sandbox.tokio_command();
        command.arg("mcp").env("PATH", &rig.bin);
        command
    }).unwrap();
    let client = ().serve(transport).await.unwrap();
    let args = json!({
        "watch_id": "work", "for": "none", "label": "below-mcp",
        "meta": {"p50": "2400", "p80": "3600", "model": "gpt-6-sol"}
    });
    let reply = client.peer().call_tool(
        CallToolRequestParams::new("hold_add").with_arguments(args.as_object().unwrap().clone()),
    ).await.unwrap();
    client.cancel().await.unwrap();
    assert_ne!(reply.is_error, Some(true), "{reply:?}");
    let mcp: Value = serde_json::from_str(&reply.content[0].as_text().unwrap().text).unwrap();

    let reset = rig.reset();
    let cli = dispatch_lines(&below);
    let wire = dispatch_lines(&mcp);
    assert_eq!(
        (
            &high["windows"][0]["remaining_pct"], &high["windows"][0]["resets_at"],
            &low["windows"][0]["remaining_pct"], &low["windows"][0]["resets_at"],
            dispatch_lines(&above).len(), does_not_fit(&cli), does_not_fit(&wire),
            cli.first().is_some_and(|line| line.contains("spend: pending agentpace curves")),
        ),
        (&json!(16.0), &json!(reset), &json!(14.0), &json!(reset), 0, true, true, true),
        "CLI {above} / {below}; MCP {mcp}",
    );
}

#[test]
fn decaying_exhaustion_discloses_details_at_sixty_percent_instead_of_fifty() {
    // why: a point estimate or a median gate speaks too soon during background decay.
    // proves: CLAIM(decay-probability-disclosure)
    // catches: M-196 use the point estimate during decay; M-197 use 50% instead of 60%.
    // catches: M-198 omit the interval; M-199 use P80 while P50 is still ahead.
    // reaches: when both deadlines exceed the interval median, then only the 4150 s target discloses the detailed forecast.
    let rig = ForecastRig::new();
    rig.hold("work");
    // At -240, 16 points over 900 s = 64/h; one half-life later this is 32/h.
    // Fresh short and whole-window fits both give 8/h (2 points in
    // 900 s and 16 points in two hours).
    // Bounds 8..64/h invert to 787.5..6300 s, mean 3543.75, sigma 2150.6 s.
    // Comparison targets 4030 and 4150 yield about 59% and 61%.
    rig.seed(&[(-7200, 70), (-1140, 70), (-900, 84), (-240, 86), (0, 86)]);
    let below = rig.add("work", "below-gate", 4030, 8500, &[]);
    rig.run(&["hold", "done", "work", "below-gate"]);
    let above = rig.add("work", "above-gate", 4150, 8500, &[]);
    let below_lines = dispatch_lines(&below);
    let above_lines = dispatch_lines(&above);

    let end = rig.stamp(1575); // 14 / 32 hours at the decayed point estimate.
    assert_eq!(
        (fits(&below_lines), does_not_fit(&above_lines),
         below_lines.first().is_some_and(|line| line.contains("%/h") || line.contains("interval")),
         above_lines.first().is_some_and(|line| line.contains("%/h") && line.contains(&end) && line.contains("interval"))),
        (true, true, false, true),
        "below {below}; above {above}",
    );
}

#[test]
fn dispatch_sums_open_items_and_only_the_remaining_tasks_of_live_plans() {
    // why: either live plan fits alone; the shared account's combined workload does not.
    // proves: CLAIM(dispatch-live-plan-sum)
    // catches: M-200 ignore the second plan; M-201 count stale plans.
    // catches: M-202 count completed or removed tasks; M-203 double count the same running task.
    // catches: M-204 omit open hold items; M-214 sum across providers.
    // reaches: when a second plan becomes live, then the combined workload crosses the 1680 s budget until the plan closes.
    let rig = ForecastRig::new();
    rig.hold("first");
    rig.hold("second");
    rig.hold("dispatch");
    rig.hold("foreign");
    let first = rig.write_plan("alpha", 390);
    let second = rig.write_plan("beta", 390);
    let stale = rig.write_plan("stale", 10_000);
    let foreign = rig.write_plan("foreign", 10_000);
    rig.run(&[
        "hold", "add", "foreign", "--for", "none", "--label", "unrelated",
        "--meta", "model=gemini-3-pro", "--meta", "p50=2700", "--meta", "p80=3000",
        "--meta", &foreign,
    ]);
    rig.add("second", "old", 180, 1000, &["--meta", &stale]);
    rig.run(&["hold", "done", "second", "old"]);
    rig.add("first", "live-a", 180, 1000, &["--meta", &first]);
    rig.seed(&[(-240, 84), (0, 86)]);

    // The candidate deliberately leaves room for 570 s from one plan but
    // not 1140 s from both. With both running items omitted: 600+780 < 1680.
    let one = rig.add("dispatch", "first-test", 600, 1200, &[]);
    rig.run(&["hold", "done", "dispatch", "first-test"]);
    rig.add("second", "live-b", 180, 1000, &["--meta", &second]);
    let two = rig.add("dispatch", "second-test", 600, 1200, &[]);
    rig.run(&["hold", "done", "dispatch", "second-test"]);
    rig.run(&["hold", "done", "second", "live-b"]);
    let closed = rig.add("dispatch", "third-test", 600, 1200, &[]);

    assert_eq!(
        (fits(&dispatch_lines(&one)), does_not_fit(&dispatch_lines(&two)), fits(&dispatch_lines(&closed))),
        (true, true, true), "one {one}; two {two}; closed {closed}",
    );
}

#[test]
fn usable_codex_and_gemini_appear_before_the_first_poll() {
    // why: a set-up provider going missing can look like there is no provider to budget.
    // proves: CLAIM(usage-prepoll-row)
    // catches: M-205 silently skip usable providers until first poll; M-206 print bogus current quota.
    // reaches: when both stand-ins are on the fixture PATH and nothing is stored, then both unknown rows appear without a probe.
    let rig = ForecastRig::new();
    let absent = rig.run(&["usage", "--json"]);
    for name in ["codex", "agy"] {
        write_script(&rig.bin.join(name), r#"printf 'unexpected probe\n' >> "${0%/*}/../calls"; exit 1"#);
    }
    let configured = rig.run(&["usage", "--json"]);
    assert_eq!(
        (absent, configured, rig.bin.join("../calls").exists()),
        (json!({"windows": []}), json!({"windows": [
            {"provider": "codex", "account": "default", "window": null,
             "remaining_pct": null, "resets_at": null, "error": "not polled yet"},
            {"provider": "gemini", "account": "default", "window": null,
             "remaining_pct": null, "resets_at": null, "error": "not polled yet"}
        ]}), false),
    );
}

#[test]
fn keepalive_announces_the_third_failed_poll_once_across_processes() {
    // why: the store already returns this notice, but dropping it or replaying it every tick hides its transition.
    // proves: CLAIM(probe-outage-delivery)
    // catches: M-171 bypass the store refresh; M-207 discard the outage notice; M-208 repeat it; M-215 name the current poll instead of the first failure.
    // reaches: when each of four keepalives drives a failing probe, then the third alone carries the first failure time.
    let rig = ForecastRig::new();
    write_script(&rig.bin.join("agy"), r#"printf 'agy\n' >> "${0%/*}/../calls"; exit 7"#);
    rig.hold("work");
    let mut counts = Vec::new();
    let since = rig.stamp(-810);
    for index in 1..=4 {
        // Age the stored clock between processes so the first failure has a
        // distinct timestamp and each later failure is eligible to poll.
        let path = rig.usage_state();
        if path.exists() {
            let mut state: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            state["accounts"][0]["polled_at"] = json!(rig.stamp(-245));
            if index == 2 {
                state["accounts"][0]["outage"]["since"] = json!(since);
            }
            rig.save_usage(&state);
        }
        let report = rig.tick(&format!("failure-{index}"));
        let state: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let outage = &state["accounts"][0]["outage"];
        assert_eq!(outage["failures"], index);
        let report = report.to_string();
        counts.push((report.matches("probe broken since").count(), report.contains(&format!("probe broken since {since}"))));
    }
    let calls = fs::read_to_string(rig.bin.join("../calls")).unwrap();
    assert_eq!(
        (counts, calls.lines().count()),
        (vec![(0, false), (0, false), (1, true), (0, false)], 4),
    );
}

#[test]
fn a_research_run_without_a_p50_gets_the_forecast_only_below_the_reserve() {
    // why: research without a reliable estimate uses the reserve gate and must not disappear.
    // proves: CLAIM(research-disclosure)
    // catches: M-216 allow exactly 15% through the reserve; M-217 require a P50 before advising research.
    // reaches: when a research item has no P50, then it sees the burn only under the 15% reserve.
    let rig = ForecastRig::new();
    rig.hold("research");
    let add_research = |label| {
        rig.run(&[
            "hold", "add", "--no-estimate", "fixture: estimate outside this test", "research", "--for", "none", "--label", label,
            "--meta", "kind=research", "--meta", "model=gpt-6-sol",
        ])
    };

    rig.seed(&[(-240, 83), (0, 85)]);
    let boundary = add_research("boundary");
    rig.run(&["hold", "done", "research", "boundary"]);
    rig.seed(&[(-240, 84), (0, 86)]);
    let below = add_research("below");
    let lines = dispatch_lines(&below);
    assert_eq!(
        (dispatch_lines(&boundary).len(), lines.len(), lines.first().is_some_and(|line| line.contains("%/h"))),
        (0, 1, true),
        "boundary {boundary}; below {below}",
    );
}

fn wait_for_gate(rig: &ForecastRig, hold: &str, gate: &str) -> Value {
    rig.run(&["hold", "add", "--no-estimate", "fixture: estimate outside this test", hold, "--for", "until:2020-01-01T00:00:00Z", "--label", gate]);
    let path = rig.sandbox.state_root().join("watches").join(format!("{hold}.json"));
    let mut watch: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    // Advance sensing cadence without changing the age of the run itself.
    watch["last_tick_at"] = json!(rig.stamp(-245));
    fs::write(path, watch.to_string()).unwrap();
    let reply = rig.run(&["keepalive", hold, "--max-s", "30"]);
    assert_eq!(reply["status"], "pending");
    assert!(reply["events"].to_string().contains(gate), "{reply}");
    reply
}

#[test]
fn a_probe_jump_is_announced_once_even_when_the_next_poll_also_exhausts_the_window() {
    // why: R5 requires a fresh warning after a changed verdict and silence across repeated polls with that verdict.
    // proves: CLAIM(usage-verdict-transition)
    // catches: M-210 drop the fit-to-nonfit transition; M-211 repeat an unchanged nonfit verdict on each actual poll.
    // reaches: when the candidate fits under the first pace, then two live probe calls both project exhaustion before its P50.
    let rig = ForecastRig::new();
    rig.hold("session");
    rig.seed(&[(-3600, 85), (-240, 86)]);
    let path = rig.usage_state();
    let mut state: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    state["accounts"][0]["provider"] = json!("gemini");
    rig.save_usage(&state);
    let initial = rig.run(&[
        "hold", "add", "session", "--for", "none", "--label", "worker",
        "--meta", "p50=5000", "--meta", "p80=6000", "--meta", "model=gemini-3-pro",
    ]);

    write_script(&rig.bin.join("agy"), &format!(
        "printf 'agy\\n' >> \"${{0%/*}}/../calls\"\nprintf 'Gemini Models\\tFive Hour Limit Remaining\\t5%%\\t{}\\n'\n",
        rig.reset(),
    ));
    let mut warnings = Vec::new();
    for gate in ["first-poll", "next-poll"] {
        let mut state: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        state["accounts"][0]["polled_at"] = json!(rig.stamp(-245));
        rig.save_usage(&state);
        let report = wait_for_gate(&rig, "session", gate);
        warnings.push(dispatch_lines(&report).iter().filter(|line| line.contains("does not fit")).count());
    }
    let calls = fs::read_to_string(rig.bin.join("../calls")).unwrap();
    assert_eq!((calls.lines().count(), fits(&dispatch_lines(&initial)), warnings), (2, true, vec![1, 0]));
}

#[test]
fn advice_compares_against_p80_only_after_the_open_items_p50_has_elapsed() {
    // why: keeping P50 after it elapses hides the projected exhaustion of a still-running item.
    // proves: CLAIM(usage-next-quantile)
    // catches: M-212 compare against P50 forever; M-213 use P80 from the start.
    // reaches: when the item passes its 600 s target, then its unelapsed P80 exposes the projected exhaustion.
    let rig = ForecastRig::new();
    rig.hold("work");
    rig.seed(&[(-240, 84), (0, 86)]);
    rig.add("work", "candidate", 600, 3000, &[]);

    let before = rig.run(&["advice", "--json"]);
    let watch_path = rig.sandbox.state_root().join("watches/work.json");
    let mut watch: Value = serde_json::from_slice(&fs::read(&watch_path).unwrap()).unwrap();
    assert_eq!(watch["items"][0]["label"], "candidate");
    watch["items"][0]["added_at"] = json!(rig.stamp(-900));
    fs::write(watch_path, watch.to_string()).unwrap();
    let after = rig.run(&["advice", "--json"]);
    let verdicts = |report: &Value| dispatch_lines(report).iter().filter(|line| line.contains("does not fit")).count();

    // The projected 1680 s wins against P50=600 s. Once P50 passes,
    // 3000 - 900 = 2100 s remain and the same quota can no longer fit.
    assert_eq!((verdicts(&before), verdicts(&after)), (0, 1), "{before} / {after}");
}

#[test]
fn an_exhausted_window_never_fits() {
    // why: at 0% left the fitted burn is zero, so no exhaustion is projected and a run reads as fitting.
    // proves: CLAIM(exhausted-window)
    // catches: M-242 forecast burn and interval on a used-up window.
    // reaches: when repeated samples or the first sample show 100% used, then a 60 s run does not fit.
    let rig = ForecastRig::new();
    rig.hold("work");
    rig.seed(&[(-240, 100), (0, 100)]);
    let repeated = rig.add("work", "repeated", 60, 120, &[]);
    rig.run(&["hold", "done", "work", "repeated"]);
    rig.seed(&[(0, 100)]);
    let first = rig.add("work", "first", 60, 120, &[]);
    assert_eq!(
        (does_not_fit(&dispatch_lines(&repeated)), does_not_fit(&dispatch_lines(&first))),
        (true, true),
        "repeated {repeated}; first {first}",
    );
}

#[test]
fn dispatch_ignores_a_provider_that_can_no_longer_be_polled() {
    // why: reporting shows a Claude row without a token as unknown, but dispatch still forecast from its stored number.
    // proves: CLAIM(forecast-availability)
    // catches: M-247 forecast from the raw store without the provider availability check.
    // reaches: when Claude is set up without a token over a fresh low row, then usage and hold add agree it is unknown.
    let rig = ForecastRig::new();
    rig.hold("work");
    rig.seed(&[(-240, 84), (0, 86)]);
    let mut state: Value = serde_json::from_slice(&fs::read(rig.usage_state()).unwrap()).unwrap();
    state["accounts"][0]["provider"] = json!("claude");
    rig.save_usage(&state);
    fs::create_dir_all(rig.sandbox.home().join(".claude")).unwrap();
    let usage = rig.run(&["usage", "--json"]);
    let added = rig.run(&[
        "hold", "add", "work", "--for", "none", "--label", "claude-run",
        "--meta", "p50=2400", "--meta", "p80=3600", "--meta", "model=claude-opus-5",
    ]);
    assert_eq!(
        (&usage["windows"][0]["remaining_pct"], dispatch_lines(&added).len()),
        (&Value::Null, 0),
        "usage {usage}; added {added}",
    );
}

#[test]
fn an_overdue_item_does_not_count_its_plan_and_is_named() {
    // why: a crashed item past its P80 adds no seconds itself but still added its linked plan's tasks.
    // proves: CLAIM(overdue-plan-eligibility)
    // catches: M-249 count the plan of an item past its last estimate.
    // reaches: when a stale item links a 10000 s plan, then a 600 s dispatch fits and names the overdue item.
    let rig = ForecastRig::new();
    rig.hold("crashed");
    rig.hold("dispatch");
    let plan = rig.write_plan("orphan", 10_000);
    rig.add("crashed", "stuck", 180, 1000, &["--meta", &plan]);
    let path = rig.sandbox.state_root().join("watches/crashed.json");
    let mut watch: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    watch["items"][0]["added_at"] = json!(rig.stamp(-5000));
    fs::write(&path, watch.to_string()).unwrap();
    rig.seed(&[(-240, 84), (0, 86)]);
    let added = rig.add("dispatch", "next", 600, 1200, &[]);
    let lines = dispatch_lines(&added);
    assert_eq!(
        (fits(&lines), lines.first().is_some_and(|line| line.contains("overdue") && line.contains("stuck"))),
        (true, true),
        "{added}",
    );
}
