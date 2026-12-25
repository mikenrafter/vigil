mod common;

use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use common::{Sandbox, stdout_json};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

struct Stub {
    listener: TcpListener,
}

impl Stub {
    async fn new() -> Self {
        Self {
            listener: TcpListener::bind("127.0.0.1:0").await.unwrap(),
        }
    }

    fn command(&self, sandbox: &Sandbox, args: &[&str]) -> Command {
        let mut command = sandbox.command();
        command
            .args(args)
            .env("T3_PANEL_URL", format!("http://{}/", self.listener.local_addr().unwrap()))
            .env("T3_THREAD_ID", "fixture-thread")
            .env("T3_PANEL_TOKEN", "fixture-bearer");
        command
    }

    async fn request(&self, status: Option<&str>) -> Value {
        let (mut socket, _) = self.listener.accept().await.unwrap();
        let mut reader = BufReader::new(&mut socket);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(line.trim_end(), "PUT /api/threads/fixture-thread/panels/vigil HTTP/1.1");
        let mut headers = std::collections::BTreeMap::new();
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
        assert_eq!(headers["authorization"], "Bearer fixture-bearer");
        assert_eq!(headers["content-type"], "application/json");
        let mut body = vec![0; headers["content-length"].parse().unwrap()];
        reader.read_exact(&mut body).await.unwrap();
        match status {
            Some(status) => socket
                .write_all(format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes())
                .await
                .unwrap(),
            None => {
                // Model a peer that reads the request and stalls until the client times out.
                assert_eq!(reader.read(&mut [0]).await.unwrap(), 0);
            }
        }
        assert!(body.len() < 1900, "leave room for key and updatedAt");
        let panel: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(panel["kind"], "waiting");
        assert_eq!(panel["source"], "vigil");
        assert_eq!(panel["placement"], json!({"bar": true, "inbox": true, "order": 30}));
        assert!(panel.get("key").is_none());
        assert!(panel.get("updatedAt").is_none());
        panel
    }

    async fn run(&self, sandbox: &Sandbox, args: &[&str], status: Option<&str>) -> (Output, Value) {
        let mut command = tokio::process::Command::from(self.command(sandbox, args));
        command.kill_on_drop(true);
        let (output, panel) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(10), command.output()),
            tokio::time::timeout(Duration::from_secs(6), self.request(status)),
        );
        let output = output.expect("vigil command should finish").unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        (
            output,
            panel.unwrap_or_else(|_| panic!("{args:?} should send a waiting panel")),
        )
    }
}

fn timestamp(value: &Value) -> chrono::DateTime<chrono::Utc> {
    serde_json::from_value(value.clone()).expect("UTC RFC 3339 timestamp")
}

fn assert_idle(panel: &Value) {
    assert_eq!(panel["short"], "Idle");
    assert_eq!(panel["data"]["label"], "Idle");
    timestamp(&panel["data"]["startedAt"]);
    for field in ["expectEndAt", "next", "activeUntil"] {
        assert!(panel["data"].get(field).is_none(), "{panel}");
    }
}

#[tokio::test]
async fn create_add_and_manual_done_publish_the_current_item_and_the_visible_board() {
    // WHY: The hold commands must update the thread panel and its linked board together.
    // catches: Sending the newest item as current, restarting its timer, or exporting an unrelated hold.
    let sandbox = Sandbox::new();
    assert!(
        sandbox
            .run(&["hold", "--id", "unrelated", "--for", "none", "--label", "Other thread"])
            .status
            .success()
    );
    let stub = Stub::new().await;
    let first = "Sol fix";
    let second = "APK build";
    let (created, panel) = stub
        .run(
            &sandbox,
            &[
                "hold",
                "--id",
                "session-hold",
                "--for",
                "none",
                "--label",
                first,
                "--expect-s",
                "540",
            ],
            Some("204 No Content"),
        )
        .await;
    let created = stdout_json(&created);
    assert_eq!(panel["data"]["label"], first);
    assert!(panel["short"].as_str().unwrap().starts_with("Sol fix ~"));
    assert_eq!(panel["data"]["startedAt"], created["created_at"]);
    assert_eq!(
        (timestamp(&panel["data"]["expectEndAt"]) - timestamp(&created["created_at"])).num_seconds(),
        540
    );
    assert_eq!(
        (timestamp(&panel["data"]["activeUntil"]) - timestamp(&created["created_at"])).num_seconds(),
        270
    );
    let published = Instant::now();

    let (added, panel) = stub
        .run(
            &sandbox,
            &["hold", "add", "--no-estimate", "fixture: estimate outside this test", "session-hold", "--for", "none", "--label", second],
            Some("204 No Content"),
        )
        .await;
    assert_eq!(panel["data"]["label"], first);
    assert!(
        published.elapsed() >= Duration::from_millis(1900),
        "rapid writes must be throttled"
    );
    assert_eq!(panel["data"]["next"], second);
    assert_eq!(panel["data"]["startedAt"], created["created_at"]);
    let path = std::path::Path::new(panel["html"]["path"].as_str().unwrap());
    assert!(path.is_absolute() && path.starts_with(sandbox.state_root()) && path.extension().unwrap() == "html");
    let page = std::fs::read_to_string(path).unwrap();
    let (_, block) = page
        .split_once("<script id=\"vigil-board\" type=\"application/json\">")
        .unwrap();
    let snapshot: Value = serde_json::from_str(block.split_once("</script>").unwrap().0).unwrap();
    assert_eq!(snapshot["holds"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["holds"][0]["items"][0]["label"], first);
    assert_eq!(snapshot["holds"][0]["items"][1]["label"], second);

    let (_, panel) = stub
        .run(&sandbox, &["hold", "done", "session-hold", first], Some("204 No Content"))
        .await;
    assert_eq!(panel["data"]["label"], second);
    assert_eq!(panel["data"]["startedAt"], stdout_json(&added)["added_at"]);
    assert!(panel["data"].get("next").is_none());
    assert!(panel["data"].get("expectEndAt").is_none());
}

#[tokio::test]
async fn a_page_renamed_over_with_an_unchanged_body_is_sent_once_more() {
    // WHY: T3 pins the page's inode at PUT and answers 404 once it changes.
    // catches: Skipping the PUT on an unchanged body alone, leaving a replaced page unregistered.
    let sandbox = Sandbox::new();
    let stub = Stub::new().await;
    stub.run(
        &sandbox,
        &["hold", "--id", "renamed", "--for", "none", "--label", "Review"],
        Some("204 No Content"),
    )
    .await;
    let (_, idle) = stub.run(&sandbox, &["cold"], Some("204 No Content")).await;
    let page = std::path::PathBuf::from(idle["html"]["path"].as_str().unwrap());

    let output = stub.command(&sandbox, &["cold"]).output().unwrap();
    assert!(output.status.success());
    assert!(
        tokio::time::timeout(Duration::from_millis(1500), stub.listener.accept())
            .await
            .is_err(),
        "an unchanged body in the same file sends nothing"
    );

    let replacement = page.with_extension("swap");
    std::fs::write(&replacement, std::fs::read(&page).unwrap()).unwrap();
    std::fs::rename(&replacement, &page).unwrap();
    let (_, resent) = stub.run(&sandbox, &["cold"], Some("204 No Content")).await;
    assert_idle(&resent);
    assert_eq!(resent["data"], idle["data"]);

    let output = stub.command(&sandbox, &["cold"]).output().unwrap();
    assert!(output.status.success());
    assert!(
        tokio::time::timeout(Duration::from_millis(1500), stub.listener.accept())
            .await
            .is_err(),
        "the re-sent page is registered, so nothing more is sent"
    );
}

#[tokio::test]
async fn keepalive_publishes_a_sensed_end_then_replaces_a_released_hold_with_idle() {
    // WHY: Sensed ends run through keepalive and must advance the panel before the hold releases.
    // catches: Updating only from hold done or leaving the last item visible after keepalive releases.
    let sandbox = Sandbox::new();
    let stub = Stub::new().await;
    let file = sandbox.cwd().join("first");
    let file_work = "file:first";
    let file2 = sandbox.cwd().join("second");
    let file2_work = "file:second";
    let (_, panel) = stub
        .run(
            &sandbox,
            &["hold", "--id", "sensed", "--for", file_work, "--for", file2_work],
            Some("204 No Content"),
        )
        .await;
    assert_eq!(panel["data"]["label"], file_work);

    std::fs::write(file, "").unwrap();
    let (output, panel) = stub
        .run(&sandbox, &["keepalive", "sensed", "--max-s", "30"], Some("204 No Content"))
        .await;
    assert_eq!(stdout_json(&output)["status"], "pending");
    assert_eq!(panel["data"]["label"], file2_work);
    let active_until = timestamp(&panel["data"]["activeUntil"]);
    let generated_at = chrono::Utc::now();
    assert!((24..=30).contains(&(active_until - generated_at).num_seconds()));

    // Start the next command with a due tick without adding real-time sleeps.
    let watch_path = sandbox.state_root().join("watches/sensed.json");
    let mut watch: Value = serde_json::from_slice(&std::fs::read(&watch_path).unwrap()).unwrap();
    watch["last_tick_at"] = Value::Null;
    std::fs::write(watch_path, serde_json::to_vec(&watch).unwrap()).unwrap();
    std::fs::write(file2, "").unwrap();
    let (output, panel) = stub.run(&sandbox, &["keepalive", "sensed"], Some("204 No Content")).await;
    assert_eq!(stdout_json(&output)["status"], "fired");
    assert_idle(&panel);
}

#[tokio::test]
async fn cold_writes_idle_even_when_it_has_no_ids() {
    // WHY: An explicit cold command must clear an earlier waiting panel.
    // catches: Emitting idle only when cold has a watch id to cancel.
    let sandbox = Sandbox::new();
    let stub = Stub::new().await;
    let (_, panel) = stub
        .run(
            &sandbox,
            &["hold", "--id", "cold-hold", "--for", "none", "--label", "Review"],
            Some("204 No Content"),
        )
        .await;
    assert_eq!(panel["data"]["label"], "Review");
    let (_, panel) = stub.run(&sandbox, &["cold"], Some("204 No Content")).await;
    assert_idle(&panel);
    let output = stub.command(&sandbox, &["cold", "cold-hold"]).output().unwrap();
    assert_eq!(stdout_json(&output)["cancelled"], json!(["cold-hold"]));
    assert!(
        tokio::time::timeout(Duration::ZERO, stub.listener.accept()).await.is_err(),
        "already-idle writes are identical"
    );
}

#[tokio::test]
async fn partial_configuration_skips_io_and_http_failures_are_bounded_and_nonfatal() {
    // WHY: The panel is optional and an unavailable T3 must not break the hold.
    // catches: Using a partial configuration, swallowing HTTP errors, or leaving a request unbounded.
    let sandbox = Sandbox::new();
    let stub = Stub::new().await;
    let start = Instant::now();
    let (timed_out, panel) = stub
        .run(
            &sandbox,
            &["hold", "--id", "timeout", "--for", "none", "--label", "Running"],
            None,
        )
        .await;
    assert_eq!(panel["data"]["label"], "Running");
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "a stalled peer must time out after 2 s"
    );

    let (rejected, _) = stub
        .run(&sandbox, &["cold", "timeout"], Some("503 Service Unavailable"))
        .await;
    for output in [timed_out, rejected] {
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(stderr.lines().count(), 1, "{stderr}");
        assert!(stderr.starts_with("vigil: T3 waiting panel: "), "{stderr}");
        assert!(!stderr.contains("fixture-bearer"), "{stderr}");
    }

    let second = Sandbox::new();
    let command = stub.command(&second, &["hold", "--id", "partial"]);
    let partial = tokio::process::Command::from(command)
        .env_remove("T3_PANEL_TOKEN")
        .output()
        .await
        .unwrap();
    assert!(partial.status.success());
    assert!(partial.stderr.is_empty());
    assert!(tokio::time::timeout(Duration::ZERO, stub.listener.accept()).await.is_err());
    assert!(!second.state_root().join("panels").exists());
}

#[tokio::test]
async fn unicode_panel_labels_use_utf16_and_ellipsis() {
    // WHY: T3 validates each field by JavaScript string length.
    // catches: Taking 40 Rust chars, cutting an emoji in half, or omitting the ellipsis.
    let sandbox = Sandbox::new();
    let stub = Stub::new().await;
    let fits = format!("⏱{}😀", "a".repeat(37)); // 1 + 37 + 2 = 40
    let crosses_cut = format!("⏱{}😀a", "b".repeat(37)); // emoji would end at unit 40
    let (_, first) = stub
        .run(
            &sandbox,
            &["hold", "--id", "unicode", "--for", "none", "--label", &fits],
            Some("204 No Content"),
        )
        .await;
    assert_eq!(first["data"]["label"], fits);
    let (_, next) = stub
        .run(
            &sandbox,
            &["hold", "add", "--no-estimate", "fixture: estimate outside this test", "unicode", "--for", "none", "--label", &crosses_cut],
            Some("204 No Content"),
        )
        .await;
    assert_eq!(next["data"]["next"], format!("⏱{}…", "b".repeat(37)));
}

#[tokio::test]
async fn a_hanging_panel_put_does_not_delay_the_keepalive_answer() {
    // WHY: A released hold must answer before the panel server responds, even on the CLI.
    // catches: Awaiting the PUT on the keepalive path, including after writing the envelope.
    // Use RAM-backed storage for the 50 ms check so watch-file fsync latency is outside this test.
    let (sandbox, deadline) = match tempfile::tempdir_in("/dev/shm") {
        Ok(dir) => {
            let sandbox = Sandbox { dir };
            std::fs::create_dir(sandbox.cwd()).unwrap();
            (sandbox, Duration::from_millis(50))
        }
        Err(_) => (Sandbox::new(), Duration::from_secs(1)),
    };
    let stub = Stub::new().await;
    let (created, _) = stub
        .run(
            &sandbox,
            &["hold", "--id", "fast", "--for", "file:release"],
            Some("204 No Content"),
        )
        .await;
    assert_eq!(stdout_json(&created)["status"], "pending");

    std::fs::write(sandbox.cwd().join("release"), "").unwrap();
    let mut command = tokio::process::Command::from(stub.command(&sandbox, &["keepalive", "fast"]));
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let started = Instant::now();
    let mut answer = Vec::new();
    let (status, panel) = tokio::join!(
        async {
            stdout.read_to_end(&mut answer).await.unwrap();
            let status = child.wait().await.unwrap();
            assert!(started.elapsed() < deadline, "keepalive took {:?}", started.elapsed());
            status
        },
        tokio::time::timeout(Duration::from_secs(6), stub.request(None)),
    );
    assert!(status.success());
    assert_eq!(serde_json::from_slice::<Value>(&answer).unwrap()["status"], "fired");
    assert_idle(&panel.expect("release must still send idle"));
}

#[tokio::test]
async fn one_hundred_unchanged_keepalive_ticks_make_no_puts() {
    // WHY: A running hold can tick repeatedly without any visible panel change.
    // catches: Refreshing activeUntil or rewriting the board and PUTting on every quiet tick.
    use std::sync::Arc;
    use vigil::testing::{ManualClock, ScriptedJudge, default_config, spec_instant};
    use vigil::{HoldRequest, Vigil, WatchId};

    let sandbox = Sandbox::new();
    let stub = Stub::new().await;
    let url = format!("http://{}", stub.listener.local_addr().unwrap());
    let writer =
        vigil::t3_panel::PanelWriter::from_lookup(std::path::PathBuf::from(common::vigil_bin()), &sandbox.state_root(), |name| {
            match name {
                "T3_PANEL_URL" => Some(url.clone()),
                "T3_THREAD_ID" => Some("fixture-thread".into()),
                "T3_PANEL_TOKEN" => Some("fixture-bearer".into()),
                _ => None,
            }
        });
    let clock = Arc::new(ManualClock::new(spec_instant()));
    let vigil = Vigil::new(
        sandbox.state_root(),
        clock.clone(),
        Arc::new(ScriptedJudge::new()),
        default_config(),
    )
    .with_panel_writer(writer);
    let id = WatchId::parse("quiet").unwrap();
    vigil
        .hold(HoldRequest {
            id: Some("quiet".into()),
            work: vec!["none".into()],
            label: Some("Long task".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    let initial = tokio::time::timeout(Duration::from_secs(5), stub.request(Some("204 No Content")))
        .await
        .unwrap();
    assert_eq!(initial["data"]["label"], "Long task");
    for _ in 0..100 {
        clock.advance_secs(30);
        let outcome = vigil.tick_due(&id).await.unwrap();
        assert_eq!(outcome, vigil::TickOutcome::Ticked);
    }
    assert_eq!(vigil.store().load(&id).unwrap().tick, 100);
    assert!(
        tokio::time::timeout(Duration::from_millis(2250), stub.listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn too_many_requests_defers_the_next_put_until_retry_after() {
    // WHY: A rate-limited writer must respect the server's backoff across CLI processes.
    // catches: Treating 429 as an ordinary failure and sending again after the two-second throttle.
    let sandbox = Sandbox::new();
    let stub = Stub::new().await;
    let started = Instant::now();
    let (output, panel) = stub
        .run(
            &sandbox,
            &["hold", "--id", "limited", "--for", "none", "--label", "Build"],
            Some("429 Too Many Requests\r\nRetry-After: 3"),
        )
        .await;
    assert_eq!(panel["data"]["label"], "Build");
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        "vigil: T3 waiting panel: server returned 429\n"
    );
    let (_, panel) = stub.run(&sandbox, &["cold", "limited"], Some("204 No Content")).await;
    assert!(started.elapsed() >= Duration::from_millis(2900));
    assert_idle(&panel);
}
