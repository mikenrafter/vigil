"""Synthetic SQLite sources for context tests. Run only by the fixture builder."""
import json
import sqlite3
import sys

kind, path, *fields = sys.argv[1:]
with sqlite3.connect(path) as db:
    if kind == "t3":
        run, thread, native, timestamp = fields
        db.executescript("""
            CREATE TABLE orchestration_v2_projection_runs (
                run_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL,
                ordinal INTEGER NOT NULL, provider TEXT NOT NULL,
                provider_thread_id TEXT, status TEXT NOT NULL,
                requested_at TEXT NOT NULL, completed_at TEXT, payload_json TEXT NOT NULL
            );
            CREATE TABLE orchestration_v2_projection_threads (
                thread_id TEXT PRIMARY KEY, active_provider_thread_id TEXT
            );
            CREATE TABLE orchestration_v2_projection_provider_threads (
                provider_thread_id TEXT PRIMARY KEY, thread_id TEXT, provider TEXT NOT NULL,
                provider_session_id TEXT, updated_at TEXT NOT NULL, payload_json TEXT NOT NULL
            );
        """)
        db.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?, ?, 1, 'codex', ?, 'running', ?, NULL, '{}')",
            (run, thread, "provider-thread:child", timestamp),
        )
        db.execute(
            "INSERT INTO orchestration_v2_projection_threads VALUES (?, ?)",
            (thread, "provider-thread:child"),
        )
        db.execute(
            """INSERT INTO orchestration_v2_projection_provider_threads
               VALUES (?, ?, 'codex', ?, ?, json_object('nativeThreadRef',
                   json_object('driver', 'codex', 'nativeId', ?, 'strength', 'strong')))""",
            ("provider-thread:child", thread, "provider-session:child", timestamp, native),
        )
    elif kind in ("task", "profile", "prefix"):
        db.executescript("""
            CREATE TABLE orchestration_v2_projection_runs (
                run_id TEXT PRIMARY KEY, thread_id TEXT, provider_thread_id TEXT, payload_json TEXT
            );
            CREATE TABLE orchestration_v2_projection_threads (
                thread_id TEXT PRIMARY KEY, active_provider_thread_id TEXT
            );
            CREATE TABLE orchestration_v2_projection_provider_threads (
                provider_thread_id TEXT PRIMARY KEY, provider TEXT, payload_json TEXT
            );
            CREATE TABLE orchestration_v2_projection_subagents (
                subagent_id TEXT PRIMARY KEY, thread_id TEXT, run_id TEXT, child_thread_id TEXT, payload_json TEXT
            );
            CREATE TABLE orchestration_v2_projection_context_transfers (
                context_transfer_id TEXT PRIMARY KEY, source_thread_id TEXT, target_thread_id TEXT,
                target_run_id TEXT, type TEXT, status TEXT, payload_json TEXT
            );
        """)

        def bind(run, native, provider="codex", instance=None, task=None):
            binding = "provider-thread:" + native
            payload = {"nativeThreadRef": {"nativeId": native, "driver": provider}}
            if instance:
                payload["providerInstanceId"] = instance
            db.execute("INSERT OR IGNORE INTO orchestration_v2_projection_provider_threads VALUES (?, ?, ?)",
                       (binding, provider, json.dumps(payload)))
            db.execute("INSERT INTO orchestration_v2_projection_runs VALUES (?, 'child', ?, ?)",
                       (run, binding, json.dumps({"delegatedTaskId": task} if task else {})))

        if kind == "task":
            initial, followup, first_native, second_native = fields
            bind("initial-run", first_native)
            bind("followup-run", second_native, task=followup)
            db.executemany(
                "INSERT INTO orchestration_v2_projection_subagents VALUES (?, 'parent', 'parent-run', 'child', ?)",
                [(initial, '{"origin":"app_owned"}'), (followup, '{"origin":"app_owned"}')],
            )
            db.execute("INSERT INTO orchestration_v2_projection_context_transfers VALUES "
                       "('spawn', 'parent', 'child', 'initial-run', 'subagent_spawn', 'consumed', '{}')")
            db.execute("INSERT INTO orchestration_v2_projection_threads VALUES ('child', ?)",
                       ("provider-thread:" + second_native,))
        elif kind == "profile":
            run, native, instance = fields
            bind(run, native, provider="antigravity", instance=instance)
        else:
            first_native, second_native = fields
            for index in range(16):
                bind(f"common-prefix-{index:02}", first_native)
            bind("common-prefix-z", second_native)
            bind("common-prefix-z-longer", first_native)
    else:
        # Preserve neon-usage's wire paths. The usage values are decoys for the
        # current context at 1.9.10.1.
        def varint(value):
            result = bytearray()
            while value >= 128:
                result.append((value & 127) | 128)
                value >>= 7
            result.append(value)
            return bytes(result)

        def message(field, contents):
            return varint(field * 8 + 2) + varint(len(contents)) + contents

        def metadata(context, model):
            usage = message(4, b"\x10\x09\x28\x14")
            size = message(9, message(10, b"\x08" + varint(context)))
            return message(1, usage + size + message(19, model.encode()))

        db.execute("CREATE TABLE IF NOT EXISTS gen_metadata (idx INTEGER PRIMARY KEY, data BLOB, size INTEGER NOT NULL DEFAULT 0)")
        db.execute("INSERT INTO gen_metadata (idx, data) VALUES (?, ?)", (int(fields[0]), metadata(int(fields[1]), fields[2] if len(fields) > 2 else "gemini-3-pro")))
