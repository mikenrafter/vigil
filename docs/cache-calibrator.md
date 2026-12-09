# Codex cache-window calibrator

Codex does not say how long it keeps a prompt cache. Until this change, every
Codex orchestrator call blocked for a fixed 270 s. The calibrator learns the
window per model from Codex's own rollout logs. Idle Codex sessions then wake
less often, and a model whose cache dies early gets a shorter window. Claude
is not calibrated: its transcript states the TTL (`docs/spec.md`, "Window").

Code: `src/calibrate.rs`. Tests: `src/calibrate_tests.rs`.

## The evidence (2026-12-09)

Source: `codex_cache_gaps.py` over `~/.codex/sessions`, 27,736 pairs of
consecutive requests. Reuse means the next request's `cached_input_tokens`
divided by the previous request's `input_tokens`; pairs whose prompt shrank
(compaction) are left out.

| idle gap | pairs | warm (reuse ≥ 0.8) | cold (< 0.2) |
|---|---:|---:|---:|
| 120–180 s | 126 | 90% | 6% |
| 180–240 s | 66 | 89% | 6% |
| 240–300 s | 164 | 96% | 4% |
| 300–420 s | 45 | 96% | 2% |
| 420–600 s | 32 | 84% | 6% |
| 600–900 s | 27 | 81% | 7% |
| 900–1200 s | 15 | 93% | 7% |
| 1200–1800 s | 11 | 73% | 18% |
| 1800–3600 s | 11 | 55% | 36% |

Warm caches usually outlive 270 s: about 95% still hit at 7 minutes and about
83% at 15 minutes. Misses cluster by day. On 2026-10-08, 22 of the 38 cold
pairs between 1 minute and 2 hours came after gaps of 1 to 3 minutes. That
points to load-dependent eviction rather than a fixed TTL, so a learned
window that backs off quickly is a better fit than a fixed one.

## The rule (owner design, option B, 2026-12-09)

| | Codex |
|---|---|
| start, for a model with no state | 330 s |
| each hit at the current window | + 20 s |
| each miss | × 0.6 |
| bounds | 180–900 s |
| incident pause | two evictions within 1 h stop climbing for 1 h; misses still cut |
| one eviction | misses within 60 s of a group's earliest event time, across sessions (`calibrate::SAME_EVICTION_S`) |

The owner's staircase climbs through blocks: block j holds j levels, each
repeated j times, starting at 5 minutes. The linear fit 5.5 min + 0.34 min per
hit (330 s + 20 s) stays within 10% of the staircase. The owner accepted a
linear version within 15%.

Bounds live in one table (`calibrate::RULES`), one row per provider. Only Codex
has a row.

## What is a hit or a miss

When a Codex orchestrator call blocks for its whole window and no watch ends
it early, vigil records the wait in the shared ledger. The next call reads the
rollout and finds two requests:

- **prev**: the last request finished before the wait ended (the one that
  issued the call)
- **next**: the first request finished after the wait ended

Reuse = `cached_input_tokens(next) / input_tokens(prev)`. Reuse ≥ 0.8 is a
hit, < 0.2 a miss, anything between is ignored.

**A request is a `token_count` whose cumulative total advanced.** Codex also
writes `token_count` notifications (usage and rate-limit updates, compaction
summaries) that repeat the previous request's `total_token_usage`; they are
not model requests, and taking one for the next request would let a warm
repeat hide a cold request. The scan therefore remembers the last accepted
`total_token_usage.total_tokens` and emits no request for an unchanged one.
A notification with no valid total is ambiguous and is skipped too. A smaller
total (a counter reset) counts as a restart, so nothing is judged across it.
The first accepted notification keeps its own timestamp, `session_meta`,
`compacted` and model changes are read whether or not a notification is
skipped, and a wake with no accepted next request stays pending. Live
resolution and backfill share this scan.

The wait is ignored, and changes nothing, when:

- the prompt shrank (`input(next) < 0.9 × input(prev)`) or a `compacted` record
  falls between the two requests;
- the model changed, or either model is unknown (no `turn_context` in the
  last 4 MiB read);
- the session restarted (a `session_meta` record between the two, or a newer
  rollout file for the thread);
- the previous prompt is under 1,024 tokens;
- the host slept: wall time and monotonic time differ by more than 10 s
  across the wait;
- a request finished more than 60 s into the wait (the session was busy);
- the gap between the two requests runs more than 120 s past the wait;
- no next request appears within 2 hours.

**Only evidence about the current window moves it.** A hit climbs only if the
wait lasted at least the current window. A miss cuts only if the wait was at
most the window plus 60 s. Every classified hit and miss is still counted.
Because of this, eight sessions that all probed 330 s and all missed cut the
window once (330 → 198), not eight times. A wait clamped below the window by
Codex's tool timeout cannot make the window grow.

**The incident pause counts evictions, not sessions.** Every classified miss
is accounted for the pause, before the wait-length check that decides whether
it cuts. By the owner's definition (Q-23, 2026-12-09: "one eviction = one
miss") misses within 60 s of a group's earliest event time, across sessions,
are one eviction. A miss more than 60 s and at most one hour from that anchor
is a second eviction: climbing freezes until one hour after the later event.
So eight sessions missing within a second cut once and do not pause, while
misses 61 s apart pause and misses 59 s apart do not. Misses at 0, 50 and
100 s start a second group at 100 s and pause until 3700 s. Misses at 0, 60
and 120 s start a second group at 120 s.

The comparison uses absolute event-time distance. A same-group pair keeps
the earlier event as `eviction_started_at`; a distinct pair keeps the later
event as the active group and pauses until that event plus one hour. The
larger `paused_until` is kept, so two sessions resolving in either order
reach the same state. Event times are cut to whole seconds before the
comparison, the precision the ledger stores, so a miss read back from the
ledger compares the same as a fresh one. `last_miss_at` records the latest
miss for the `vigil calibrate` report. Only the active group is remembered,
so this does not guarantee order independence for three or more
out-of-order misses.

## Codex's tool timeout

Codex cuts an MCP call at `tool_timeout_sec`. The calibrated wait is capped at
that timeout minus 60 s. vigil reads the timeout from
`$CODEX_HOME/config.toml` (else `~/.codex/config.toml`), from any
`[mcp_servers.*]` entry named `vigil` or whose `command` is a file named
`vigil`. With no timeout configured, the cap is the old 270 s. The README's
`tool_timeout_sec = 330` caps waits at 270 s, so the window never climbs. To
let it reach 900 s, set `tool_timeout_sec = 960`.

## State and visibility

- Ledger: `<state root>/cache-calibration.json`. It holds one entry per
  `<provider>/<model>` (window, hits, misses, last miss, pause end) and one
  per Codex thread (last model, pending wait). Every session reads and writes
  it with one locked read-modify-write (`flock` plus an atomic replace).
  Threads not seen for 24 h are dropped.
- Envelope: `"cache": {"ttl": "unknown", "source": "calibrated",
  "interval_s": 350, "calibration": {"model": "gpt-6.2-sol", "window_s": 350,
  "hits": 1, "misses": 0, "paused": false, "ceiling_s": 900}}`. On a fallback:
  `{"ttl": "5m", "source": "codex-default", "interval_s": 270, "calibration":
  {"fallback": "no Codex rollout for this session"}}`. The other reasons are
  `no CODEX_THREAD_ID`, `no Codex sessions directory`, `the Codex rollout is
  unreadable` and `no model in the Codex rollout`.
- `vigil calibrate show [--json]`, `vigil calibrate reset [--model M]`.
- `vigil calibrate backfill` seeds models that have no state from existing
  rollouts, using the same classification. It differs in three ways: it
  ignores gaps under 180 s, it treats a hit's gap minus 60 s as the wait
  (the next request's own run time), and it cannot detect host suspend. A
  first run over 453 local rollouts (2026-12-09) seeded windows from 240 s
  (gpt-5.6-luna, after the 2026-10-08 misses) to 510 s.

## Known limits

- Only the orchestrator's automatic window is calibrated. Subagent calls and
  explicit `max_s` keep their old rules, including the 270 s explicit ceiling
  for Codex.
- In a long autonomous turn whose `turn_context` is more than 4 MiB back in
  the rollout, the model is unknown. Waits are then ignored, and the window
  comes from the thread's last known model.
