# Integrations

vigil runs on its own: `change`, `condition` and `hold` watches need nothing
but the `vigil` binary. Each tool below adds one feature. When a tool is
missing, vigil either works without that feature or says so at the moment you
ask for it.

| Tool | What it adds | Without it |
|---|---|---|
| A judge endpoint | `fire = "judge"` watches | `watch_create` with `fire = "judge"` fails and names `VIGIL_JUDGE_URL` |
| Provider tools (`curl` with Claude credentials, `codex`, `agy`) | Live usage windows in `vigil usage`, advice and the credit check | That provider has no usage rows; the credit check reads Claude Code transcripts instead |
| `boat` | A `boat-budget` advisory seeded on first use | The advisories file starts empty, with a commented example |
| `qex` | `qex:JOB` and `idle:DIR` hold items | Creating such a hold fails and says where to get qex |
| T3 Code | Nothing in vigil itself; hold on its delegate tasks with `none` items | Nothing changes |
| BabelTele | Nothing in vigil itself; `VIGIL_COLD_SUMMARY` can ask for it | `cold` asks for a short plain summary |

Harness settings for Claude Code and Codex are at the end. Set them in any
case.

## The judge

The judge is an HTTP endpoint that answers typed questions about text. vigil
calls it "the judge, a Jev-style typed-decision endpoint". Laya is one
implementation.

**What vigil does with it.** A watch with `fire = "judge"` sends the changed
input text to `POST $VIGIL_JUDGE_URL/v1/predict` and fires when the answer
matches the watch's `judge_rule`. The request body is
`{"state": "...", "questions": {ID: {"type": "noul" | "choice" | "score", "instructions": "...", "criteria": ...}}}`.
The answer per question is `noul` (the probability of yes) with `confidence`,
`choice` with `probabilities`, or `score`. `docs/findings.md` section 1 has the
full schema. vigil calls `GET $VIGIL_JUDGE_URL/health` when you create a judge
watch and in `watch_status`.

**Without it.** Watches with `fire = "change"`, `"condition"` or `"hold"`
never call the judge. Creating a `fire = "judge"` watch fails at once:

```text
error: fire = judge needs the judge (a Jev-style typed-decision endpoint, such as Laya), and none answered at http://127.0.0.1:4010: start one, or set VIGIL_JUDGE_URL to where it listens. fire = change, condition and hold do not need a judge
```

If the judge goes down after the watch exists, a change still reaches the
agent within three ticks, marked as not judged.

**How to enable it.** Run a judge and point vigil at it. The default is
`http://127.0.0.1:4010`.

```sh
export VIGIL_JUDGE_URL=http://127.0.0.1:4010
```

Set the variable where the agent harness starts `vigil mcp`, for example in
the `env` of the MCP server entry.

## Provider usage

**What vigil does with it.** While a hold is live, each blocking call polls
provider usage at most once every 240 s across all vigil processes, and
stores the latest samples in `<root>/usage-state.json`:

- Claude, when `$HOME/.claude/.credentials.json` holds an OAuth access
  token: the OAuth usage endpoint through `curl`. The token goes to curl on
  stdin, never on its command line. When `$HOME/.claude` exists, or vigil
  runs inside a Claude Code session (`CLAUDE_CODE_SESSION_ID` is set), but
  there is no usable token, vigil does not poll Claude. `vigil usage` and
  advice then show Claude's 5-hour and weekly windows as `unknown` with the
  reason.
- Codex, when `codex` is on `PATH`: one `codex app-server` exchange.
- Gemini, when `agy` is on `PATH`: `agy --print /usage`.

Each probe gets 10 s. `vigil usage` (or `--json`) prints each window's quota
left and reset time in UTC. Advice shows the same lines. Neither one polls.
After a failed poll a window reads `unknown` with the error, never the older
number. A window that a successful poll no longer reports reads `unknown` at
once.

A main-session ("orchestrator") call checks every 4 minutes whether the
Claude account is spending usage credits. It reads the stored Claude windows:
a window at 100% used means on credits. When they cannot say (no Claude
reading, a failed poll, or a reading older than 480 s), vigil reads the
newest Claude Code transcripts instead. If neither source can answer, the
state is "unknown" and vigil keeps the last known state. When the state
changes, the call returns a `credit_state_changed` event and runs the hook in
`VIGIL_ON_CREDIT_CHANGE`, if set, with the new state as JSON on stdin.

**Without it.** A provider that is not set up has no rows and is never
polled.


## boat

Boat is a cloud sandbox service. Its CLI is `boat`.

**What vigil does with it.** The first time vigil reads the advisories file
(`~/.config/vigil/advisories.toml`, or `VIGIL_ADVISORIES_FILE`) and finds none,
it creates one. If `boat` is on `PATH` at that moment, the new file holds a
`boat-budget` advisory. That advisory runs `env BOAT_NO_UPDATE=1 <path to boat>
limits --json`, adds the plan's remaining hours to the prepaid credit hours,
and tells agents to prefer Boat for heavy work until 10 hours or fewer are
left. vigil stores the full
path it found, so a hook started with a shorter `PATH` still runs the same
`boat`.

**Without it.** The new file has no active advisory. It holds a header that
says `boat` was not found and the same advisory as a commented example.
`vigil advice` prints nothing.

**How to enable it.** Install `boat` before vigil first runs. If the file
already exists, vigil never adds the advisory by itself. Uncomment the
example, or add it with `vigil advisory add`:

```toml
[advisories.boat-budget]
probe = { kind = "cmd", argv = ["env", "BOAT_NO_UPDATE=1", "boat", "limits", "--json"], timeout_s = 15 }
extract = { name = "hours", json = "planIncluded.vmHoursRemaining+creditBalanceHours" }
condition = "hours <= threshold"
message_when_true = "Boat has {hours} hours left, plan and credit together (at or below {threshold}): run heavy jobs (builds, test suites) on this host, through a queue such as qex, instead of Boat."
message_when_false = "Boat has {hours} hours left, plan and credit together (above {threshold}): prefer Boat for heavy work (builds, test runs); run only one or two quick jobs locally."
cache_s = 600

[advisories.boat-budget.params]
threshold = 10
```

Change the threshold at runtime with `vigil advisory set boat-budget
threshold=15`.

**Reset time, units and the board.** `vigil board` draws every advisory as a
budget row. Add `resets` (a dotted path to an RFC 3339 string in the probe's
JSON), `unit` and, where the budget has no reset time to read, `window` to an
advisory's `extract`. The three live probes name the reset differently:

```toml
# boat limits --json: "subscriptionCurrentPeriodEnd": "2026-12-11T05:35:10.000Z"
extract = { name = "hours", json = "planIncluded.vmHoursRemaining+creditBalanceHours", resets = "subscriptionCurrentPeriodEnd", unit = "h" }

# usage-budget-probe: {"pct_left": 61.0, ..., "resets_at": "2026-11-22T07:40:00.281623Z"}
extract = { name = "pct", json = "pct_left", resets = "resets_at", unit = "%" }

# antigravity-budget-probe: {"pct_left": 0, "resets": "2026-11-22T07:49:45Z"}
extract = { name = "pct", json = "pct_left", resets = "resets", unit = "%" }
```

A reset that cannot be read never breaks the advisory: the board shows `reset
unknown: <reason>` and the advice entry carries `resets_error`.

Older `vigil` builds reject these keys and mark the advisory broken, so agents
running an old `vigil mcp` lose that budget's advice until they restart. Add
`resets`, `unit` and `window` to `advisories.toml` only once every running
`vigil` (MCP servers included) is a build that knows them.

Boat's daily launches (starts) are their own budget. `boat billing status
--json` gives `limits.starts.day` (`limit`, `used`, `remaining`) and no reset
time for the day window, so the advisory names the window instead of inventing
one. The owner's reserve rule is 50 launches:

```toml
[advisories.boat-starts]
probe = { kind = "cmd", argv = ["env", "BOAT_NO_UPDATE=1", "boat", "billing", "status", "--json"], timeout_s = 15 }
extract = { name = "starts", json = "limits.starts.day.remaining", unit = "starts", window = "daily window" }
condition = "starts <= reserve"
message_when_true = "Boat has {starts} launches left today (at or below the reserve of {reserve}): reuse your sandbox, do not start new ones."
message_when_false = "Boat has {starts} launches left today (above the reserve of {reserve})."
cache_s = 600

[advisories.boat-starts.params]
reserve = 50
```

## qex

qex is a local job queue: https://github.com/stephenc/qex.

**What vigil does with it.** Two hold items read qex:

- `qex:JOB` ends when the qex job ends. vigil runs `qex status JOB --json
  --no-logs` and stores the full job id.
- `idle:DIR` (or `--until-idle`, which means `idle:` the current directory)
  ends when no qex job at or under `DIR` is queued or running. vigil runs
  `qex list --under DIR --state active --json`.

**Without it.** Creating a hold with either item fails at once and writes
nothing. The same check covers `vigil hold add`, the `hold` and `hold_add`
tools, and `watch_create` with a `qex` or `qex_idle` input:

```text
error: qex:abc123 needs qex, a local job queue, and `qex` is not on PATH: install it (https://github.com/stephenc/qex), or wait on the work another way (pid:N, file:PATH, log:PATH?KEY=VALUE, until:RFC3339, none)
```

The other items (`pid:N`, `file:PATH`, `until:RFC3339`, `none`) do not need
qex.

**How to enable it.** Install qex so it is on the `PATH` that `vigil` runs
with (`cargo install qex`, or a release binary).

```sh
qex submit --name build --cpu 2 --mem 2GB -- cargo build
vigil hold --for qex:build --expect-s 600
```

## T3 Code

T3 Code can show a thread's current hold item and the next item in its waiting
panel. Vigil sends updates in the background when T3 supplies all three
variables, `T3_PANEL_URL`, `T3_THREAD_ID`, and `T3_PANEL_TOKEN`. The panel links
to an HTML board for the hold. A released hold or `vigil cold` puts the panel
in its idle state.

To keep a session's cache warm while a delegate task runs, use a `none` item
when there is no process or completion file to watch.

```sh
vigil hold --id work --for none --label review --expect-s 900
# later, when the delegate reports back:
vigil hold done work review
```

`--expect-s` gives a quiet overdue note at 1.5 times the estimate (at most 9
minutes over) and one interruption at twice the estimate. If the delegated
run writes a file when it finishes, `file:PATH` ends the item by itself.

**Without it.** Nothing changes.

## BabelTele

BabelTele is a compact session-summary format. vigil does not produce or read
it.

**What vigil does with it.** When an agent's work is done it calls `cold`.
`cold` cancels the session's watches and answers with a `next` instruction:

```text
Going cold: compact the session: queue one /compact carrying a summary of it (task, progress, in-flight ids, tools, the user's standing rules); a final message alone is not going cold, then end your turn. Nothing will wake you.
```

`VIGIL_COLD_SUMMARY` replaces the part between "Going cold: " and ", then end
your turn". The MCP server instructions use the same text.

**Without it.** Agents compact the session with a plain summary.

**How to enable it.** Set the variable where the harness starts vigil:

```sh
export VIGIL_COLD_SUMMARY="compact the session with an inline BabelTele summary"
```

Keep the phrase short. Codex reads only the first 512 characters of the
server instructions, and the default instructions use about 490 of them.

## Claude Code and Codex settings

`keepalive` blocks for up to 270 seconds by default (up to 3000 seconds for a
main session on a 1-hour prompt cache). Both harnesses need a setting so that
one call stays one round trip.

**Claude Code.** Claude Code moves any MCP call that runs longer than 2
minutes to a background task, so a 270-second `keepalive` costs two model
round trips. Raise that limit in `~/.claude/settings.json`:

```json
{
  "env": { "CLAUDE_CODE_MCP_AUTO_BACKGROUND_MS": "280000" }
}
```

Register the server:

```sh
claude mcp add vigil -- vigil mcp
```

**Codex.** Codex stops a tool call after `tool_timeout_sec`, and progress
notifications do not reset that timer. A Codex main session's window is
learned per model, up to 900 seconds ([calibrator](cache-calibrator.md)), and
vigil caps each wait at this timeout minus 60 seconds. Give vigil 960 seconds
in `~/.codex/config.toml`:

```toml
[mcp_servers.vigil]
command = "vigil"
args = ["mcp"]
tool_timeout_sec = 960
```

With 330 seconds, every wait stays at 270 seconds and the window never climbs.

**Advice in a hook.** `vigil advice` prints one `id: message` line per
advisory and exits 0 even when a probe fails. A PreToolUse hook in either
harness can run it before heavy shell commands (builds, test suites) and pass
the lines to the agent as extra context. Make the hook do nothing when
`vigil advice` fails or prints nothing, so a broken probe never blocks a
command.

## Notices in a hook

`vigil notices` is built to be a hook command. Wire it to the events that fire
at the start of a session and before each turn, and put its stdout into the
agent's context. Nothing is printed when no notice is pending, and a notice is
printed to a session once, across hooks, keepalive and the MCP `notices` tool.

```sh
# Claude Code / Codex SessionStart and UserPromptSubmit (hook JSON on stdin)
out="$(timeout 5 vigil notices --from-hook 2>/dev/null)" || exit 0
[ -n "$out" ] || exit 0
jq -n --arg event "$EVENT" --arg text "vigil notices:\n$out" \
  '{hookSpecificOutput: {hookEventName: $event, additionalContext: $text}}'
```

The session id each harness gives a hook or child process:

| Harness | Hook payload field | Environment | Status |
|---|---|---|---|
| Claude Code | `session_id` | `CLAUDE_CODE_SESSION_ID` (same value as the transcript file name under `~/.claude/projects`) | payload read by `bin/compact-advice-hook` and `bin/skill-watch-hook`; env var and transcript name checked on this host |
| Codex 0.170 | `session_id` (`turn_id` also present) | `CODEX_SESSION_ID`, `CODEX_THREAD_ID`, `T3CODE_THREAD_ID` in shell children; only `T3CODE_THREAD_ID` in MCP children | variable names checked live by Fable round-2 review; Codex hook environment unverified |
| Antigravity `agy` 1.5 | `conversationId` | Non-empty `ANTIGRAVITY_CONVERSATION_ID` and `ANTIGRAVITY_AGENT=1` observed in a live `agy` 1.5.13 shell child and in binary strings. **The `vigil mcp` child agy spawns has no `ANTIGRAVITY_*` variable** (measured 2026-11-21, `env -i` run); its parent process is named `agy`, which vigil reads from `/proc/<pid>/stat` (name and parent pid only, starting at the parent and deciding on the nearest known agent in `{claude, .claude-wrapped, codex, .codex-wrapped, agy, .agy-wrapped}`). agy kills any MCP tool call at 180 s, so every Antigravity keepalive window is 150 s and both keepalive tails and Antigravity `advice` calls start uncached advisories concurrently under a shared 15 s deadline returning finished entries in file order | payload recorded in the agy integration report; shell markers verified 2026-11-21 in the Neon TTL report; MCP child: no marker, `agy` parent comm (evidence-neon-mcp-live.md); `agy acp` (T3) parent name for the MCP child unverified |
| T3 Code | no hooks | `T3CODE_THREAD_ID` | observed in a T3 thread's environment |

`--from-hook`, keepalive and MCP collect every notice-only session name the
call sees: all present identity environment variables (`T3CODE_THREAD_ID`,
`CLAUDE_CODE_SESSION_ID`, `CODEX_SESSION_ID`, `CODEX_THREAD_ID`,
`ANTIGRAVITY_CONVERSATION_ID`) plus any hook payload ids (`--from-hook`), using
an agent ancestor only when none exist. A notice is pending only when no record
under any of those names contains it, and delivery is recorded under every name
the call sees so overlapping calls bridge across surfaces. Disjoint name sets
cannot be joined until some call sees both. A hook with no identity exits
non-zero without printing notices. A harness that has no hook but runs the MCP
server (T3) is covered by the keepalive envelope and the `notices` tool: the
server resolves its own identity.

When `CODEX_THREAD_ID` is non-blank, notice identity excludes
`CODEX_SESSION_ID`. Outside T3, we conservatively assume the session id may
be shared by an app-server hosting several threads; its live scope remains
unverified. Distinct thread ids keep those threads independent. Without a
thread id, the session id remains a fallback name.

After installing, restart long-lived `vigil mcp` servers. Older servers record a delivery under one name only, so a session they serve can see a notice
again through its other names. (Their locking is compatible: they also take the
directory lock first.) For one
release, cleanup retains legacy `<hash>.lock` files, including orphan locks,
to preserve the inodes still used by older processes. Restarting is required
before relying on once-per-session delivery across old and new callers.
