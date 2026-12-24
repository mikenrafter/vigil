//! Independent oracle for the quiz trigger (spec: vigil.research/quiz-trial/spec.md, with the
//! "State model" section overriding earlier ones).
//!
//! The reference model below is a batch fold over the transcript prefix at each hook point. It
//! shares no code with production: it only calls `vigil::hooks::run` in-process and reads the
//! `quiz-claims.jsonl` log that run writes.
//!
//! Two modes:
//! * exact: every hook is caught up (small histories). Each hook's new log rows are compared row
//!   for row with the model, and the instruction text is checked against the top row.
//! * large: histories bigger than the per-hook scan budget. Only the six invariants are checked,
//!   plus liveness (repeated hooks with no new rows reach a claim).
//!
//! Knobs (all optional): QUIZ_ORACLE_SEED (u64, default 20261223), QUIZ_ORACLE_CASES (exact cases
//! per provider, default 150), QUIZ_ORACLE_LARGE_MB (default 24), QUIZ_ORACLE_OVERSIZE_MB
//! (default 8, the size of a row that must count as over SCAN_BYTES), QUIZ_ORACLE_LARGE_CASES
//! (default 2 per provider).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use vigil::hooks::{Provider, run};

const BAND: u64 = 100_000;
const TOP: u64 = 400_000;
const CAP: usize = 64;
const NSK: usize = 14;
const INSTR: &str = "mcp__vigil__quiz";
const LOG_NAME: &str = "quiz-claims.jsonl";
const LIVENESS_MAX: usize = 600;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn skill_name(i: usize) -> String {
    format!("sk{i:03}")
}

// ---------------------------------------------------------------- PRNG

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pct(&mut self, p: u64) -> bool {
        self.below(100) < p
    }
}

// ---------------------------------------------------------------- rows and ops

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Prov {
    Claude,
    Codex,
}

impl Prov {
    fn name(self) -> &'static str {
        match self {
            Prov::Claude => "claude",
            Prov::Codex => "codex",
        }
    }
    fn provider(self) -> Provider {
        match self {
            Prov::Claude => Provider::ClaudeCode,
            Prov::Codex => Provider::Codex,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum ReadUse {
    N(u64),
    Zero,
    Absent,
}

#[derive(Clone, Copy, Debug)]
enum Rej {
    Pipeline,
    Chain,
    Sed,
    Head,
    Template,
    Heredoc,
    OtherStmt,
    WriteStdin,
    UnknownRoot,
    NotSkillMd,
    Failed,
    Truncated,
    NoOutput,
    LiveSession,
    Catalog,
}

#[derive(Clone, Debug)]
enum XForm {
    Single(usize),
    Multi(Vec<usize>),
    TwoStmts(usize, usize),
    Relative(usize),
    PartialFail(usize, usize),
    Reject(Rej, usize),
}

impl XForm {
    fn accepted(&self) -> Vec<usize> {
        match self {
            XForm::Single(s) | XForm::Relative(s) => vec![*s],
            XForm::Multi(v) => v.clone(),
            XForm::TwoStmts(a, b) => vec![*a, *b],
            XForm::PartialFail(a, _) => vec![*a],
            XForm::Reject(..) => vec![],
        }
    }
}

#[derive(Clone, Debug)]
enum Row {
    /// A usable usage observation of `n` context tokens (n >= 1).
    Usage(u64),
    /// Claude: a main assistant row whose tool_use reads a SKILL.md outside every skill root,
    /// carrying usage `n`. Not a read, still a usage record.
    ForeignRead(u64),
    Zero,
    /// Claude: `<synthetic>` assistant row, zero usage. Codex: a `token_usage_record` row. Neither
    /// is a usage observation: both are ignored (Claude per the orchestrator's round 3 ruling).
    Synthetic,
    /// Codex: `token_count` with `info: null`.
    NullInfo,
    Malformed,
    /// A valid usage row of `n` tokens padded past SCAN_BYTES.
    Oversize(u64),
    /// Claude only: sidechain assistant row with usage; ignored.
    SideUsage(u64),
    Compact,
    /// Claude only: sidechain compact summary; ignored.
    SideCompact,
    Filler,
    /// Claude read of one skill (Read tool, file_path), the row carries its own usage.
    ReadC {
        skill: usize,
        mstack: bool,
        usage: ReadUse,
    },
    /// Codex exec call row and its output row.
    ReadX(XForm),
}

#[derive(Clone, Copy, Debug)]
enum Hk {
    Prompt,
    Tool,
}

#[derive(Clone, Debug)]
enum Op {
    Rows(Vec<Row>),
    Hook(Hk),
    /// Hook carrying `agent_id`: must do nothing.
    Sub(Hk),
    /// The same hook delivered twice.
    Replay(Hk),
    /// The transcript file is replaced by a copy with a new inode.
    Copy,
    /// A hook with no transcript_path (stands in for an entry from before the quiz).
    Seed,
    /// SessionStart(compact) with no new transcript rows: must change nothing.
    SessionCompact,
}

// ---------------------------------------------------------------- reference model

struct Rec {
    skill: usize,
    seq: usize,
    count: Option<u64>,
}

struct Fold {
    cur: Option<u64>,
    recs: Vec<Rec>,
    evicted: u64,
}

fn last_main_compact(rows: &[Row]) -> Option<usize> {
    rows.iter().rposition(|r| matches!(r, Row::Compact))
}

fn add_read(f: &mut Fold, seq: &mut usize, skill: usize, count: Option<u64>) {
    *seq += 1;
    if let Some(r) = f.recs.iter_mut().find(|r| r.skill == skill) {
        r.seq = *seq;
        r.count = count;
        return;
    }
    if f.recs.len() == CAP {
        let idx = (0..f.recs.len())
            .min_by_key(|&i| (f.recs[i].seq, skill_name(f.recs[i].skill)))
            .unwrap();
        f.recs.remove(idx);
        f.evicted += 1;
    }
    f.recs.push(Rec {
        skill,
        seq: *seq,
        count,
    });
}

fn fold(prov: Prov, rows: &[Row], boundary: Option<usize>) -> Fold {
    let start = boundary.map_or(0, |b| b + 1);
    let mut f = Fold {
        cur: None,
        recs: vec![],
        evicted: 0,
    };
    let mut seq = 0usize;
    // Claude: the last usage-bearing row at or before this point. None = no row yet,
    // Some(None) = that row is unusable, Some(Some(n)) = usable.
    let mut last: Option<Option<u64>> = None;
    // Codex: accepted reads waiting for the first usage row after their call row.
    let mut pending: Vec<usize> = vec![];
    for r in &rows[start..] {
        match (prov, r) {
            (Prov::Claude, Row::Usage(n) | Row::ForeignRead(n)) => {
                last = Some(Some(*n));
                f.cur = Some(*n);
            }
            (Prov::Claude, Row::Zero | Row::Malformed | Row::Oversize(_) | Row::NullInfo) => {
                last = Some(None);
                // slice2b 10: current size carries; strict read counts above remain unknown.
            }
            (Prov::Claude, Row::ReadC { skill, usage, .. }) => {
                match usage {
                    ReadUse::N(n) => {
                        last = Some(Some(*n));
                        f.cur = Some(*n);
                    }
                    ReadUse::Zero => {
                        last = Some(None);
                        // slice2b 10: a zero read clears its age, not current size.
                    }
                    ReadUse::Absent => {}
                }
                let count = match last {
                    Some(Some(n)) => Some(n),
                    _ => None,
                };
                add_read(&mut f, &mut seq, *skill, count);
            }
            (Prov::Codex, Row::Usage(n)) => {
                for s in pending.drain(..) {
                    add_read(&mut f, &mut seq, s, Some(*n));
                }
                f.cur = Some(*n);
            }
            (Prov::Codex, Row::Zero | Row::NullInfo | Row::Malformed | Row::Oversize(_)) => {
                for s in pending.drain(..) {
                    add_read(&mut f, &mut seq, s, None);
                }
                // slice2b 10: current size carries; strict read counts above remain unknown.
            }
            (Prov::Codex, Row::ReadX(form)) => pending.extend(form.accepted()),
            _ => {}
        }
    }
    f
}

fn eligible(f: &Fold, cur: u64) -> Vec<(String, u64)> {
    let mut v: Vec<(String, u64)> = f
        .recs
        .iter()
        .filter_map(|r| match r.count {
            Some(c) if c + BAND <= cur => Some((skill_name(r.skill), c)),
            _ => None,
        })
        .collect();
    v.sort();
    v
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Exp {
    band: u64,
    measured: u64,
    skills: Vec<(String, u64)>,
    outcome: &'static str,
    catchup: bool,
    evicted: u64,
}

struct Model {
    prov: Prov,
    epoch_ord: usize,
    boundary: Option<usize>,
    claimed: u64,
    prev: Option<u64>,
}

struct HookOut {
    exp: Vec<Exp>,
    cur: Option<u64>,
    elig: BTreeMap<String, u64>,
}

impl Model {
    fn new(prov: Prov) -> Self {
        Model {
            prov,
            epoch_ord: 0,
            boundary: None,
            claimed: 0,
            prev: None,
        }
    }

    fn rewind(&mut self) {
        self.prev = None;
    }

    /// `claim` is false for SessionStart(compact): it records its caught-up measurement like any
    /// hook but claims nothing.
    fn hook(&mut self, rows: &[Row], claim: bool) -> HookOut {
        let b = last_main_compact(rows);
        if b != self.boundary {
            if b.is_some() {
                self.epoch_ord += 1;
                self.claimed = 0;
                self.prev = None;
            }
            self.boundary = b;
        }
        let f = fold(self.prov, rows, b);
        let Some(cur) = f.cur else {
            return HookOut {
                exp: vec![],
                cur: None,
                elig: BTreeMap::new(),
            };
        };
        let elig_all = eligible(&f, cur);
        let elig: BTreeMap<String, u64> = elig_all.iter().cloned().collect();
        let top = (cur / BAND).min(TOP / BAND) * BAND;
        let mut exp = vec![];
        if claim && top > self.claimed {
            let top_has_prev = self.prev.is_some_and(|p| p < top);
            let catchup = !top_has_prev;
            let mut band = self.claimed + BAND;
            while band <= top {
                let mut outcome = "skipped";
                let mut skills = vec![];
                if band == top && top_has_prev {
                    skills = elig_all.clone();
                    outcome = if skills.is_empty() {
                        "empty"
                    } else {
                        "triggered"
                    };
                }
                exp.push(Exp {
                    band,
                    measured: cur,
                    skills,
                    outcome,
                    catchup,
                    evicted: f.evicted,
                });
                band += BAND;
            }
            self.claimed = top;
        }
        self.prev = Some(cur);
        HookOut {
            exp,
            cur: Some(cur),
            elig,
        }
    }
}

// ---------------------------------------------------------------- environment and transcript writing

struct Env {
    tmp: tempfile::TempDir,
    prov: Prov,
    home: PathBuf,
    state: PathBuf,
    xdg_state: PathBuf,
    transcript: PathBuf,
    sid: String,
    n: u64,
    last_hook_ino: Option<u64>,
    log_path: Option<PathBuf>,
}

fn append(path: &Path, bytes: &[u8]) {
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    f.write_all(bytes).unwrap();
}

fn usage_json(n: u64) -> Value {
    let input = n.min(1 + n % 7);
    let rest = n - input;
    let creation = rest / 4;
    let read = rest - creation;
    json!({
        "input_tokens": input,
        "cache_creation_input_tokens": creation,
        "cache_read_input_tokens": read,
        "output_tokens": 9
    })
}

fn zero_usage_json() -> Value {
    json!({
        "input_tokens": 0,
        "cache_creation_input_tokens": 0,
        "cache_read_input_tokens": 0,
        "output_tokens": 0
    })
}

fn stmt(cmd: &str) -> String {
    format!(
        "text(await tools.exec_command({{cmd:{},\"max_output_tokens\":12000}}));",
        serde_json::to_string(cmd).unwrap()
    )
}

#[derive(Clone, Copy)]
enum Res {
    Ok,
    Fail,
    Trunc,
    Live,
}

impl Env {
    fn new(prov: Prov, nskills: usize) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        let state = tmp.path().join("state-root");
        let xdg_state = tmp.path().join("xdg-state");
        let tdir = tmp.path().join("transcripts");
        for d in [&home, &state, &xdg_state, &tdir] {
            fs::create_dir_all(d).unwrap();
        }
        for root in [
            ".claude/skills",
            "mstack/skills",
            ".codex/skills",
            ".agents/skills",
        ] {
            for i in 0..nskills {
                let d = home.join(root).join(skill_name(i));
                fs::create_dir_all(&d).unwrap();
                fs::write(
                    d.join("SKILL.md"),
                    format!("---\nname: {}\n---\nbody\n", skill_name(i)),
                )
                .unwrap();
            }
        }
        let sid = "00000000-0000-4000-8000-0000000000aa".to_string();
        let transcript = tdir.join(format!("{sid}.jsonl"));
        let mut env = Env {
            tmp,
            prov,
            home,
            state,
            xdg_state,
            transcript,
            sid,
            n: 0,
            last_hook_ino: None,
            log_path: None,
        };
        if prov == Prov::Codex {
            let line = env.codex_env(
                "session_meta",
                json!({
                    "session_id": env.sid,
                    "id": env.sid,
                    "timestamp": "2026-12-23T10:00:00.000Z",
                    "cwd": env.home.display().to_string(),
                    "originator": "T3 Code",
                    "cli_version": "0.170.0",
                    "source": "vscode",
                    "model_provider": "openai"
                }),
            );
            append(&env.transcript, format!("{line}\n").as_bytes());
        } else {
            fs::write(&env.transcript, b"").unwrap();
        }
        env
    }

    fn tick(&mut self) -> u64 {
        self.n += 1;
        self.n
    }

    fn ts(&self) -> String {
        let n = self.n;
        format!(
            "2026-12-23T{:02}:{:02}:{:02}.{:03}Z",
            (n / 3_600_000) % 24,
            (n / 60_000) % 60,
            (n / 1000) % 60,
            n % 1000
        )
    }

    fn lookup_map(&self) -> BTreeMap<String, String> {
        let h = &self.home;
        let mut m = BTreeMap::new();
        m.insert("HOME".into(), h.display().to_string());
        m.insert(
            "XDG_CONFIG_HOME".into(),
            h.join(".config").display().to_string(),
        );
        m.insert(
            "XDG_STATE_HOME".into(),
            self.xdg_state.display().to_string(),
        );
        m.insert(
            "INSTALLED_SKILLS".into(),
            h.join(".claude/skills").display().to_string(),
        );
        m.insert(
            "MSTACK_SKILLS".into(),
            h.join("mstack/skills").display().to_string(),
        );
        m.insert(
            "CODEX_SKILLS".into(),
            h.join(".codex/skills").display().to_string(),
        );
        m
    }

    // ---- Claude rows

    fn c_asst(&mut self, content: Value, usage: Option<Value>, model: &str, side: bool) -> String {
        let n = self.tick();
        let mut msg = json!({
            "model": model,
            "id": format!("msg_{n}"),
            "type": "message",
            "role": "assistant",
            "content": content,
            "stop_reason": "end_turn"
        });
        if let Some(u) = usage {
            msg["usage"] = u;
        }
        json!({
            "parentUuid": null,
            "isSidechain": side,
            "type": "assistant",
            "message": msg,
            "uuid": format!("u-{n}"),
            "timestamp": self.ts(),
            "sessionId": self.sid
        })
        .to_string()
    }

    fn c_user(&mut self, content: Value, extra: &[(&str, Value)]) -> String {
        let n = self.tick();
        let mut v = json!({
            "parentUuid": null,
            "isSidechain": false,
            "type": "user",
            "message": {"role": "user", "content": content},
            "uuid": format!("u-{n}"),
            "timestamp": self.ts(),
            "sessionId": self.sid
        });
        for (k, x) in extra {
            v[*k] = x.clone();
        }
        v.to_string()
    }

    fn c_tool_use(&mut self, path: &str, usage: Option<Value>) -> Vec<String> {
        let id = format!("toolu_{}", self.n + 1);
        let a = self.c_asst(
            json!([{"type": "tool_use", "id": id, "name": "Read", "input": {"file_path": path}}]),
            usage,
            "claude-opus-5-5",
            false,
        );
        let r = self.c_user(
            json!([{"tool_use_id": id, "type": "tool_result", "content": "1\tbody"}]),
            &[],
        );
        vec![a, r]
    }

    fn claude_lines(&mut self, r: &Row) -> Vec<String> {
        let text = || json!([{"type": "text", "text": "ok"}]);
        match r {
            Row::Usage(n) => vec![self.c_asst(text(), Some(usage_json(*n)), "claude-opus-5-5", false)],
            Row::ForeignRead(n) => {
                let p = self.home.join("elsewhere/foreign/SKILL.md");
                self.c_tool_use(&p.display().to_string(), Some(usage_json(*n)))
            }
            Row::Zero => vec![self.c_asst(text(), Some(zero_usage_json()), "claude-opus-5-5", false)],
            Row::Synthetic => vec![self.c_asst(
                json!([{"type": "text", "text": "No response requested."}]),
                Some(zero_usage_json()),
                "<synthetic>",
                false,
            )],
            Row::Malformed => vec![
                r#"{"type":"assistant","message":{"usage":{"input_tokens":3,"cache_read_input_tokens":"#
                    .to_string(),
            ],
            Row::Oversize(n) => {
                let pad = "x".repeat(oversize_bytes());
                vec![self.c_asst(
                    json!([{"type": "text", "text": pad}]),
                    Some(usage_json(*n)),
                    "claude-opus-5-5",
                    false,
                )]
            }
            Row::SideUsage(n) => vec![self.c_asst(text(), Some(usage_json(*n)), "claude-opus-5-5", true)],
            Row::Compact => vec![self.c_user(
                json!("This session is being continued from a previous conversation."),
                &[
                    ("isCompactSummary", json!(true)),
                    ("isVisibleInTranscriptOnly", json!(true)),
                ],
            )],
            Row::SideCompact => {
                let mut s = self.c_user(
                    json!("sidechain summary"),
                    &[("isCompactSummary", json!(true))],
                );
                let mut v: Value = serde_json::from_str(&s).unwrap();
                v["isSidechain"] = json!(true);
                s = v.to_string();
                vec![s]
            }
            Row::Filler => vec![self.c_user(json!("hello"), &[])],
            Row::ReadC {
                skill,
                mstack,
                usage,
            } => {
                let root = if *mstack {
                    "mstack/skills"
                } else {
                    ".claude/skills"
                };
                let p = self
                    .home
                    .join(root)
                    .join(skill_name(*skill))
                    .join("SKILL.md");
                let u = match usage {
                    ReadUse::N(n) => Some(usage_json(*n)),
                    ReadUse::Zero => Some(zero_usage_json()),
                    ReadUse::Absent => None,
                };
                self.c_tool_use(&p.display().to_string(), u)
            }
            Row::NullInfo | Row::ReadX(_) => panic!("codex-only row in a Claude history: {r:?}"),
        }
    }

    // ---- Codex rows

    fn codex_env(&mut self, typ: &str, payload: Value) -> String {
        let n = self.n;
        self.n += 1;
        format!(
            "{{\"timestamp\":\"{}\",\"ordinal\":{},\"type\":\"{}\",\"payload\":{}}}",
            self.ts(),
            n,
            typ,
            payload
        )
    }

    fn token_count(&mut self, input: u64, pad: usize) -> String {
        let mut p = json!({
            "type": "token_count",
            "info": {
                "total_token_usage": {
                    "input_tokens": input * 2 + 123_456,
                    "cached_input_tokens": 1000,
                    "cache_write_input_tokens": 0,
                    "output_tokens": 400,
                    "reasoning_output_tokens": 0,
                    "total_tokens": input * 2 + 123_856
                },
                "last_token_usage": {
                    "input_tokens": input,
                    "cached_input_tokens": input / 2,
                    "cache_write_input_tokens": 0,
                    "output_tokens": 7,
                    "reasoning_output_tokens": 0,
                    "total_tokens": input + 7
                },
                "last_usage_includes_reasoning": true,
                "model_context_window": 475000
            },
            "rate_limits": {"limit_id": "codex"}
        });
        if pad > 0 {
            p["pad"] = json!("x".repeat(pad));
        }
        self.codex_env("event_msg", p)
    }

    fn codex_read_lines(&mut self, form: &XForm) -> Vec<String> {
        let home = self.home.display().to_string();
        let abs = |s: usize| -> String {
            if s.is_multiple_of(2) {
                format!("{home}/.agents/skills/{}/SKILL.md", skill_name(s))
            } else {
                format!("{home}/.codex/skills/{}/SKILL.md", skill_name(s))
            }
        };
        let rel = |s: usize| format!(".agents/skills/{}/SKILL.md", skill_name(s));
        let mut stmts: Vec<String> = vec![];
        let mut results: Vec<Res> = vec![];
        let mut emit_output = true;
        let mut catalog: Option<String> = None;
        match form {
            XForm::Single(s) => {
                stmts.push(stmt(&format!("cat {}", abs(*s))));
                results.push(Res::Ok);
            }
            XForm::Multi(v) => {
                let ops: Vec<String> = v.iter().map(|s| abs(*s)).collect();
                stmts.push(stmt(&format!("cat {}", ops.join(" "))));
                results.push(Res::Ok);
            }
            XForm::TwoStmts(a, b) => {
                stmts.push(stmt(&format!("cat {}", abs(*a))));
                stmts.push(stmt(&format!("cat {}", abs(*b))));
                results.extend([Res::Ok, Res::Ok]);
            }
            XForm::Relative(s) => {
                stmts.push(stmt(&format!("cat {}", rel(*s))));
                results.push(Res::Ok);
            }
            XForm::PartialFail(a, b) => {
                stmts.push(stmt(&format!("cat {}", abs(*a))));
                stmts.push(stmt(&format!("cat {}", abs(*b))));
                results.extend([Res::Ok, Res::Fail]);
            }
            XForm::Reject(rej, s) => {
                let p = abs(*s);
                let one = |cmd: String, res: Res| (vec![stmt(&cmd)], vec![res]);
                let (st, rs) = match rej {
                    Rej::Pipeline => one(format!("cat {p} | head -n 20"), Res::Ok),
                    Rej::Chain => one(format!("cat {p} && echo done"), Res::Ok),
                    Rej::Sed => one(format!("sed -n '1,40p' {p}"), Res::Ok),
                    Rej::Head => one(format!("head -n 20 {p}"), Res::Ok),
                    Rej::Template => (
                        vec![format!(
                            "text(await tools.exec_command({{cmd:`cat ${{root}}/{}/SKILL.md`}}));",
                            skill_name(*s)
                        )],
                        vec![Res::Ok],
                    ),
                    Rej::Heredoc => one(
                        format!("cat > /tmp/note.txt <<'EOF'\nsee {p}\nEOF"),
                        Res::Ok,
                    ),
                    Rej::OtherStmt => (
                        vec![
                            "const names = ALL_TOOLS.filter(t => t.name.includes(\"exec\"));"
                                .to_string(),
                            stmt(&format!("cat {p}")),
                        ],
                        vec![Res::Ok],
                    ),
                    Rej::WriteStdin => (
                        vec![
                            "text(await tools.write_stdin({session_id: 3, chars: \"\"}));"
                                .to_string(),
                            stmt(&format!("cat {p}")),
                        ],
                        vec![Res::Ok, Res::Ok],
                    ),
                    Rej::UnknownRoot => one(
                        format!("cat /tmp/not-a-skill-root/{}/SKILL.md", skill_name(*s)),
                        Res::Ok,
                    ),
                    Rej::NotSkillMd => one(
                        format!(
                            "cat {home}/.agents/skills/{}/references/notes.md",
                            skill_name(*s)
                        ),
                        Res::Ok,
                    ),
                    Rej::Failed => one(format!("cat {p}"), Res::Fail),
                    Rej::Truncated => one(format!("cat {p}"), Res::Trunc),
                    Rej::NoOutput => {
                        emit_output = false;
                        one(format!("cat {p}"), Res::Ok)
                    }
                    Rej::LiveSession => one(format!("cat {p}"), Res::Live),
                    Rej::Catalog => {
                        catalog = Some(format!("Available skills: {} (file: {p})", skill_name(*s)));
                        (vec![], vec![])
                    }
                };
                stmts = st;
                results = rs;
            }
        }
        if let Some(text) = catalog {
            let l = self.codex_env(
                "response_item",
                json!({"type": "message", "role": "developer",
                       "content": [{"type": "input_text", "text": text}]}),
            );
            return vec![l];
        }
        let n = self.tick();
        let cid = format!("call_{n}");
        let call = self.codex_env(
            "response_item",
            json!({"type": "custom_tool_call", "id": format!("ctc_{n}"), "status": "completed",
                   "call_id": cid, "name": "exec", "input": stmts.join("\n")}),
        );
        let mut lines = vec![call];
        if emit_output {
            let mut parts = vec![
                json!({"type": "input_text", "text": "Script completed\nWall time 0.1 seconds\nOutput:\n"}),
            ];
            for r in &results {
                let body = match r {
                    Res::Ok => json!({"chunk_id": "a1b2c3", "wall_time_seconds": 0.01,
                        "exit_code": 0, "original_token_count": 120,
                        "output": "---\nname: x\n---\nbody\n"}),
                    Res::Fail => json!({"chunk_id": "a1b2c3", "wall_time_seconds": 0.01,
                        "exit_code": 1, "original_token_count": 5,
                        "output": "cat: no such file\n"}),
                    Res::Trunc => json!({"chunk_id": "a1b2c3", "wall_time_seconds": 0.01,
                        "exit_code": 0, "original_token_count": 9124,
                        "output": "Warning: truncated output (original token count: 9124)\n---\nname: x\n"}),
                    Res::Live => json!({"chunk_id": "a1b2c3", "wall_time_seconds": 0.01,
                        "session_id": 5, "original_token_count": 0, "output": ""}),
                };
                parts.push(json!({"type": "input_text", "text": body.to_string()}));
            }
            let out = self.codex_env(
                "response_item",
                json!({"type": "custom_tool_call_output", "id": format!("ctco_{n}"),
                       "call_id": cid, "output": parts}),
            );
            lines.push(out);
        }
        lines
    }

    fn codex_lines(&mut self, r: &Row) -> Vec<String> {
        match r {
            Row::Usage(n) => vec![self.token_count(*n, 0)],
            Row::Zero => vec![self.token_count(0, 0)],
            Row::NullInfo => vec![self.codex_env(
                "event_msg",
                json!({"type": "token_count", "info": null, "rate_limits": {"limit_id": "codex"}}),
            )],
            Row::Synthetic => vec![self.codex_env(
                "token_usage_record",
                json!({"thread_id": "t", "usage": {"input_tokens": 777_777, "total_tokens": 777_800}}),
            )],
            Row::Malformed => {
                let n = self.n;
                self.n += 1;
                vec![format!(
                    "{{\"timestamp\":\"{}\",\"ordinal\":{},\"type\":\"event_msg\",\"payload\":{{\"type\":\"token_count\",\"info\":{{\"last_token_usage\":{{\"input_tokens\":",
                    self.ts(),
                    n
                )]
            }
            Row::Oversize(n) => vec![self.token_count(*n, oversize_bytes())],
            Row::Compact => vec![self.codex_env(
                "compacted",
                json!({"message": "", "replacement_history": []}),
            )],
            Row::Filler => vec![self.codex_env(
                "response_item",
                json!({"type": "message", "role": "assistant",
                       "content": [{"type": "output_text", "text": "ok"}]}),
            )],
            Row::ReadX(form) => self.codex_read_lines(form),
            Row::ForeignRead(_)
            | Row::SideUsage(_)
            | Row::SideCompact
            | Row::ReadC { .. } => panic!("claude-only row in a Codex history: {r:?}"),
        }
    }

    fn push_rows(&mut self, rows: &[Row]) {
        let mut buf = String::new();
        for r in rows {
            let lines = match self.prov {
                Prov::Claude => self.claude_lines(r),
                Prov::Codex => self.codex_lines(r),
            };
            for l in lines {
                buf.push_str(&l);
                buf.push('\n');
            }
        }
        append(&self.transcript, buf.as_bytes());
    }

    fn copy_new_inode(&mut self) {
        for _ in 0..6 {
            let tmpf = self.transcript.with_extension("copy");
            fs::copy(&self.transcript, &tmpf).unwrap();
            fs::rename(&tmpf, &self.transcript).unwrap();
            let ino = fs::metadata(&self.transcript).unwrap().ino();
            if Some(ino) != self.last_hook_ino {
                return;
            }
        }
        panic!("could not obtain a transcript with a new inode");
    }

    // ---- hooks

    fn payload(&self, kind: &str, sub: bool, with_tp: bool) -> String {
        let tp = self.transcript.display().to_string();
        let cwd = self.home.display().to_string();
        let mut p = json!({
            "session_id": self.sid,
            "cwd": cwd,
            "hook_event_name": kind,
        });
        if with_tp {
            p["transcript_path"] = json!(tp);
        }
        match (self.prov, kind) {
            (Prov::Claude, "UserPromptSubmit") => {
                p["prompt_id"] = json!("00000000-0000-4000-8000-000000000002");
                p["permission_mode"] = json!("default");
                p["prompt"] = json!("next");
            }
            (Prov::Claude, "PostToolUse") => {
                p["prompt_id"] = json!("00000000-0000-4000-8000-000000000002");
                p["permission_mode"] = json!("default");
                p["tool_name"] = json!("Bash");
                p["tool_input"] = json!({"command": "true"});
                p["tool_response"] = json!({"stdout": ""});
                p["tool_use_id"] = json!("toolu_redacted");
            }
            (Prov::Claude, _) => {
                p["source"] = json!("compact");
                p["model"] = json!("claude-haiku-5-5");
            }
            (Prov::Codex, "UserPromptSubmit") => {
                p["turn_id"] = json!("00000000-0000-4000-8000-000000000002");
                p["model"] = json!("gpt-5.6-luna");
                p["permission_mode"] = json!("bypassPermissions");
                p["prompt"] = json!("next");
            }
            (Prov::Codex, "PostToolUse") => {
                p["turn_id"] = json!("00000000-0000-4000-8000-000000000002");
                p["model"] = json!("gpt-5.6-luna");
                p["permission_mode"] = json!("bypassPermissions");
                p["tool_name"] = json!("Bash");
                p["tool_input"] = json!({"command": "true"});
                p["tool_response"] = json!("");
                p["tool_use_id"] = json!("exec-redacted");
            }
            (Prov::Codex, _) => {
                p["source"] = json!("compact");
                p["model"] = json!("gpt-5.6-luna");
            }
        }
        if sub {
            p["agent_id"] = json!("agent-7");
            p["agent_type"] = json!("general-purpose");
        }
        p.to_string()
    }

    fn fire(&mut self, kind: &str, sub: bool, with_tp: bool) -> String {
        let body = self.payload(kind, sub, with_tp);
        let map = self.lookup_map();
        let out = run(
            self.prov.provider(),
            Some(self.state.clone()),
            body.as_bytes(),
            move |k| map.get(k).cloned(),
        );
        if with_tp && !sub {
            self.last_hook_ino = fs::metadata(&self.transcript).ok().map(|m| m.ino());
        }
        out
    }

    fn find_log(&mut self) -> Option<PathBuf> {
        if let Some(p) = &self.log_path {
            return Some(p.clone());
        }
        fn walk(d: &Path, home: &Path) -> Option<PathBuf> {
            for e in fs::read_dir(d).ok()? {
                let e = e.ok()?;
                let p = e.path();
                if p == home {
                    continue;
                }
                if p.is_dir() {
                    if let Some(f) = walk(&p, home) {
                        return Some(f);
                    }
                } else if p.file_name().is_some_and(|n| n == LOG_NAME) {
                    return Some(p);
                }
            }
            None
        }
        let found = walk(self.tmp.path(), &self.home);
        self.log_path = found.clone();
        found
    }

    fn read_log(&mut self) -> Result<Vec<Value>, String> {
        let Some(p) = self.find_log() else {
            return Ok(vec![]);
        };
        let text = fs::read_to_string(&p).map_err(|e| format!("cannot read log: {e}"))?;
        let mut rows = vec![];
        for (i, l) in text.lines().enumerate() {
            if l.trim().is_empty() {
                continue;
            }
            rows.push(
                serde_json::from_str::<Value>(l)
                    .map_err(|e| format!("log line {} is not JSON ({e}): {l:?}", i + 1))?,
            );
        }
        Ok(rows)
    }
}

fn oversize_bytes() -> usize {
    env_u64("QUIZ_ORACLE_OVERSIZE_MB", 8) as usize * 1024 * 1024
}

fn large_bytes() -> u64 {
    env_u64("QUIZ_ORACLE_LARGE_MB", 24) * 1024 * 1024
}

// ---------------------------------------------------------------- observed rows

#[derive(Clone, Debug)]
struct Obs {
    thread: String,
    provider: String,
    epoch: String,
    band: u64,
    measured: u64,
    skills: Vec<(String, u64)>,
    outcome: String,
    catchup: bool,
    evicted: u64,
    quiz_id: Option<String>,
}

fn parse_obs(v: &Value) -> Result<Obs, String> {
    let s = |k: &str| -> Result<String, String> {
        v.get(k)
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| format!("log row lacks string key `{k}`: {v}"))
    };
    let u = |k: &str| -> Result<u64, String> {
        v.get(k)
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("log row lacks integer key `{k}`: {v}"))
    };
    let mut skills = vec![];
    for e in v
        .get("eligible_skills")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("log row lacks `eligible_skills` list: {v}"))?
    {
        let dir = e
            .get("skill_dir")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("eligible skill lacks skill_dir: {v}"))?;
        let rt = e
            .get("read_tokens")
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("eligible skill lacks integer read_tokens: {v}"))?;
        let base = Path::new(dir)
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();
        skills.push((base, rt));
    }
    skills.sort();
    let catchup = v
        .get("catchup")
        .and_then(Value::as_bool)
        .ok_or_else(|| format!("log row lacks boolean `catchup`: {v}"))?;
    let quiz_id = match v.get("quiz_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(o) => return Err(format!("quiz_id is not a string: {o}")),
    };
    Ok(Obs {
        thread: s("thread")?,
        provider: s("provider")?,
        epoch: s("epoch")?,
        band: u("band")?,
        measured: u("measured_tokens")?,
        skills,
        outcome: s("outcome")?,
        catchup,
        evicted: u("evicted_reads")?,
        quiz_id,
    })
}

// ---------------------------------------------------------------- runner

struct HookRec {
    no: usize,
    epoch_ord: usize,
    cur: Option<u64>,
    elig: BTreeMap<String, u64>,
    obs: Vec<Obs>,
    out: String,
}

struct Runner {
    env: Env,
    prov: Prov,
    rows: Vec<Row>,
    model: Model,
    exact: bool,
    hooks: Vec<HookRec>,
    seen_log: usize,
    epoch_ids: Vec<Option<String>>,
    alias_ord: Option<usize>,
    hook_no: usize,
    trace: Vec<String>,
}

fn is_hex32(s: &str) -> bool {
    s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

impl Runner {
    fn new(prov: Prov, nskills: usize, exact: bool) -> Self {
        Runner {
            env: Env::new(prov, nskills),
            prov,
            rows: vec![],
            model: Model::new(prov),
            exact,
            hooks: vec![],
            seen_log: 0,
            epoch_ids: vec![None],
            alias_ord: None,
            hook_no: 0,
            trace: vec![],
        }
    }

    fn append_rows(&mut self, rs: &[Row]) {
        self.env.push_rows(rs);
        self.rows.extend(rs.iter().cloned());
    }

    fn apply(&mut self, op: &Op) -> Result<(), String> {
        self.trace.push(format!("{op:?}"));
        match op {
            Op::Rows(rs) => self.append_rows(rs),
            Op::Hook(k) => self.hook(*k)?,
            Op::Replay(k) => {
                self.hook(*k)?;
                self.hook(*k)?;
            }
            Op::Sub(k) => self.quiet("sub-agent hook", k_name(*k), true, true)?,
            Op::Seed => self.quiet(
                "seed hook without transcript_path",
                "UserPromptSubmit",
                false,
                false,
            )?,
            Op::SessionCompact => {
                self.quiet(
                    "SessionStart(compact) without new rows",
                    "SessionStart",
                    false,
                    true,
                )?;
                let h = self.model.hook(&self.rows, false);
                // It is an earlier caught-up hook for invariant 4, with no rows and no output.
                self.hooks.push(HookRec {
                    no: self.hook_no,
                    epoch_ord: self.model.epoch_ord,
                    cur: h.cur,
                    elig: h.elig,
                    obs: vec![],
                    out: String::new(),
                });
            }
            Op::Copy => {
                self.env.copy_new_inode();
                self.model.rewind();
                self.alias_ord = Some(self.model.epoch_ord);
            }
        }
        Ok(())
    }

    /// A hook that must not claim, print an instruction or change the model.
    fn quiet(&mut self, what: &str, kind: &str, sub: bool, with_tp: bool) -> Result<(), String> {
        let out = self.env.fire(kind, sub, with_tp);
        let v: Value = serde_json::from_str(&out)
            .map_err(|e| format!("{what}: output is not JSON ({e}): {out:?}"))?;
        if !v.is_object() {
            return Err(format!("{what}: output is not a JSON object: {out:?}"));
        }
        let log = self.env.read_log()?;
        if log.len() != self.seen_log {
            return Err(format!(
                "{what} appended {} log row(s); it must claim nothing: {:?}",
                log.len() - self.seen_log,
                &log[self.seen_log.min(log.len())..]
            ));
        }
        if out.contains(INSTR) {
            return Err(format!("{what} printed a quiz instruction: {out}"));
        }
        Ok(())
    }

    fn map_epoch(&mut self, ord: usize, id: &str) -> Result<(), String> {
        while self.epoch_ids.len() <= ord {
            self.epoch_ids.push(None);
        }
        if ord == 0 && id != "0" && self.epoch_ids[0].is_none() {
            return Err(format!(
                "epoch before the first compaction is {id:?}, spec says \"0\""
            ));
        }
        match self.epoch_ids[ord].clone() {
            Some(prev) if prev == id => Ok(()),
            Some(prev) => {
                if self.alias_ord == Some(ord) {
                    self.alias_ord = None;
                    self.check_unused(ord, id)?;
                    self.epoch_ids[ord] = Some(id.to_string());
                    Ok(())
                } else {
                    Err(format!(
                        "epoch id changed inside one epoch: {prev:?} -> {id:?} (model epoch {ord})"
                    ))
                }
            }
            None => {
                self.check_unused(ord, id)?;
                self.epoch_ids[ord] = Some(id.to_string());
                Ok(())
            }
        }
    }

    fn check_unused(&self, ord: usize, id: &str) -> Result<(), String> {
        for (o, e) in self.epoch_ids.iter().enumerate() {
            if o != ord && e.as_deref() == Some(id) {
                return Err(format!(
                    "epoch id {id:?} is shared by model epochs {o} and {ord}"
                ));
            }
        }
        Ok(())
    }

    fn hook(&mut self, kind: Hk) -> Result<(), String> {
        let out = self.env.fire(k_name(kind), false, true);
        self.hook_no += 1;
        let no = self.hook_no;
        let v: Value = serde_json::from_str(&out)
            .map_err(|e| format!("hook {no}: output is not JSON ({e}): {out:?}"))?;
        if !v.is_object() {
            return Err(format!("hook {no}: output is not a JSON object: {out:?}"));
        }
        let log = self.env.read_log()?;
        if log.len() < self.seen_log {
            return Err(format!("hook {no}: the claims log shrank"));
        }
        let mut new_obs = vec![];
        for row in &log[self.seen_log..] {
            new_obs.push(parse_obs(row)?);
        }
        self.seen_log = log.len();
        let h = self.model.hook(&self.rows, true);
        let thread = self.env.sid.clone();
        for o in &new_obs {
            if o.thread != thread {
                return Err(format!(
                    "hook {no}: row thread {:?} != session id {thread:?}",
                    o.thread
                ));
            }
            if o.provider != self.prov.name() {
                return Err(format!(
                    "hook {no}: row provider {:?} != {:?}",
                    o.provider,
                    self.prov.name()
                ));
            }
            self.map_epoch(self.model.epoch_ord, &o.epoch)
                .map_err(|e| format!("hook {no}: {e}"))?;
        }
        if self.exact {
            self.compare(no, &h, &new_obs, &out)?;
        }
        self.hooks.push(HookRec {
            no,
            epoch_ord: self.model.epoch_ord,
            cur: h.cur,
            elig: h.elig,
            obs: new_obs,
            out,
        });
        Ok(())
    }

    fn compare(&self, no: usize, h: &HookOut, obs: &[Obs], out: &str) -> Result<(), String> {
        // Duplicate lines for an already-seen (epoch, band) are tolerated for non-triggered rows
        // (spec G6); the invariant check rejects duplicate triggered rows.
        let mut seen: BTreeSet<(String, u64)> = BTreeSet::new();
        for r in &self.hooks {
            for o in &r.obs {
                seen.insert((o.epoch.clone(), o.band));
            }
        }
        let mut fresh: Vec<&Obs> = vec![];
        for o in obs {
            if seen.insert((o.epoch.clone(), o.band)) {
                fresh.push(o);
            } else if o.outcome == "triggered" {
                return Err(format!(
                    "hook {no}: second triggered row for ({}, {})",
                    o.epoch, o.band
                ));
            }
        }
        fresh.sort_by_key(|o| o.band);
        let mut bad = fresh.len() != h.exp.len();
        let mut triggered_id = None;
        for (e, o) in h.exp.iter().zip(fresh.iter()) {
            let same = e.band == o.band
                && e.measured == o.measured
                && e.skills == o.skills
                && e.outcome == o.outcome
                && e.catchup == o.catchup
                && e.evicted == o.evicted
                && (e.outcome == "triggered") == o.quiz_id.as_ref().is_some_and(|q| is_hex32(q))
                && (e.outcome == "triggered" || o.quiz_id.is_none());
            if !same {
                bad = true;
            }
            if o.outcome == "triggered" {
                triggered_id = o.quiz_id.clone();
            }
        }
        if bad {
            return Err(format!(
                "hook {no}: log rows differ from the model\n  expected: {:#?}\n  actual:   {:#?}",
                h.exp, fresh
            ));
        }
        let want = h.exp.last().is_some_and(|e| e.outcome == "triggered");
        let has = out.contains(INSTR);
        if want != has {
            return Err(format!(
                "hook {no}: instruction printed = {has}, but the top row triggered = {want}; output: {out}"
            ));
        }
        if let Some(id) = triggered_id
            && !out.contains(&id)
        {
            return Err(format!(
                "hook {no}: instruction does not carry quiz id {id}: {out}"
            ));
        }
        Ok(())
    }

    /// The six invariants over everything observed so far.
    fn invariants(&self) -> Result<(), String> {
        let mut triggered: BTreeSet<(String, u64)> = BTreeSet::new();
        let mut ids: BTreeSet<String> = BTreeSet::new();
        let mut bands: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
        for (i, h) in self.hooks.iter().enumerate() {
            let tag = format!("hook {}", h.no);
            let mut top: Option<&Obs> = None;
            for o in &h.obs {
                if o.band == 0 || o.band % BAND != 0 || o.band > TOP {
                    return Err(format!("{tag}: row has band {}", o.band));
                }
                if o.measured < o.band {
                    return Err(format!(
                        "{tag}: row for band {} measured only {}",
                        o.band, o.measured
                    ));
                }
                bands.entry(o.epoch.clone()).or_default().insert(o.band);
                if top.is_none_or(|t| o.band >= t.band) {
                    top = Some(o);
                }
                // Invariant 2
                for (s, rt) in &o.skills {
                    if *rt == 0 {
                        return Err(format!("{tag}: eligible skill {s} has count 0"));
                    }
                    if o.measured < rt + BAND {
                        return Err(format!(
                            "{tag}: skill {s} read at {rt} is not 100000 below measurement {}",
                            o.measured
                        ));
                    }
                    if h.elig.get(s) != Some(rt) {
                        return Err(format!(
                            "{tag}: skill {s} count {rt} is not a known count in this epoch (model: {:?})",
                            h.elig.get(s)
                        ));
                    }
                }
                if o.outcome != "triggered" && !o.skills.is_empty() {
                    return Err(format!("{tag}: {} row lists eligible skills", o.outcome));
                }
                if o.outcome == "triggered" {
                    // Invariant 1
                    if !triggered.insert((o.epoch.clone(), o.band)) {
                        return Err(format!(
                            "{tag}: second triggered row for (thread, epoch {}, band {})",
                            o.epoch, o.band
                        ));
                    }
                    match &o.quiz_id {
                        Some(q) if is_hex32(q) => {
                            if !ids.insert(q.clone()) {
                                return Err(format!("{tag}: quiz id {q} reused"));
                            }
                        }
                        other => {
                            return Err(format!(
                                "{tag}: triggered row quiz_id {other:?} is not 128-bit hex"
                            ));
                        }
                    }
                    if o.skills.is_empty() {
                        return Err(format!("{tag}: triggered row with no eligible skills"));
                    }
                    // Invariant 4
                    let ok = self.hooks[..i]
                        .iter()
                        .any(|p| p.epoch_ord == h.epoch_ord && p.cur.is_some_and(|c| c < o.band));
                    if !ok {
                        return Err(format!(
                            "{tag}: triggered band {} with no earlier hook in this epoch that measured below it",
                            o.band
                        ));
                    }
                } else if o.quiz_id.is_some() {
                    return Err(format!("{tag}: {} row carries a quiz id", o.outcome));
                }
            }
            // Invariant 3
            let want = top.is_some_and(|t| t.outcome == "triggered");
            let has = h.out.contains(INSTR);
            if want != has {
                return Err(format!(
                    "{tag}: instruction printed = {has} but top row triggered = {want}; output: {}",
                    h.out
                ));
            }
            if want {
                let id = top.unwrap().quiz_id.clone().unwrap_or_default();
                if !h.out.contains(&id) {
                    return Err(format!("{tag}: instruction lacks the top row's id {id}"));
                }
                if h.obs.iter().filter(|o| o.outcome == "triggered").count() != 1 {
                    return Err(format!("{tag}: more than one triggered row in one hook"));
                }
            }
        }
        // Invariant 1 for instructions: one instruction per quiz id.
        let mut seen_ids = BTreeSet::new();
        for h in &self.hooks {
            if h.out.contains(INSTR) {
                for id in &ids {
                    if h.out.contains(id.as_str()) && !seen_ids.insert(id.clone()) {
                        return Err(format!("instruction for quiz id {id} printed twice"));
                    }
                }
            }
        }
        // Invariant 6: a claimed band implies every lower band was logged too.
        for (epoch, set) in &bands {
            let top = *set.iter().max().unwrap();
            let mut b = BAND;
            while b <= top {
                if !set.contains(&b) {
                    return Err(format!(
                        "epoch {epoch}: band {top} was claimed but band {b} has no log row"
                    ));
                }
                b += BAND;
            }
        }
        Ok(())
    }
}

fn k_name(k: Hk) -> &'static str {
    match k {
        Hk::Prompt => "UserPromptSubmit",
        Hk::Tool => "PostToolUse",
    }
}

fn run_history(prov: Prov, ops: &[Op], nskills: usize) -> Result<(), String> {
    let mut r = Runner::new(prov, nskills, true);
    for op in ops {
        r.apply(op)?;
    }
    r.invariants()
}

fn show_ops(ops: &[Op]) -> String {
    let mut s = String::new();
    for (i, op) in ops.iter().enumerate() {
        match op {
            Op::Rows(rs) => {
                s.push_str(&format!("  {i:>2}: Rows\n"));
                for r in rs {
                    s.push_str(&format!("        {r:?}\n"));
                }
            }
            other => s.push_str(&format!("  {i:>2}: {other:?}\n")),
        }
    }
    s
}

fn shrink(prov: Prov, ops: &[Op], nskills: usize) -> Vec<Op> {
    let mut cur = ops.to_vec();
    let mut budget = 600usize;
    loop {
        let mut changed = false;
        let mut i = cur.len();
        while i > 0 && budget > 0 {
            i -= 1;
            let mut t = cur.clone();
            t.remove(i);
            budget -= 1;
            if run_history(prov, &t, nskills).is_err() {
                cur = t;
                changed = true;
            }
        }
        for i in 0..cur.len() {
            if let Op::Rows(rs) = cur[i].clone() {
                let mut j = rs.len();
                while j > 0 && budget > 0 {
                    j -= 1;
                    let mut t = cur.clone();
                    if let Op::Rows(v) = &mut t[i] {
                        v.remove(j);
                    }
                    budget -= 1;
                    if run_history(prov, &t, nskills).is_err() {
                        cur = t;
                        changed = true;
                        if let Op::Rows(v) = &cur[i]
                            && j > v.len()
                        {
                            j = v.len();
                        }
                    }
                }
            }
        }
        cur.retain(|op| !matches!(op, Op::Rows(v) if v.is_empty()));
        if !changed || budget == 0 {
            return cur;
        }
    }
}

fn fail_exact(prov: Prov, seed: u64, case: usize, ops: &[Op], nskills: usize, err: &str) -> ! {
    let min = shrink(prov, ops, nskills);
    let min_err = run_history(prov, &min, nskills)
        .err()
        .unwrap_or_else(|| err.to_string());
    panic!(
        "\nquiz oracle FAILED ({}), seed={seed}, case={case}\nsmallest failing history ({} ops, was {}):\n{}\nfirst difference:\n{}\n(original error: {})\n",
        prov.name(),
        min.len(),
        ops.len(),
        show_ops(&min),
        min_err,
        err.lines().next().unwrap_or("")
    );
}

// ---------------------------------------------------------------- generators

struct Gen {
    level: u64,
    read_epoch: BTreeSet<usize>,
    counts: Vec<u64>,
}

impl Gen {
    fn new() -> Self {
        Gen {
            level: 0,
            read_epoch: BTreeSet::new(),
            counts: vec![],
        }
    }

    fn usage(&mut self, rng: &mut Rng) -> u64 {
        const SPECIAL: [u64; 13] = [
            1, 2, 99_999, 100_000, 100_001, 199_999, 200_000, 200_001, 299_999, 300_000, 399_999,
            400_000, 450_000,
        ];
        let r = rng.below(100);
        let v = if r < 14 {
            SPECIAL[rng.below(SPECIAL.len() as u64) as usize]
        } else if r < 24 && !self.counts.is_empty() {
            let c = self.counts[rng.below(self.counts.len() as u64) as usize];
            c + [99_999, 100_000, 100_001][rng.below(3) as usize]
        } else if r < 58 {
            self.level + rng.below(120_000) + 1
        } else if r < 72 {
            rng.below(100_000) + 1
        } else if r < 82 {
            self.level.saturating_sub(rng.below(60_000)).max(1)
        } else {
            rng.below(520_000) + 1
        };
        self.level = v;
        v
    }

    fn read(&mut self, rng: &mut Rng, prov: Prov) -> Vec<Row> {
        let skill = rng.below(8) as usize;
        match prov {
            Prov::Claude => {
                let usage = match rng.below(100) {
                    0..=64 => {
                        let n = self.usage(rng);
                        self.counts.push(n);
                        ReadUse::N(n)
                    }
                    65..=89 => ReadUse::Absent,
                    _ => ReadUse::Zero,
                };
                vec![Row::ReadC {
                    skill,
                    mstack: rng.pct(25),
                    usage,
                }]
            }
            Prov::Codex => {
                let other = (skill + 1 + rng.below(7) as usize) % 8;
                let form = match rng.below(100) {
                    0..=29 => XForm::Single(skill),
                    30..=39 => XForm::Multi(vec![skill, other]),
                    40..=49 => XForm::TwoStmts(skill, other),
                    50..=59 => XForm::Relative(skill),
                    60..=64 => XForm::PartialFail(skill, other),
                    _ => {
                        const REJ: [Rej; 15] = [
                            Rej::Pipeline,
                            Rej::Chain,
                            Rej::Sed,
                            Rej::Head,
                            Rej::Template,
                            Rej::Heredoc,
                            Rej::OtherStmt,
                            Rej::WriteStdin,
                            Rej::UnknownRoot,
                            Rej::NotSkillMd,
                            Rej::Failed,
                            Rej::Truncated,
                            Rej::NoOutput,
                            Rej::LiveSession,
                            Rej::Catalog,
                        ];
                        XForm::Reject(REJ[rng.below(15) as usize], skill)
                    }
                };
                let acc = form.accepted();
                // A reread must not sit pending at a hook (the spec does not say what a pending
                // reread does to the old record), so a usage row follows it at once.
                let reread = acc.iter().any(|s| self.read_epoch.contains(s));
                for s in &acc {
                    self.read_epoch.insert(*s);
                }
                let mut v = vec![Row::ReadX(form)];
                if reread {
                    let n = self.usage(rng);
                    self.counts.push(n);
                    v.push(Row::Usage(n));
                }
                v
            }
        }
    }

    fn row(&mut self, rng: &mut Rng, prov: Prov) -> Vec<Row> {
        let r = rng.below(100);
        match r {
            0..=37 => vec![Row::Usage(self.usage(rng))],
            38..=57 => self.read(rng, prov),
            58..=61 => vec![Row::Zero],
            62..=64 => vec![Row::Synthetic],
            65..=68 => vec![Row::Malformed],
            69..=72 => match prov {
                Prov::Claude => vec![Row::SideUsage(rng.below(520_000) + 1)],
                Prov::Codex => vec![Row::Filler],
            },
            73..=76 => {
                self.level = 0;
                self.read_epoch.clear();
                self.counts.clear();
                let mut v = vec![Row::Compact];
                if rng.pct(60) {
                    v.push(Row::Usage(rng.below(30_000) + 1));
                    self.level = 20_000;
                }
                v
            }
            77..=78 => match prov {
                Prov::Claude => vec![Row::SideCompact],
                Prov::Codex => vec![Row::Filler],
            },
            79..=84 => vec![Row::Filler],
            85..=87 => match prov {
                Prov::Claude => vec![Row::ForeignRead(self.usage(rng))],
                Prov::Codex => vec![Row::ReadX(XForm::Reject(Rej::UnknownRoot, 0))],
            },
            88..=91 => match prov {
                Prov::Codex => vec![Row::NullInfo],
                Prov::Claude => vec![Row::Zero],
            },
            _ => vec![Row::Usage(self.usage(rng))],
        }
    }
}

fn hk(rng: &mut Rng) -> Hk {
    if rng.pct(50) { Hk::Prompt } else { Hk::Tool }
}

fn gen_ops(rng: &mut Rng, prov: Prov) -> Vec<Op> {
    let mut g = Gen::new();
    let mut ops = vec![];
    if rng.pct(10) {
        ops.push(Op::Seed);
    }
    if rng.pct(15) {
        // A first hook on a long existing transcript. Row-for-row mode needs a history one hook
        // can scan to the end (a hook that has not claims nothing); on Boat the first hook stopped
        // catching up between 200 and 300 rows (63 to 95 KB), so stay at 120 rows or fewer.
        let mut rows = vec![];
        let n = 60 + rng.below(60);
        for _ in 0..n {
            match rng.below(10) {
                0 => rows.extend(g.read(rng, prov)),
                1..=6 => rows.push(Row::Usage(rng.below(90_000) + 1)),
                _ => rows.push(Row::Filler),
            }
        }
        if rng.pct(70) {
            let n = rng.below(450_000) + 100_000;
            g.level = n;
            rows.push(Row::Usage(n));
        }
        ops.push(Op::Rows(rows));
    }
    let steps = 6 + rng.below(18);
    for _ in 0..steps {
        match rng.below(100) {
            0..=44 => {
                let k = 1 + rng.below(5);
                let mut rows = vec![];
                for _ in 0..k {
                    rows.extend(g.row(rng, prov));
                }
                let compacted = rows.iter().any(|r| matches!(r, Row::Compact));
                ops.push(Op::Rows(rows));
                if compacted && rng.pct(40) {
                    ops.push(Op::SessionCompact);
                }
            }
            45..=79 => ops.push(Op::Hook(hk(rng))),
            80..=84 => ops.push(Op::Sub(hk(rng))),
            85..=89 => ops.push(Op::Replay(hk(rng))),
            90..=93 => ops.push(Op::Copy),
            _ => ops.push(Op::Hook(hk(rng))),
        }
    }
    ops.push(Op::Hook(Hk::Prompt));
    ops
}

fn exact_fuzz(prov: Prov) {
    let seed = env_u64("QUIZ_ORACLE_SEED", 20_261_223);
    let cases = env_u64("QUIZ_ORACLE_CASES", 150) as usize;
    let mut rng = Rng::new(seed ^ if prov == Prov::Codex { 0xC0DE } else { 0xC1A0 });
    for case in 0..cases {
        let ops = gen_ops(&mut rng, prov);
        if let Err(e) = run_history(prov, &ops, NSK) {
            fail_exact(prov, seed, case, &ops, NSK, &e);
        }
    }
}

// ---------------------------------------------------------------- fixed scenarios

fn rd(prov: Prov, skill: usize, count: u64) -> Vec<Row> {
    match prov {
        Prov::Claude => vec![Row::ReadC {
            skill,
            mstack: false,
            usage: ReadUse::N(count),
        }],
        Prov::Codex => vec![Row::ReadX(XForm::Single(skill)), Row::Usage(count)],
    }
}

fn check_fixed(prov: Prov, name: &str, ops: Vec<Op>, nskills: usize) {
    if let Err(e) = run_history(prov, &ops, nskills) {
        panic!(
            "\nquiz oracle fixed scenario `{name}` FAILED ({})\nhistory:\n{}\n{e}\n",
            prov.name(),
            show_ops(&ops)
        );
    }
}

/// Invariant mode for histories that may be larger than one hook's scan budget.
fn check_invariants_only(prov: Prov, name: &str, ops: Vec<Op>, nskills: usize) {
    let mut r = Runner::new(prov, nskills, false);
    let res = ops
        .iter()
        .try_for_each(|op| r.apply(op))
        .and_then(|_| r.invariants());
    if let Err(e) = res {
        panic!(
            "\nquiz oracle invariant scenario `{name}` FAILED ({})\nhistory:\n{}\n{e}\n",
            prov.name(),
            show_ops(&ops)
        );
    }
}

fn both(f: impl Fn(Prov)) {
    f(Prov::Claude);
    f(Prov::Codex);
}

#[test]
fn boundary_99999_and_100000() {
    both(|p| {
        let ops = vec![
            Op::Rows(rd(p, 0, 1)),
            Op::Hook(Hk::Prompt),
            Op::Rows(vec![Row::Usage(99_999)]),
            Op::Hook(Hk::Tool),
            // exactly 100,000: band 100k opens, but the read at 1 is 99,999 below: empty.
            Op::Rows(vec![Row::Usage(100_000)]),
            Op::Hook(Hk::Prompt),
            Op::Rows(vec![Row::Usage(100_001)]),
            Op::Hook(Hk::Tool),
            // 200,000: the read at 1 is 199,999 below, band 200k triggers.
            Op::Rows(vec![Row::Usage(200_000)]),
            Op::Hook(Hk::Prompt),
        ];
        check_fixed(p, "boundary_99999_and_100000", ops, NSK);
    });
}

#[test]
fn eligibility_exactly_100000_below() {
    both(|p| {
        let mut rows = rd(p, 0, 5);
        rows.extend(rd(p, 1, 6));
        let ops = vec![
            Op::Rows(rows),
            Op::Hook(Hk::Prompt),
            // 100,005: skill 0 (count 5) is exactly 100,000 below; skill 1 (count 6) is 99,999.
            Op::Rows(vec![Row::Usage(100_005)]),
            Op::Hook(Hk::Prompt),
        ];
        check_fixed(p, "eligibility_exactly_100000_below", ops, NSK);
    });
}

#[test]
fn jump_claims_three_bands() {
    both(|p| {
        let mut rows = rd(p, 2, 40);
        rows.push(Row::Usage(10_000));
        let ops = vec![
            Op::Rows(rows),
            Op::Hook(Hk::Tool),
            Op::Rows(vec![Row::Usage(300_000)]),
            Op::Hook(Hk::Tool),
            Op::Replay(Hk::Prompt),
            Op::Rows(vec![Row::Usage(10_000)]),
            Op::Hook(Hk::Prompt),
            Op::Rows(vec![Row::Usage(310_000)]),
            Op::Hook(Hk::Prompt),
        ];
        check_fixed(p, "jump_claims_three_bands", ops, NSK);
    });
}

#[test]
fn compaction_starts_a_new_epoch() {
    both(|p| {
        let mut rows = rd(p, 0, 10);
        rows.push(Row::Usage(5_000));
        let mut after = vec![Row::Compact, Row::Usage(4_000)];
        after.extend(rd(p, 1, 200));
        let ops = vec![
            Op::Rows(rows),
            Op::Hook(Hk::Prompt),
            Op::Rows(vec![Row::Usage(150_000)]),
            Op::Hook(Hk::Prompt),
            Op::Rows(after),
            Op::SessionCompact,
            Op::Hook(Hk::Prompt),
            Op::Rows(vec![Row::Usage(350_000)]),
            Op::Hook(Hk::Tool),
        ];
        check_fixed(p, "compaction_starts_a_new_epoch", ops, NSK);
    });
}

#[test]
fn long_first_hook_and_copied_file_skip() {
    both(|p| {
        let mut long = vec![];
        for i in 0..800u64 {
            long.push(Row::Usage(1_000 + i));
            long.push(Row::Filler);
        }
        long.extend(rd(p, 3, 100));
        long.push(Row::Usage(250_000));
        let ops = vec![
            Op::Rows(long),
            Op::Hook(Hk::Prompt),
            Op::Rows(vec![Row::Usage(260_000)]),
            Op::Hook(Hk::Prompt),
            Op::Rows(vec![Row::Usage(320_000)]),
            Op::Hook(Hk::Tool),
            Op::Copy,
            Op::Rows(vec![Row::Usage(420_000)]),
            Op::Hook(Hk::Tool),
        ];
        // Over 1,600 rows can exceed one hook's scan budget, and a hook that has not reached the
        // end of the file claims nothing, so row-for-row expectations do not apply: invariants only.
        check_invariants_only(p, "long_first_hook_and_copied_file_skip", ops, NSK);
    });
}

#[test]
fn read_cap_evicts_oldest_read() {
    both(|p| {
        let mut ops = vec![Op::Rows(vec![Row::Usage(10)]), Op::Hook(Hk::Prompt)];
        let mut rows = vec![];
        for i in 0..70usize {
            rows.extend(rd(p, i, 1_000 + i as u64));
        }
        rows.push(Row::Usage(250_000));
        ops.push(Op::Rows(rows));
        ops.push(Op::Hook(Hk::Prompt));
        check_fixed(p, "read_cap_evicts_oldest_read", ops, 70);
    });
}

#[test]
fn sidechain_and_unusable_rows_do_not_count() {
    both(|p| {
        let rows = match p {
            Prov::Claude => vec![
                Row::Usage(20_000),
                Row::SideUsage(400_000),
                Row::SideCompact,
                Row::Synthetic,
                Row::Zero,
                Row::Malformed,
                Row::ForeignRead(30_000),
            ],
            Prov::Codex => vec![
                Row::Usage(20_000),
                Row::Synthetic,
                Row::Zero,
                Row::NullInfo,
                Row::Malformed,
                Row::ReadX(XForm::Reject(Rej::Pipeline, 1)),
            ],
        };
        let mut then = rd(p, 4, 7);
        then.push(Row::Usage(120_000));
        let ops = vec![
            Op::Rows(rows),
            Op::Hook(Hk::Prompt),
            Op::Sub(Hk::Tool),
            Op::Rows(then),
            Op::Sub(Hk::Prompt),
            Op::Hook(Hk::Tool),
        ];
        check_fixed(p, "sidechain_and_unusable_rows_do_not_count", ops, NSK);
    });
}

#[test]
// tq: allow no-assert asserts via exact_fuzz(), which panics through fail_exact() when run_history() finds a row that differs from the model
fn claude_exact_vs_model() {
    exact_fuzz(Prov::Claude);
}

#[test]
// tq: allow no-assert asserts via exact_fuzz(), which panics through fail_exact() when run_history() finds a row that differs from the model
fn codex_exact_vs_model() {
    exact_fuzz(Prov::Codex);
}

// ---------------------------------------------------------------- large histories

fn run_large(prov: Prov, seed: u64) -> Result<(), String> {
    let mut rng = Rng::new(seed ^ 0x1A2B_3C4D);
    let mut r = Runner::new(prov, NSK, false);
    let target = large_bytes();
    let mut g = Gen::new();
    let mut oversize_done = false;
    // The bulk: many small usage rows and a few reads, no band crossing.
    r.append_rows(&{
        let mut v = rd(prov, 0, 5);
        v.extend(rd(prov, 1, 9));
        v
    });
    while fs::metadata(&r.env.transcript)
        .map_err(|e| e.to_string())?
        .len()
        < target
    {
        let mut batch = vec![];
        for _ in 0..1500 {
            match rng.below(1000) {
                0..=4 => batch.extend(rd(prov, rng.below(8) as usize, rng.below(90_000) + 1)),
                5 => batch.push(Row::Malformed),
                6 if !oversize_done && rng.pct(30) => {
                    oversize_done = true;
                    batch.push(Row::Oversize(rng.below(90_000) + 1));
                }
                7..=60 => batch.push(Row::Filler),
                _ => batch.push(Row::Usage(rng.below(90_000) + 1)),
            }
        }
        r.append_rows(&batch);
    }
    if !oversize_done {
        r.append_rows(&[Row::Oversize(50_000)]);
    }
    let final_cur = rng.below(450_000) + 100_000;
    r.append_rows(&[Row::Usage(final_cur)]);
    g.level = final_cur;
    let boundary = last_main_compact(&r.rows);
    let f = fold(prov, &r.rows, boundary);
    let top = (f.cur.unwrap() / BAND).min(TOP / BAND) * BAND;
    // Liveness: repeated hooks with no new rows reach a claim for every band up to `top`.
    let mut reached = false;
    for i in 0..LIVENESS_MAX {
        r.hook(if i % 2 == 0 { Hk::Prompt } else { Hk::Tool })
            .map_err(|e| format!("liveness hook {i}: {e}"))?;
        let want: BTreeSet<u64> = (1..=top / BAND).map(|k| k * BAND).collect();
        let have: BTreeSet<u64> = r
            .hooks
            .iter()
            .flat_map(|h| h.obs.iter().map(|o| o.band))
            .collect();
        if want.is_subset(&have) {
            reached = true;
            break;
        }
    }
    if !reached {
        return Err(format!(
            "liveness: after {LIVENESS_MAX} hooks with no new rows no claim reached band {top} \
             (history: {} bytes, final measurement {final_cur})",
            fs::metadata(&r.env.transcript)
                .map(|m| m.len())
                .unwrap_or(0)
        ));
    }
    // A few more steps over the big file: growth, a new read, a compaction, a copy.
    let mut level = final_cur;
    for step in 0..30 {
        match rng.below(100) {
            0..=39 => {
                level += rng.below(90_000) + 1;
                r.append_rows(&[Row::Usage(level.min(520_000))]);
            }
            40..=54 => {
                let rows = rd(prov, rng.below(8) as usize, rng.below(300_000) + 1);
                r.append_rows(&rows);
            }
            55..=59 => {
                level = rng.below(20_000) + 1;
                r.append_rows(&[Row::Compact, Row::Usage(level)]);
            }
            60..=62 => {
                r.env.copy_new_inode();
                r.model.rewind();
                r.alias_ord = Some(r.model.epoch_ord);
            }
            _ => {}
        }
        for _ in 0..(1 + rng.below(3)) {
            r.hook(hk(&mut rng))
                .map_err(|e| format!("step {step}: {e}"))?;
        }
        r.quiet("sub-agent hook", "PostToolUse", true, true)
            .map_err(|e| format!("step {step}: {e}"))?;
    }
    // After a copy or a compaction, keep delivering hooks until the scan is done, then check.
    for i in 0..LIVENESS_MAX {
        r.hook(hk(&mut rng))
            .map_err(|e| format!("settle hook {i}: {e}"))?;
    }
    r.invariants()
}

fn large(prov: Prov) {
    let seed = env_u64("QUIZ_ORACLE_SEED", 20_261_223);
    let cases = env_u64("QUIZ_ORACLE_LARGE_CASES", 2);
    for c in 0..cases {
        let s = seed.wrapping_add(c);
        if let Err(e) = run_large(prov, s) {
            panic!(
                "\nquiz oracle LARGE history FAILED ({}), seed={s} (large case {c}, ~{} MiB)\n{e}\n",
                prov.name(),
                large_bytes() / (1024 * 1024)
            );
        }
    }
}

#[test]
// tq: allow no-assert asserts via large(), which panics when run_large() reports an invariant or liveness failure
fn claude_large_history_invariants_and_liveness() {
    large(Prov::Claude);
}

#[test]
// tq: allow no-assert asserts via large(), which panics when run_large() reports an invariant or liveness failure
fn codex_large_history_invariants_and_liveness() {
    large(Prov::Codex);
}
