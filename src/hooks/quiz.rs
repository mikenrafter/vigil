use super::{
    protocol::{Provider, RestartRecord},
    skills::{self, Directories, SCAN_BYTES, SCAN_ROWS},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const MAX_READS: usize = 64;

/// Epoch-local quiz observations and durable crossing progress.
/// Reads and usage reset at a confirmed compact boundary or cursor mismatch;
/// the claimed band only rises within an epoch, including after cursor resets.
/// Observation resumes within SCAN_BYTES and SCAN_ROWS and claims wait until EOF. Log writes
/// precede band advancement; I/O failures propagate to the hook error stream.
/// Pre-quiz session entries suppress their first caught-up crossing.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct Quiz {
    boundary: Option<RestartRecord>,
    cursor: Option<Cursor>,
    tokens: Option<u64>,
    reads: BTreeMap<PathBuf, ReadRecord>,
    band: u64,
    #[serde(default)]
    codex: super::codex_quiz::Observations,
    #[serde(default)]
    caught_up: bool,
    #[serde(default)]
    skip_catchup: bool,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Cursor {
    path: PathBuf,
    device: u64,
    inode: u64,
    offset: u64,
    witnesses: (String, String),
    discarding: bool,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct ReadRecord {
    at: i64,
    tokens: Option<u64>,
}

impl Quiz {
    fn remove_oldest_read(&mut self) {
        let oldest = self
            .reads
            .iter()
            .min_by_key(|(path, read)| (read.at, *path))
            .map(|(path, _)| path.clone());
        if let Some(path) = oldest {
            self.reads.remove(&path);
        }
    }

    pub(super) fn upgraded() -> Self {
        Self {
            skip_catchup: true,
            ..Self::default()
        }
    }

    fn restart(&mut self, boundary: RestartRecord) {
        if self.boundary.as_ref() == Some(&boundary) {
            return;
        }
        let mut codex = self.codex.clone();
        codex.clear_pending();
        *self = Self {
            codex,
            boundary: Some(boundary),
            ..Self::default()
        };
    }

    pub(super) fn observe(
        &mut self,
        path: &Path,
        cwd: Option<&Path>,
        dirs: &Directories,
        provider: Provider,
    ) -> io::Result<()> {
        while self.reads.len() > MAX_READS {
            self.remove_oldest_read();
        }
        let mut file = File::open(path)?;
        let stat = file.metadata()?;
        if !stat.is_file() {
            return Err(io::Error::other("expected a regular transcript"));
        }
        let mut offset = self
            .boundary
            .as_ref()
            .filter(|record| record.device == stat.dev() && record.inode == stat.ino())
            .map_or(0, |record| record.offset);
        let mut discarding = false;
        if let Some(cursor) = &self.cursor {
            if cursor.path == path
                && cursor.device == stat.dev()
                && cursor.inode == stat.ino()
                && cursor.offset <= stat.len()
                && skills::witnesses(&mut file, cursor.offset).as_ref() == Some(&cursor.witnesses)
            {
                offset = cursor.offset;
                discarding = cursor.discarding;
            } else {
                self.tokens = None;
                self.reads.clear();
                if provider == Provider::Codex {
                    offset = 0;
                    self.codex = super::codex_quiz::Observations::default();
                }
            }
        }
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = Vec::new();
        (&mut file).take(SCAN_BYTES).read_to_end(&mut bytes)?;
        let end = memchr::memrchr(b'\n', &bytes).map_or(0, |index| index + 1);
        let mut start = 0;
        if discarding {
            if let Some(newline) = memchr::memchr(b'\n', &bytes) {
                start = newline + 1;
                discarding = false;
            } else {
                offset += bytes.len() as u64;
            }
        }
        if !discarding {
            let mut consumed = start;
            for line in bytes[start..end]
                .split_inclusive(|byte| *byte == b'\n')
                .take(SCAN_ROWS - usize::from(start != 0))
            {
                let row_offset = offset + consumed as u64;
                consumed += line.len();
                if compact_prefix(line, false, provider) {
                    self.restart(RestartRecord {
                        device: stat.dev(),
                        inode: stat.ino(),
                        offset: row_offset,
                    });
                    continue;
                }
                // Skip building a JSON tree for unrelated rows; malformed rows still break usage
                // [quiz_prefilter_preserves_unknown_after_malformed_non_candidate_row].
                if ![
                    b"\"usage\"".as_slice(),
                    b"SKILL.md",
                    b"Base directory for this skill:",
                    b"token_count",
                    b"session_meta",
                    b"custom_tool_call",
                ]
                .iter()
                .any(|needle| memchr::memmem::find(line, needle).is_some())
                {
                    if serde_json::from_slice::<&serde_json::value::RawValue>(line).is_err() {
                        self.tokens = None;
                        self.codex.invalidate_usage();
                    }
                    continue;
                }
                let Ok(row) = serde_json::from_slice::<Value>(line) else {
                    self.tokens = None;
                    self.codex.invalidate_usage();
                    continue;
                };
                if provider == Provider::Codex {
                    if super::codex_quiz::is_usage(&row) {
                        self.tokens = super::codex_quiz::usage_tokens(&row);
                    }
                    for (path, at, tokens) in self.codex.row(&row, row_offset, cwd, dirs) {
                        let identity = path.file_name();
                        if self
                            .reads
                            .iter()
                            .any(|(known, read)| known.file_name() == identity && read.at > at)
                        {
                            continue;
                        }
                        self.reads.retain(|known, _| known.file_name() != identity);
                        if self.reads.len() == MAX_READS {
                            self.remove_oldest_read();
                        }
                        self.reads.insert(path, ReadRecord { at, tokens });
                    }
                    continue;
                }
                if row["isSidechain"] == true
                    || row["isCompactSummary"] == true
                    || row["message"]["model"] == "<synthetic>"
                {
                    continue;
                }
                if row["type"] == "assistant" && row["message"].get("usage").is_some() {
                    self.tokens = usage_tokens(&row["message"]["usage"]);
                }
                let tokens = self.tokens;
                skills::read_paths(&row, cwd, dirs, &mut BTreeSet::new(), |path, at| {
                    if self.reads.len() == MAX_READS && !self.reads.contains_key(&path) {
                        self.remove_oldest_read();
                    }
                    self.reads.insert(path, ReadRecord { at, tokens });
                });
            }
            if end == 0 && bytes.len() as u64 == SCAN_BYTES {
                if compact_prefix(&bytes, true, provider) {
                    self.restart(RestartRecord {
                        device: stat.dev(),
                        inode: stat.ino(),
                        offset,
                    });
                }
                self.tokens = None;
                self.codex.invalidate_usage();
                offset += bytes.len() as u64;
                discarding = true;
            } else {
                offset += consumed as u64;
            }
        }
        self.caught_up = offset == stat.len() && !discarding;
        let witnesses = skills::witnesses(&mut file, offset)
            .ok_or_else(|| io::Error::other("could not witness transcript cursor"))?;
        self.cursor = Some(Cursor {
            path: path.into(),
            device: stat.dev(),
            inode: stat.ino(),
            offset,
            witnesses,
            discarding,
        });
        Ok(())
    }

    pub(super) fn claim(
        &mut self,
        root: &Path,
        thread: &str,
        provider: Provider,
    ) -> io::Result<Option<String>> {
        if !self.caught_up || (provider == Provider::Codex && !self.codex.allowed()) {
            return Ok(None);
        }
        let Some(tokens) = self.tokens else {
            return Ok(None);
        };
        let band = (tokens / 100_000).min(4) * 100_000;
        if band <= self.band {
            self.skip_catchup = false;
            return Ok(None);
        }
        let eligible: Vec<_> = self
            .reads
            .iter()
            .filter_map(|(path, read)| {
                let count = read.tokens?;
                (tokens.checked_sub(count)? >= 100_000)
                    .then(|| json!({"skill_dir": path, "read_tokens": count}))
            })
            .collect();
        let id = if self.skip_catchup || eligible.is_empty() {
            None
        } else {
            Some(random_id()?)
        };
        let epoch = self.boundary.as_ref().map_or_else(
            || "0".into(),
            |record| format!("{}:{}:{}", record.device, record.inode, record.offset),
        );
        let mut rows = Vec::new();
        for next in ((self.band + 100_000)..=band).step_by(100_000) {
            let skipped = self.skip_catchup || next != band;
            let mut row = json!({
                "provider": if provider == Provider::ClaudeCode { "claude" } else { provider.name() },
                "thread": thread, "epoch": epoch, "band": next, "measured_tokens": tokens,
                "eligible_skills": if skipped { &[] } else { eligible.as_slice() },
                "outcome": if skipped { "skipped" } else if id.is_some() { "triggered" } else { "empty" },
            });
            if !skipped && let Some(id) = &id {
                row["quiz_id"] = json!(id);
            }
            serde_json::to_writer(&mut rows, &row)?;
            rows.push(b'\n');
        }
        // CLAIM(quiz-log-first): log rows are durable before the ledger commits the band;
        // a failed commit leaves duplicate rows, never a missing one [spec "Log and claim order"].
        // ↳ CLAIM(quiz-log-first)
        let mut log = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(root.join("quiz-claims.jsonl"))?;
        if log.metadata()?.len() > 0 {
            log.seek(SeekFrom::End(-1))?;
            let mut last = [0];
            log.read_exact(&mut last)?;
            if last[0] != b'\n' {
                log.write_all(b"\n")?;
            }
        }
        log.write_all(&rows)?;
        log.sync_all()?;
        File::open(root)?.sync_all()?;
        // ↳ CLAIM(quiz-log-first)
        self.band = band;
        self.skip_catchup = false;
        Ok(id.map(|id| format!("Call mcp__vigil__quiz with quiz_id \"{id}\".")))
    }
}

fn usage_tokens(usage: &Value) -> Option<u64> {
    let input = usage["input_tokens"].as_u64()?;
    let cached = |key: &str| match usage.get(key) {
        None => Some(0),
        Some(value) => value.as_u64(),
    };
    let total = input
        .saturating_add(cached("cache_read_input_tokens")?)
        .saturating_add(cached("cache_creation_input_tokens")?);
    (total > 0).then_some(total)
}

fn random_id() -> io::Result<String> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Read compact metadata before a potentially truncated summary body. Complete
/// rows use the same recognizer, including main-session filtering [O1].
pub(super) fn compact_prefix(line: &[u8], truncated: bool, provider: Provider) -> bool {
    use serde::de::{IgnoredAny, MapAccess, Visitor};
    struct Header {
        compact: bool,
        sidechain: bool,
    }
    struct ReadHeader<'a>(&'a mut Header, Provider);
    impl<'de> Visitor<'de> for ReadHeader<'_> {
        type Value = ();
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("transcript row")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while let Some(key) = map.next_key::<&str>()? {
                match key {
                    "isCompactSummary" if self.1 == Provider::ClaudeCode => {
                        self.0.compact = map.next_value::<bool>()?;
                    }
                    "type" if self.1 == Provider::Codex => {
                        self.0.compact = map.next_value::<&str>()? == "compacted";
                    }
                    "isSidechain" => self.0.sidechain = map.next_value::<bool>()?,
                    _ => {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
            }
            Ok(())
        }
    }
    let marker: &[u8] = match provider {
        Provider::ClaudeCode => b"\"isCompactSummary\"",
        Provider::Codex => b"\"compacted\"",
        Provider::Cursor => return false,
    };
    if memchr::memmem::find(line, marker).is_none() {
        return false;
    }
    let mut header = Header {
        compact: false,
        sidechain: false,
    };
    let mut parser = serde_json::Deserializer::from_slice(line);
    let parsed =
        serde::de::Deserializer::deserialize_map(&mut parser, ReadHeader(&mut header, provider));
    let complete = parsed.is_ok() && parser.end().is_ok();
    let prefix = truncated && parsed.is_err_and(|error| error.is_eof());
    (complete || prefix) && header.compact && !header.sidechain
}
