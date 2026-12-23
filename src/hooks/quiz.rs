use super::{
    protocol::RestartRecord,
    skills::{self, Directories, SCAN_BYTES},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct Quiz {
    boundary: Option<RestartRecord>,
    cursor: Option<Cursor>,
    tokens: Option<u64>,
    reads: BTreeMap<PathBuf, ReadRecord>,
    band: u64,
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
    pub(super) fn restart(&mut self, boundary: RestartRecord) {
        *self = Self {
            boundary: Some(boundary),
            ..Self::default()
        };
    }

    pub(super) fn observe(
        &mut self,
        path: &Path,
        cwd: Option<&Path>,
        dirs: &Directories,
    ) -> io::Result<()> {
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
            }
        }
        file.seek(SeekFrom::Start(offset))?;
        let mut reader = BufReader::new(file);
        loop {
            if discarding {
                let (count, complete) = discard_line(&mut reader)?;
                offset += count;
                discarding = !complete;
                if discarding {
                    break;
                }
            }
            let mut line = Vec::new();
            let count = (&mut reader)
                .take(SCAN_BYTES + 1)
                .read_until(b'\n', &mut line)?;
            if count == 0 {
                break;
            }
            if line.last() != Some(&b'\n') {
                self.tokens = None;
                if count as u64 > SCAN_BYTES {
                    offset += count as u64;
                    discarding = true;
                    continue;
                }
                break;
            }
            offset += count as u64;
            if count as u64 > SCAN_BYTES {
                self.tokens = None;
                continue;
            }
            let Ok(row) = serde_json::from_slice::<Value>(&line) else {
                self.tokens = None;
                continue;
            };
            if row["isSidechain"] == true || row["isCompactSummary"] == true
                || row["message"]["model"] == "<synthetic>" {
                continue;
            }
            if row["type"] == "assistant" && row["message"].get("usage").is_some() {
                self.tokens = usage_tokens(&row["message"]["usage"]);
            }
            let tokens = self.tokens;
            skills::read_paths(&row, cwd, dirs, &mut BTreeSet::new(), |path, at| {
                self.reads.insert(path, ReadRecord { at, tokens });
            });
        }
        let mut file = reader.into_inner();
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

    pub(super) fn claim(&mut self, root: &Path, thread: &str) -> io::Result<Option<String>> {
        let Some(tokens) = self.tokens else {
            return Ok(None);
        };
        let band = (tokens / 100_000).min(4) * 100_000;
        if band <= self.band {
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
        let id = if eligible.is_empty() {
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
            let skipped = next != band;
            let mut row = json!({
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
        // A replay can repair a failed ledger commit only if its log already exists [spec gate G6].
        let mut log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(root.join("quiz-claims.jsonl"))?;
        log.write_all(&rows)?;
        log.sync_all()?;
        File::open(root)?.sync_all()?;
        self.band = band;
        Ok(id.map(|id| format!("Call mcp__vigil__quiz with quiz_id \"{id}\".")))
    }
}

fn discard_line(reader: &mut impl BufRead) -> io::Result<(u64, bool)> {
    let mut count = 0;
    loop {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            return Ok((count, false));
        }
        let newline = memchr::memchr(b'\n', buffer);
        let consumed = newline.map_or(buffer.len(), |index| index + 1);
        reader.consume(consumed);
        count += consumed as u64;
        if newline.is_some() {
            return Ok((count, true));
        }
    }
}

fn usage_tokens(usage: &Value) -> Option<u64> {
    let input = usage["input_tokens"].as_u64()?;
    let cached = |key: &str| match usage.get(key) {
        None => Some(0),
        Some(value) => value.as_u64(),
    };
    Some(
        input
            .saturating_add(cached("cache_read_input_tokens")?)
            .saturating_add(cached("cache_creation_input_tokens")?),
    )
}

fn random_id() -> io::Result<String> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}
