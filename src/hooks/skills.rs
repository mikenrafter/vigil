//! Claude's installed skill reads are kept across compaction. The transcript
//! cursor and file baselines advance in the same transaction as notice claims.
use super::protocol::{Event, Payload};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, Metadata},
    io::{Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::{Component, Path, PathBuf},
    sync::LazyLock,
};

pub(super) const SCAN_BYTES: u64 = 2 * 1024 * 1024;
pub(super) const SCAN_ROWS: usize = 256;
const MAX_SKILLS: usize = 64;
const MAX_FILES: usize = 192;
const FILE_BYTES: u64 = 128 * 1024;
const HASH_BYTES: u64 = 2 * 1024 * 1024;
const WITNESS_BYTES: u64 = 512;

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct History {
    cursor: Option<Cursor>,
    loaded: BTreeMap<PathBuf, i64>,
    baselines: BTreeMap<PathBuf, BTreeMap<PathBuf, Revision>>,
    limited: bool,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Cursor {
    path: PathBuf,
    device: u64,
    inode: u64,
    offset: u64,
    head: String,
    tail: String,
    discarding: bool,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Revision {
    fingerprint: [i64; 6],
    digest: String,
}

pub(super) struct Directories {
    home: Option<PathBuf>,
    installed: Option<PathBuf>,
    source: Option<PathBuf>,
    codex: Option<PathBuf>,
}

impl Directories {
    pub(super) fn new(home: Option<&Path>, env: &BTreeMap<&str, String>) -> Self {
        let directory = |key, default| {
            env.get(key)
                .map(PathBuf::from)
                .or_else(|| home.map(|home| home.join(default)))
        };
        Self {
            home: home.map(Path::to_owned),
            installed: directory("INSTALLED_SKILLS", ".claude/skills"),
            codex: directory("CODEX_SKILLS", ".agents/skills"),
            source: directory("MSTACK_SKILLS", "Documents/repos/mstack/skills"),
        }
    }

    pub(super) fn codex_skill(&self, raw: &str, cwd: Option<&Path>) -> Option<PathBuf> {
        if Path::new(raw).file_name()? != "SKILL.md" {
            return None;
        }
        let path = resolve(raw, cwd, self)?;
        let directory = path.parent()?;
        if !directory.is_dir() {
            return None;
        }
        let root = directory.parent()?;
        [
            self.installed.as_deref(),
            self.source.as_deref(),
            self.codex.as_deref(),
        ]
        .into_iter()
        .flatten()
        .any(|known| root == known)
        .then(|| directory.to_owned())
    }
}

impl History {
    pub(super) fn restart_rereads(&mut self, payload: &Payload, dirs: &Directories) -> Vec<String> {
        let scanned = payload
            .transcript_path
            .as_deref()
            .and_then(|path| self.scan(path, payload.cwd.as_deref(), dirs, &mut BTreeSet::new()));
        let mut lines = self.rereads();
        lines.extend(self.history_limit(scanned));
        lines
    }

    fn history_limit(&self, scanned: Option<bool>) -> Option<String> {
        (scanned != Some(true) || self.limited)
            .then(|| include_str!("copy/skill-history.txt").trim_end().into())
    }

    pub(super) fn observe(
        &mut self,
        payload: &Payload,
        dirs: &Directories,
        event: Event,
    ) -> Vec<String> {
        let mut edits = BTreeSet::new();
        let scanned = payload
            .transcript_path
            .as_deref()
            .and_then(|path| self.scan(path, payload.cwd.as_deref(), dirs, &mut edits));
        record_edit(
            payload.tool_name.as_deref(),
            &payload.tool_input,
            payload.cwd.as_deref(),
            dirs,
            &mut edits,
        );

        let restart = event == Event::Restart;
        let mut lines = if restart { self.rereads() } else { Vec::new() };
        let changes = self.changed_files(dirs, &edits);
        if !changes.is_empty() {
            lines.push(include_str!("copy/skill-changes.txt").trim_end().into());
            lines.extend(changes);
        }
        if restart {
            lines.extend(self.history_limit(scanned));
        }
        lines
    }

    fn scan(
        &mut self,
        path: &Path,
        cwd: Option<&Path>,
        dirs: &Directories,
        edits: &mut BTreeSet<PathBuf>,
    ) -> Option<bool> {
        let mut file = open_regular(path).ok()?;
        let stat = file.metadata().ok()?;
        let mut offset = 0;
        let mut discarding = false;
        if let Some(old) = &self.cursor {
            let same = old.path == path
                && old.device == stat.dev()
                && old.inode == stat.ino()
                && old.offset <= stat.len()
                && witnesses(&mut file, old.offset)? == (old.head.clone(), old.tail.clone());
            if same {
                offset = old.offset;
                discarding = old.discarding;
            } else {
                // Keep prior observed skill paths for rereads. Only new
                // transcript records can advance the cursor after a rewrite.
                self.limited = true;
            }
        }
        file.seek(SeekFrom::Start(offset)).ok()?;
        let mut bytes = Vec::new();
        (&mut file).take(SCAN_BYTES).read_to_end(&mut bytes).ok()?;
        let end = memchr::memchr_iter(b'\n', &bytes)
            .take(SCAN_ROWS)
            .last()
            .map_or(0, |i| i + 1);
        if end > 0 {
            let complete = &bytes[..end];
            let mut scanned_end = if discarding {
                discarding = false;
                memchr::memchr(b'\n', complete)? + 1
            } else {
                0
            };
            let mut matches = Vec::new();
            for needle in [
                b"Base directory for this skill:".as_slice(),
                b"SKILL.md",
                b"Edit",
                b"Write",
            ] {
                matches.extend(memchr::memmem::find_iter(complete, needle));
            }
            matches.sort_unstable();
            for hit in matches {
                if hit < scanned_end {
                    continue;
                }
                let start = memchr::memrchr(b'\n', &complete[scanned_end..hit])
                    .map_or(scanned_end, |i| scanned_end + i + 1);
                let finish = hit + memchr::memchr(b'\n', &complete[hit..])?;
                scanned_end = finish + 1;
                let line = &complete[start..finish];
                // Complete records here are bounded by SCAN_BYTES; longer records take the discard path.
                if let Ok(row) = serde_json::from_slice::<Value>(line) {
                    self.record(&row, cwd, dirs, edits);
                }
            }
        }
        if end == 0 && bytes.len() as u64 == SCAN_BYTES {
            // Advance across an oversized record without parsing a fragment.
            offset += SCAN_BYTES;
            discarding = true;
            self.limited = true;
        } else {
            offset += end as u64;
        }
        let (head, tail) = witnesses(&mut file, offset)?;
        self.cursor = Some(Cursor {
            path: path.into(),
            device: stat.dev(),
            inode: stat.ino(),
            offset,
            head,
            tail,
            discarding,
        });
        Some(offset == stat.len())
    }

    fn record(
        &mut self,
        row: &Value,
        cwd: Option<&Path>,
        dirs: &Directories,
        edits: &mut BTreeSet<PathBuf>,
    ) {
        read_paths(row, cwd, dirs, edits, |path, stamp| {
            if self.loaded.len() < MAX_SKILLS || self.loaded.contains_key(&path) {
                self.loaded.entry(path).or_insert(stamp);
            } else {
                self.limited = true;
            }
        });
    }

    fn rereads(&self) -> Vec<String> {
        let mut lines = Vec::new();
        let mut other = Vec::new();
        for path in self.loaded.keys() {
            let file = path.join("SKILL.md");
            if path.file_name().is_some_and(|name| name == "build-loop") {
                lines.push(
                    include_str!("copy/build-loop.txt")
                        .trim_end()
                        .replace("{path}", &file.display().to_string()),
                );
            } else {
                other.push(format!("- {}", file.display()));
            }
        }
        if !other.is_empty() {
            lines.push(include_str!("copy/reread.txt").trim_end().into());
            lines.extend(other);
        }
        lines
    }

    fn changed_files(&mut self, dirs: &Directories, edits: &BTreeSet<PathBuf>) -> Vec<String> {
        let mut budget = HASH_BYTES;
        let mut seen = BTreeSet::new();
        let mut output = Vec::new();
        for (loaded, stamp) in &self.loaded {
            let source = dirs
                .source
                .as_ref()
                .zip(loaded.file_name())
                .map(|(root, name)| root.join(name));
            for directory in std::iter::once(loaded).chain(source.as_ref().filter(|p| p.is_dir())) {
                if !seen.insert(directory.clone()) {
                    continue;
                }
                let previous = self.baselines.get(directory);
                let Some(next) = snapshot(directory, previous, &mut budget) else {
                    self.limited = true;
                    continue;
                };
                let changed: Vec<_> = next
                    .keys()
                    .chain(
                        previous
                            .into_iter()
                            .flat_map(|p| p.keys().filter(|key| !next.contains_key(*key))),
                    )
                    .filter(|key| {
                        !edits.contains(&directory.join(key))
                            && match previous {
                                Some(old) => {
                                    old.get(*key).map(|r| &r.digest)
                                        != next.get(*key).map(|r| &r.digest)
                                }
                                None => {
                                    *stamp > 0
                                        && next
                                            .get(*key)
                                            .is_some_and(|rev| revision_micros(rev) > *stamp)
                                }
                            }
                    })
                    .collect();
                // tq-mutant M-1911 condition assumes=A-1911 killed-by=prompt_and_tool_claim_each_band_and_skill_revision_once_then_rearm
                // | if changed.is_empty() {
                if !changed.is_empty() {
                    let label = if Some(directory) != source.as_ref() {
                        "installed copy"
                    } else if installed(dirs, loaded, directory, &changed, &next, &mut budget) {
                        "mstack source, installed"
                    } else {
                        "mstack source, awaiting installation"
                    };
                    output.push(format!(
                        "- {label} ({directory}): {files}",
                        directory = directory.display(),
                        files = changed
                            .iter()
                            .map(|name| name.display().to_string())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                }
                self.baselines.insert(directory.clone(), next);
            }
        }
        output
    }
}

pub(super) fn read_paths(
    row: &Value,
    cwd: Option<&Path>,
    dirs: &Directories,
    edits: &mut BTreeSet<PathBuf>,
    mut loaded: impl FnMut(PathBuf, i64),
) {
    static BASE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"Base directory for this skill: (\S+)").unwrap());
    static BASH: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?:~|\$HOME|\$\{HOME\})?[^\s'"\x60=]*?/SKILL\.md"#).unwrap()
    });
    // tq-mutant M-1919 skip-branch assumes=A-1919 killed-by=compact_summary_is_not_skill_evidence
    // | if row["isSidechain"] == true {
    if row["isSidechain"] == true || row["isCompactSummary"] == true {
        return;
    }
    let cwd = row["cwd"].as_str().map(Path::new).or(cwd);
    let stamp = row["timestamp"]
        .as_str()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map_or(0, |at| at.timestamp_micros());
    let content = &row["message"]["content"];
    let mut load = |raw: &str, is_directory| {
        let Some(path) = resolve(raw, cwd, dirs) else {
            return;
        };
        let path = if is_directory {
            path
        } else if let Some(parent) = path.parent() {
            parent.into()
        } else {
            return;
        };
        if path.is_dir() {
            loaded(path, stamp);
        }
    };
    let mut text_loads = |text: &str| {
        for hit in BASE.captures_iter(text) {
            load(&hit[1], true);
        }
    };
    if row["type"] == "user" {
        if let Some(text) = content.as_str() {
            text_loads(text);
        } else if let Some(blocks) = content.as_array() {
            for block in blocks {
                if block["type"] == "text"
                    && let Some(text) = block["text"].as_str()
                {
                    text_loads(text);
                }
            }
        }
    } else if row["type"] == "assistant"
        && let Some(blocks) = content.as_array()
    {
        for block in blocks.iter().filter(|block| block["type"] == "tool_use") {
            let input = &block["input"];
            let name = block["name"].as_str();
            record_edit(name, input, cwd, dirs, edits);
            match name {
                Some("Read") => {
                    if let Some(path) = input["file_path"]
                        .as_str()
                        .filter(|path| path.ends_with("/SKILL.md"))
                    {
                        load(path, false);
                    }
                }
                Some("Bash") => {
                    for hit in BASH.find_iter(input["command"].as_str().unwrap_or_default()) {
                        load(hit.as_str(), false);
                    }
                }
                _ => {}
            }
        }
    }
}

fn resolve(raw: &str, cwd: Option<&Path>, dirs: &Directories) -> Option<PathBuf> {
    for prefix in ["~/", "$HOME/", "${HOME}/"] {
        if let Some(rest) = raw.strip_prefix(prefix) {
            return Some(dirs.home.as_ref()?.join(rest));
        }
    }
    let path = Path::new(raw);
    let absolute = if path.is_absolute() {
        path.to_owned()
    } else {
        cwd?.join(path)
    };
    let mut clean = PathBuf::new();
    for part in absolute.components() {
        match part {
            Component::ParentDir => {
                clean.pop();
            }
            Component::CurDir => {}
            other => clean.push(other),
        }
    }
    Some(clean)
}

fn record_edit(
    name: Option<&str>,
    input: &Value,
    cwd: Option<&Path>,
    dirs: &Directories,
    edits: &mut BTreeSet<PathBuf>,
) {
    if matches!(name, Some("Edit" | "Write" | "NotebookEdit" | "MultiEdit"))
        && let Some(path) = input["file_path"]
            .as_str()
            .or_else(|| input["notebook_path"].as_str())
        && let Some(path) = resolve(path, cwd, dirs)
    {
        edits.insert(path);
    }
}

fn open_regular(path: &Path) -> std::io::Result<File> {
    if !fs::metadata(path)?.is_file() {
        return Err(std::io::Error::other("expected a regular file"));
    }
    File::open(path)
}

pub(super) fn witnesses(file: &mut File, offset: u64) -> Option<(String, String)> {
    let len = offset.min(WITNESS_BYTES);
    let mut data = vec![0; len as usize];
    file.seek(SeekFrom::Start(0)).ok()?;
    file.read_exact(&mut data).ok()?;
    let head = digest(&data);
    file.seek(SeekFrom::Start(offset - len)).ok()?;
    file.read_exact(&mut data).ok()?;
    Some((head, digest(&data)))
}

fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn fingerprint(stat: &Metadata) -> [i64; 6] {
    [
        stat.ino() as i64,
        stat.size() as i64,
        stat.mtime(),
        stat.mtime_nsec(),
        stat.ctime(),
        stat.ctime_nsec(),
    ]
}

fn revision_micros(revision: &Revision) -> i64 {
    revision.fingerprint[2]
        .saturating_mul(1_000_000)
        .saturating_add(revision.fingerprint[3] / 1000)
}

fn revision(path: &Path, old: Option<&Revision>, budget: &mut u64) -> Option<Revision> {
    let stat = fs::metadata(path).ok()?;
    if !stat.is_file() || stat.len() > FILE_BYTES {
        return None;
    }
    let stamp = fingerprint(&stat);
    if let Some(old) = old.filter(|rev| rev.fingerprint == stamp) {
        return Some(old.clone());
    }
    let cap = (*budget).min(FILE_BYTES);
    if stat.len() > cap {
        return None;
    }
    let file = open_regular(path).ok()?;
    let mut bytes = Vec::new();
    (&file).take(cap + 1).read_to_end(&mut bytes).ok()?;
    *budget = budget.saturating_sub(bytes.len() as u64);
    if bytes.len() as u64 > cap || fingerprint(&file.metadata().ok()?) != stamp {
        return None;
    }
    Some(Revision {
        fingerprint: stamp,
        digest: digest(&bytes),
    })
}

fn snapshot(
    directory: &Path,
    previous: Option<&BTreeMap<PathBuf, Revision>>,
    budget: &mut u64,
) -> Option<BTreeMap<PathBuf, Revision>> {
    let mut pending = vec![directory.to_owned()];
    let mut visited = 0;
    let mut files = BTreeMap::new();
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir).ok()? {
            let entry = entry.ok()?;
            visited += 1;
            if visited > MAX_FILES {
                return None;
            }
            if entry.file_name().as_encoded_bytes().starts_with(b".") {
                continue;
            }
            let path = entry.path();
            if entry.file_type().ok()?.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "md") {
                let relative = path.strip_prefix(directory).ok()?.to_owned();
                let file = revision(&path, previous.and_then(|old| old.get(&relative)), budget)?;
                files.insert(relative, file);
            }
        }
    }
    Some(files)
}

fn installed(
    dirs: &Directories,
    loaded: &Path,
    directory: &Path,
    changed: &[&PathBuf],
    source: &BTreeMap<PathBuf, Revision>,
    budget: &mut u64,
) -> bool {
    let installed = dirs
        .installed
        .as_ref()
        .zip(loaded.file_name())
        .map(|(root, name)| root.join(name));
    std::iter::once(loaded)
        .chain(installed.as_deref())
        .any(|copy| {
            copy.canonicalize().ok() != directory.canonicalize().ok()
                && changed.iter().all(|name| {
                    let path = copy.join(name);
                    match source.get(*name) {
                        Some(found) => revision(&path, None, budget)
                            .is_some_and(|rev| rev.digest == found.digest),
                        None => !path.exists(),
                    }
                })
        })
}
