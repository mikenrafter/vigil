use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};

use crate::inputs::open_regular_file;
use crate::watch::{FileStamp, InputState};

/// The history present at admission: the first `len` bytes of one file. It
/// applies only while that file identity still starts with those exact bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Baseline {
    dev: u64,
    ino: u64,
    len: u64,
    hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LogProgress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baseline: Option<Baseline>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prefix_hash: Option<String>,
    pub malformed_lines: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_line: Option<String>,
}

pub(crate) fn parse(spec: &str) -> Option<(&str, Vec<(String, String)>)> {
    let (path, query) = spec.split_once('?')?;
    let fields = query
        .split('&')
        .map(|pair| {
            pair.split_once('=')
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
        })
        .collect::<Option<Vec<_>>>()?;
    valid(Path::new(path), &fields).then_some((path, fields))
}

pub(crate) fn valid(path: &Path, fields: &[(String, String)]) -> bool {
    !path.as_os_str().is_empty()
        && !fields.is_empty()
        && fields.iter().all(|(key, _)| !key.is_empty())
}

fn matches(fields: &[(String, String)], line: &[u8]) -> serde_json::Result<bool> {
    let entry: &RawValue = serde_json::from_slice(line)?;
    if !entry.get().starts_with('{') {
        return Ok(false);
    }
    let entry: BTreeMap<String, &RawValue> = serde_json::from_str(entry.get())?;
    Ok(fields.iter().all(|(key, expected)| {
        let Some(actual) = entry.get(key).map(|value| value.get()) else {
            return false;
        };
        match actual.as_bytes().first() {
            Some(b'"') => serde_json::from_str::<String>(actual)
                .is_ok_and(|string| string == *expected || same_number(&string, expected)),
            Some(b'-' | b'0'..=b'9') => same_number(actual, expected),
            _ => false,
        }
    }))
}

fn same_number(actual: &str, expected: &str) -> bool {
    decimal(actual).is_some_and(|number| Some(number) == decimal(expected))
}

/// A JSON-style decimal: `-?digits(.digits)?([eE][+-]?digits)?`. Leading
/// zeros are allowed. `+3`, `3.` and `.5` are not numbers.
fn decimal(text: &str) -> Option<(bool, String, i64)> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (text, 0),
    };
    let (negative, unsigned) = match mantissa.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, mantissa),
    };
    let (whole, fraction) = match unsigned.split_once('.') {
        Some((_, "")) => return None,
        Some(parts) => parts,
        None => (unsigned, ""),
    };
    let mut digits = [whole, fraction].concat();
    if whole.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let significant = digits.trim_start_matches('0').len();
    if significant == 0 {
        return Some((false, String::new(), 0));
    }
    digits.drain(..digits.len() - significant);
    let trimmed_len = digits.trim_end_matches('0').len();
    let exponent = exponent
        .checked_add_unsigned((digits.len() - trimmed_len) as u64)?
        .checked_sub_unsigned(fraction.len() as u64)?;
    digits.truncate(trimmed_len);
    Some((negative, digits, exponent))
}

/// Hash the first `offset` bytes, leaving the file positioned at `offset`.
fn prefix_hasher(file: &mut File, offset: u64) -> io::Result<Sha256> {
    file.seek(SeekFrom::Start(0))?;
    let mut hash = Sha256::new();
    let mut prefix = file.take(offset);
    let mut bytes = [0; 8192];
    while prefix.limit() > 0 {
        let count = prefix.read(&mut bytes)?;
        if count == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        hash.update(&bytes[..count]);
    }
    Ok(hash)
}

fn fingerprint(hash: Sha256) -> String {
    hash.finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Advance through complete records in the opened file's size snapshot. The
/// returned state owns the cursor and first match for this input only.
///
/// The admission baseline is the file's complete lines at admission. A rescan
/// (the cursor's prefix no longer matches) skips it only while the same file
/// identity still starts with those exact bytes; otherwise the file is a new
/// run and every line in it is news.
pub(crate) fn read(
    path: &Path,
    fields: &[(String, String)],
    previous: &InputState,
) -> io::Result<InputState> {
    if previous.log.as_ref().is_some_and(|progress| progress.matched_line.is_some()) {
        return Ok(previous.clone());
    }
    let admission = previous.log.is_none();
    let mut matched_line = None;
    let mut malformed_lines = previous.log.as_ref().map_or(0, |progress| progress.malformed_lines);
    let mut state = scan(path, previous, false, |line, _, _| {
        match matches(fields, line) {
            Ok(true) if !admission => {
                let line = std::str::from_utf8(line).expect("a parsed JSON object is UTF-8");
                matched_line = Some(line.to_owned());
                return true;
            }
            Err(_) if !admission => malformed_lines = malformed_lines.saturating_add(1),
            _ => {}
        }
        false
    })?;
    if let Some(progress) = &mut state.log {
        if matched_line.is_some() {
            progress.baseline = None;
        }
        progress.matched_line = matched_line;
        progress.malformed_lines = malformed_lines;
    }
    Ok(state)
}

/// Visit complete records after the previous offset. On admission, also visit
/// the baseline records so a caller can initialize state from the history.
pub(crate) fn scan(
    path: &Path,
    previous: &InputState,
    append_only: bool,
    mut visit: impl FnMut(&[u8], u64, &FileStamp) -> bool,
) -> io::Result<InputState> {
    let mut progress = previous.log.clone().unwrap_or_default();
    let offset = previous.offset.unwrap_or(0);
    let (mut file, stamp) = match open_regular_file(path) {
        Ok(opened) => opened,
        Err(error) if error.kind() == io::ErrorKind::NotFound && (!append_only || offset == 0) => {
            progress.prefix_hash = None;
            progress.baseline = None;
            return Ok(InputState {
                log: Some(progress),
                ..InputState::default()
            });
        }
        Err(error) => return Err(error),
    };
    if previous.file == Some(stamp) {
        return Ok(previous.clone());
    }

    let admission = previous.log.is_none();
    let same_file = previous
        .file
        .is_some_and(|old| (old.dev, old.ino) == (stamp.dev, stamp.ino));
    let resumed = if same_file && offset <= stamp.size {
        let hash = prefix_hasher(&mut file, offset)?;
        (progress.prefix_hash.as_ref() == Some(&fingerprint(hash.clone()))).then_some(hash)
    } else {
        None
    };
    if append_only && offset > 0 && resumed.is_none() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "append-only log history changed"));
    }
    let (mut offset, mut hash) = match resumed {
        Some(hash) => (offset, hash),
        None => match progress.baseline.take() {
            Some(baseline) => match baseline_prefix(&mut file, &stamp, &baseline)? {
                Some(hash) => {
                    let len = baseline.len;
                    progress.baseline = Some(baseline);
                    (len, hash)
                }
                None => {
                    file.seek(SeekFrom::Start(0))?;
                    (0, Sha256::new())
                }
            },
            _ => {
                file.seek(SeekFrom::Start(0))?;
                (0, Sha256::new())
            }
        },
    };

    let mut reader = BufReader::new(file.take(stamp.size - offset));
    let mut bytes = Vec::new();
    loop {
        bytes.clear();
        let count = reader.read_until(b'\n', &mut bytes)?;
        if bytes.last() != Some(&b'\n') {
            break;
        }
        offset += count as u64;
        hash.update(&bytes);
        let line = &bytes[..count - 1];
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if visit(line, offset, &stamp) {
            break;
        }
    }
    let digest = fingerprint(hash);
    if admission {
        progress.baseline = Some(Baseline {
            dev: stamp.dev,
            ino: stamp.ino,
            len: offset,
            hash: digest.clone(),
        });
    }
    progress.prefix_hash = Some(digest);
    Ok(InputState {
        offset: Some(offset),
        file: Some(stamp),
        log: Some(progress),
        ..InputState::default()
    })
}

/// The hasher over the baseline prefix, left at the end of it, when this file
/// is the baseline's file and still starts with the baseline's bytes.
fn baseline_prefix(
    file: &mut File,
    stamp: &FileStamp,
    baseline: &Baseline,
) -> io::Result<Option<Sha256>> {
    if (baseline.dev, baseline.ino) != (stamp.dev, stamp.ino) || baseline.len > stamp.size {
        return Ok(None);
    }
    let hash = prefix_hasher(file, baseline.len)?;
    Ok((fingerprint(hash.clone()) == baseline.hash).then_some(hash))
}

pub(crate) fn append_record(path: &Path, record: &serde_json::Value) -> io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let mut bytes = serde_json::to_vec(record)?;
    bytes.push(b'\n');
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .mode(0o600)
        .custom_flags(0o4000) // O_NONBLOCK
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(io::Error::other("not a regular file"));
    }
    // tq's append_gate uses the same flock while it writes a batch.
    file.lock()?;
    if file.metadata()?.len() > 0 {
        file.seek(SeekFrom::End(-1))?;
        let mut last = [0];
        file.read_exact(&mut last)?;
        if last[0] != b'\n' {
            bytes.insert(0, b'\n');
        }
    }
    if file.write(&bytes)? != bytes.len() {
        return Err(io::Error::from(io::ErrorKind::WriteZero));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_file_ends_the_admission_baseline_even_when_a_new_file_reuses_its_inode() {
        // why: inode numbers are reused. The baseline must end when the file disappears, not rely on the
        //      next file having a different inode.
        // catches: keeping the baseline across NotFound.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("slice.jsonl");
        std::fs::write(&path, "{\"event\":\"gate-ok\"}\n").unwrap();
        let fields = vec![("event".to_owned(), "gate-ok".to_owned())];
        let admitted = read(&path, &fields, &InputState::default()).unwrap();
        assert!(admitted.log.as_ref().unwrap().baseline.is_some());
        std::fs::remove_file(&path).unwrap();
        let missing = read(&path, &fields, &admitted).unwrap();
        assert_eq!(missing.log.unwrap().baseline, None);
    }
}
