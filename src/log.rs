use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};

use crate::inputs::{hash_hex, open_regular_file};
use crate::watch::InputState;

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LogProgress {
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    baseline_matches: BTreeSet<String>,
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

fn decimal(text: &str) -> Option<(bool, String, i64)> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (text, 0),
    };
    let negative = mantissa.starts_with('-');
    let unsigned = mantissa.strip_prefix(['-', '+']).unwrap_or(mantissa);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let mut digits = [whole, fraction].concat();
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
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

fn prefix_hasher(file: &mut File, offset: u64) -> io::Result<Sha256> {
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
pub(crate) fn read(
    path: &Path,
    fields: &[(String, String)],
    previous: &InputState,
) -> io::Result<InputState> {
    let mut progress = previous.log.clone().unwrap_or_default();
    if progress.matched_line.is_some() {
        return Ok(previous.clone());
    }
    let (mut file, stamp) = match open_regular_file(path) {
        Ok(opened) => opened,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            progress.prefix_hash = None;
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

    let offset = previous.offset.unwrap_or(0);
    let same_file = previous
        .file
        .is_some_and(|old| (old.dev, old.ino) == (stamp.dev, stamp.ino));
    let prefix = if same_file && offset <= stamp.size {
        let hash = prefix_hasher(&mut file, offset)?;
        (progress.prefix_hash.as_ref() == Some(&fingerprint(hash.clone()))).then_some(hash)
    } else {
        None
    };
    let replay = previous.log.is_some() && prefix.is_none();
    let baseline = previous.log.is_none();
    let (mut offset, mut hash) = match prefix {
        Some(hash) => (offset, hash),
        None => {
            file.seek(SeekFrom::Start(0))?;
            (0, Sha256::new())
        }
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
        match matches(fields, line) {
            Ok(true) => {
                let line = std::str::from_utf8(line).expect("a parsed JSON object is UTF-8");
                if baseline {
                    progress.baseline_matches.insert(hash_hex(line));
                } else if !replay || !progress.baseline_matches.contains(&hash_hex(line)) {
                    progress.matched_line = Some(line.to_owned());
                    progress.baseline_matches.clear();
                    break;
                }
            }
            Err(_) if !baseline => {
                progress.malformed_lines = progress.malformed_lines.saturating_add(1)
            }
            _ => {}
        }
    }
    progress.prefix_hash = Some(fingerprint(hash));
    Ok(InputState {
        offset: Some(offset),
        file: Some(stamp),
        log: Some(progress),
        ..InputState::default()
    })
}
