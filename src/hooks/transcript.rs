//! Bounded complete-line batches shared by skill history and quiz observations.
use super::skills::{SCAN_BYTES, SCAN_ROWS, witnesses};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Cursor {
    path: PathBuf,
    pub device: u64,
    pub inode: u64,
    pub offset: u64,
    head: String,
    tail: String,
    discarding: bool,
}

/// Each batch reads at most SCAN_BYTES and consumes at most SCAN_ROWS lines.
/// Oversized rows expose only their first fragment; later fragments are discarded.
/// Cursor witnesses are obtained before returning, so callers can commit atomically.
pub(super) struct Batch {
    pub cursor: Cursor,
    pub rewound: bool,
    pub caught_up: bool,
    pub oversized: bool,
    pub offset: u64,
    bytes: Vec<u8>,
    start: usize,
    end: usize,
    prefix: bool,
}

impl Batch {
    pub(super) fn read(path: &Path, old: Option<&Cursor>, fallback: u64) -> io::Result<Self> {
        if !fs::metadata(path)?.is_file() {
            return Err(io::Error::other("expected a regular transcript"));
        }
        let mut file = File::open(path)?;
        let stat = file.metadata()?;
        let mut offset = fallback.min(stat.len());
        let mut discarding = false;
        let mut rewound = false;
        if let Some(old) = old {
            if old.path == path
                && old.device == stat.dev()
                && old.inode == stat.ino()
                && old.offset <= stat.len()
                && witnesses(&mut file, old.offset).as_ref()
                    == Some(&(old.head.clone(), old.tail.clone()))
            {
                offset = old.offset;
                discarding = old.discarding;
            } else {
                rewound = true;
            }
        }
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = Vec::new();
        (&mut file).take(SCAN_BYTES).read_to_end(&mut bytes)?;
        let end = memchr::memchr_iter(b'\n', &bytes)
            .take(SCAN_ROWS)
            .last()
            .map_or(0, |i| i + 1);
        let start = if discarding && end > 0 {
            discarding = false;
            memchr::memchr(b'\n', &bytes).expect("end contains a newline") + 1
        } else {
            0
        };
        let oversized = end == 0 && bytes.len() as u64 == SCAN_BYTES;
        let prefix = oversized && !discarding;
        let next = if oversized {
            discarding = true;
            offset + bytes.len() as u64
        } else {
            offset + end as u64
        };
        let (head, tail) = witnesses(&mut file, next)
            .ok_or_else(|| io::Error::other("could not witness transcript cursor"))?;
        Ok(Self {
            cursor: Cursor {
                path: path.into(),
                device: stat.dev(),
                inode: stat.ino(),
                offset: next,
                head,
                tail,
                discarding,
            },
            rewound,
            caught_up: next == stat.len() && !discarding,
            oversized,
            offset,
            bytes,
            start,
            end,
            prefix,
        })
    }

    pub(super) fn lines(&self) -> impl Iterator<Item = (u64, &[u8])> {
        let mut offset = self.offset + self.start as u64;
        self.bytes[self.start..self.end]
            .split_inclusive(|byte| *byte == b'\n')
            .map(move |line| {
                let start = offset;
                offset += line.len() as u64;
                (start, line)
            })
    }

    pub(super) fn prefix(&self) -> Option<&[u8]> {
        self.prefix.then_some(self.bytes.as_slice())
    }
}
