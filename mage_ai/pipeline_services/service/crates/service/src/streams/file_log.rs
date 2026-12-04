//! The file source's log in the pipeline's state (local folder or MAGE_SERVICE_STATE_URL):
//! the files found, in order, and the next position the sinks took.
//!
//! Positions index the files by their place in the log, so the log only grows and its order
//! never changes. Each discovery writes one segment (`log-00000001.jsonl`); a segment is
//! written whole, so a crash leaves it or nothing. Past [`COMPACT_AFTER`] segments, a
//! snapshot (`snapshot-00000040.jsonl`) holds every file up to its number and the segments
//! it covers are removed; a crash between the two leaves segments the snapshot covers,
//! which loading skips.

use std::sync::Mutex;

use mage_connector_objectstore::source::{FileEntry, FileLog};
use mage_stream_ports::ConnectorError;

use crate::state_files::StateFiles;

/// Segments kept before they are folded into a snapshot: a load reads this many objects
/// at most, besides the snapshot.
pub(crate) const COMPACT_AFTER: u64 = 64;
const COMMITTED: &str = "committed";

pub(crate) struct StateFileLog {
    files: StateFiles,
    /// The number of the last segment or snapshot written; known after the first load.
    last: Mutex<Option<u64>>,
}

impl StateFileLog {
    pub(crate) fn new(files: StateFiles) -> Self {
        Self {
            files,
            last: Mutex::new(None),
        }
    }

    fn numbered(name: &str, prefix: &str) -> Option<u64> {
        name.strip_prefix(prefix)?
            .strip_suffix(".jsonl")?
            .parse()
            .ok()
    }

    /// The newest snapshot and the segments after it, both by number.
    fn layout(&self) -> Result<(Option<u64>, Vec<u64>), ConnectorError> {
        let names = self.files.list().map_err(ConnectorError::retryable)?;
        let snapshot = names
            .iter()
            .filter_map(|n| Self::numbered(n, "snapshot-"))
            .max();
        let mut segments: Vec<u64> = names
            .iter()
            .filter_map(|n| Self::numbered(n, "log-"))
            .filter(|n| snapshot.is_none_or(|s| *n > s))
            .collect();
        segments.sort_unstable();
        Ok((snapshot, segments))
    }

    fn read_entries(&self, name: &str) -> Result<Vec<FileEntry>, ConnectorError> {
        let bytes = self
            .files
            .read(name)
            .map_err(ConnectorError::retryable)?
            .ok_or_else(|| {
                ConnectorError::retryable(format!("{} is gone", self.files.describe(name)))
            })?;
        bytes
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| {
                serde_json::from_slice(line).map_err(|e| {
                    ConnectorError::fatal(format!(
                        "{} is not a file log ({e}); remove the pipeline's files folder to \
                         read every file again",
                        self.files.describe(name)
                    ))
                })
            })
            .collect()
    }

    fn encode(files: &[FileEntry]) -> Result<Vec<u8>, ConnectorError> {
        let mut out = Vec::new();
        for file in files {
            serde_json::to_writer(&mut out, file)
                .map_err(|e| ConnectorError::fatal(e.to_string()))?;
            out.push(b'\n');
        }
        Ok(out)
    }

    fn snapshot_name(number: u64) -> String {
        format!("snapshot-{number:08}.jsonl")
    }

    fn segment_name(number: u64) -> String {
        format!("log-{number:08}.jsonl")
    }
}

impl FileLog for StateFileLog {
    fn load(&self) -> Result<Vec<FileEntry>, ConnectorError> {
        let (snapshot, segments) = self.layout()?;
        let mut files = match snapshot {
            Some(number) => self.read_entries(&Self::snapshot_name(number))?,
            None => Vec::new(),
        };
        for number in &segments {
            files.extend(self.read_entries(&Self::segment_name(*number))?);
        }
        *self
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            segments.last().copied().or(snapshot).or(Some(0));
        if segments.len() as u64 >= COMPACT_AFTER {
            let number = *segments.last().expect("segments");
            self.files
                .write(&Self::snapshot_name(number), &Self::encode(&files)?)
                .map_err(ConnectorError::retryable)?;
            for old in segments {
                self.files
                    .remove(&Self::segment_name(old))
                    .map_err(ConnectorError::retryable)?;
            }
            if let Some(old) = snapshot {
                self.files
                    .remove(&Self::snapshot_name(old))
                    .map_err(ConnectorError::retryable)?;
            }
        }
        Ok(files)
    }

    fn append(&self, files: &[FileEntry]) -> Result<(), ConnectorError> {
        if files.is_empty() {
            return Ok(());
        }
        let mut last = self
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let number = match *last {
            Some(number) => number + 1,
            None => {
                let (snapshot, segments) = self.layout()?;
                segments.last().copied().or(snapshot).unwrap_or(0) + 1
            }
        };
        self.files
            .write(&Self::segment_name(number), &Self::encode(files)?)
            .map_err(ConnectorError::retryable)?;
        *last = Some(number);
        Ok(())
    }

    fn committed(&self) -> Result<Option<i64>, ConnectorError> {
        let Some(bytes) = self
            .files
            .read(COMMITTED)
            .map_err(ConnectorError::retryable)?
        else {
            return Ok(None);
        };
        String::from_utf8_lossy(&bytes)
            .trim()
            .parse()
            .map(Some)
            .map_err(|e| {
                ConnectorError::fatal(format!(
                    "{} holds no position ({e})",
                    self.files.describe(COMMITTED)
                ))
            })
    }

    fn commit(&self, next: i64) -> Result<(), ConnectorError> {
        self.files
            .write(COMMITTED, next.to_string().as_bytes())
            .map_err(ConnectorError::retryable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(path: &str) -> FileEntry {
        FileEntry {
            path: path.to_string(),
            size: 1,
            modified_ms: 1,
            e_tag: None,
        }
    }

    fn paths(files: &[FileEntry]) -> Vec<&str> {
        files.iter().map(|f| f.path.as_str()).collect()
    }

    #[test]
    fn the_log_keeps_its_order_across_restarts_and_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateFiles::Local(dir.path().to_path_buf());
        let log = StateFileLog::new(state.clone());
        assert!(log.load().unwrap().is_empty());
        assert_eq!(log.committed().unwrap(), None);
        for i in 0..COMPACT_AFTER + 3 {
            log.append(&[entry(&format!("f{i}"))]).unwrap();
        }
        log.append(&[]).unwrap();
        log.commit(42).unwrap();

        // A restart reads every segment, then folds them into one snapshot.
        let log = StateFileLog::new(state.clone());
        let files = log.load().unwrap();
        assert_eq!(files.len() as u64, COMPACT_AFTER + 3);
        assert_eq!(files[0].path, "f0");
        assert_eq!(
            files.last().unwrap().path,
            format!("f{}", COMPACT_AFTER + 2)
        );
        assert_eq!(log.committed().unwrap(), Some(42));
        let names = state.list().unwrap();
        assert!(names.iter().all(|n| !n.starts_with("log-")), "{names:?}");

        // Appends after the snapshot come after it; without a load first too.
        log.append(&[entry("after")]).unwrap();
        let log = StateFileLog::new(state.clone());
        log.append(&[entry("later")]).unwrap();
        let again = StateFileLog::new(state.clone()).load().unwrap();
        assert_eq!(&paths(&again)[again.len() - 2..], ["after", "later"]);
        assert_eq!(again.len(), files.len() + 2);
    }

    #[test]
    fn segments_a_crash_left_behind_a_snapshot_are_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateFiles::Local(dir.path().to_path_buf());
        let log = StateFileLog::new(state.clone());
        log.append(&[entry("a")]).unwrap();
        log.append(&[entry("b")]).unwrap();
        // The snapshot was written; removing the segments it covers did not happen.
        state
            .write(
                &StateFileLog::snapshot_name(2),
                &StateFileLog::encode(&[entry("a"), entry("b")]).unwrap(),
            )
            .unwrap();
        log.append(&[entry("c")]).unwrap();
        let files = StateFileLog::new(state.clone()).load().unwrap();
        assert_eq!(paths(&files), ["a", "b", "c"]);

        state.write("log-00000009.jsonl", b"not json\n").unwrap();
        let error = StateFileLog::new(state).load().unwrap_err();
        assert!(
            error.message.contains("is not a file log"),
            "{}",
            error.message
        );
    }
}
