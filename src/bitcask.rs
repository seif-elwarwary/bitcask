mod compaction;
mod recovery;

pub use compaction::CompactionStats;

use crate::entry::{Entry, FLAG_STANDARD, FLAG_TOMBSTONE, HEADER_SIZE};
use std::collections::HashMap;
use std::fs::File;
use std::io::{Error, ErrorKind, Result, Write};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

const LOG_FILE_NAME: &str = "data.log";
const TEMP_LOG_FILE_NAME: &str = "data.log.tmp";
const MAX_RETAINED_APPEND_BUFFER: usize = 64 * 1024;

pub enum SyncPolicy {
    Always,
    None,
}

/// An operation in an ordered write batch.
#[derive(Debug, Clone)]
pub enum WriteOp {
    Set { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

/// A record location in the store's single log file.
pub struct LogPointer {
    offset: u64,
    len: u32,
}

/// A single-owner store backed by an append-only log.
///
/// An append I/O error can leave complete records on disk. After an append
/// I/O error or a compaction directory-sync error, reopen before mutating the
/// store. Replay determines which records survived.
pub struct Bitcask {
    key_dir: HashMap<Vec<u8>, LogPointer>,
    sync_policy: SyncPolicy,
    writes_blocked: bool,
    write_offset: u64,
    append_buffer: Vec<u8>,
    writer: File,
    reader: File,
    dir: PathBuf,
}

impl Bitcask {
    fn ensure_writable(&self) -> Result<()> {
        if self.writes_blocked {
            return Err(Error::other("reopen Bitcask after a write or sync failure"));
        }
        Ok(())
    }

    fn append_entry(&mut self, entry: &Entry) -> Result<LogPointer> {
        self.append_with_sync(entry, File::sync_data)
    }

    fn append_with_sync(
        &mut self,
        entry: &Entry,
        sync_data: impl FnOnce(&File) -> Result<()>,
    ) -> Result<LogPointer> {
        self.with_append_buffer(|db, data| {
            let offset = db.write_offset;
            let len = entry.encode_into(data)?;
            db.append_bytes_with_sync(data, sync_data)?;
            Ok(LogPointer { offset, len })
        })
    }

    fn with_append_buffer<T>(
        &mut self,
        append: impl FnOnce(&mut Self, &mut Vec<u8>) -> Result<T>,
    ) -> Result<T> {
        let mut data = std::mem::take(&mut self.append_buffer);
        let result = append(self, &mut data);
        if data.capacity() <= MAX_RETAINED_APPEND_BUFFER {
            data.clear();
            self.append_buffer = data;
        }
        result
    }

    fn append_bytes_with_sync(
        &mut self,
        data: &[u8],
        sync_data: impl FnOnce(&File) -> Result<()>,
    ) -> Result<()> {
        let next_offset = self
            .write_offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "log offset overflow"))?;
        let result = self
            .writer
            .write_all(data)
            .and_then(|()| match self.sync_policy {
                SyncPolicy::Always => sync_data(&self.writer),
                SyncPolicy::None => Ok(()),
            });
        if let Err(e) = result {
            self.writes_blocked = true;
            return Err(e);
        }

        self.write_offset = next_offset;
        Ok(())
    }

    fn now_millis() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(ptr) = self.key_dir.get(key) else {
            return Ok(None);
        };

        let mut buf = vec![0u8; ptr.len as usize];
        let Some(value_range) = self.read_value_range(ptr, &mut buf)? else {
            return Ok(None);
        };

        let value_len = value_range.len();
        // For a small value, release the larger allocation that held the key.
        if value_len < value_range.start {
            return Ok(Some(buf[value_range].to_vec()));
        }
        buf.copy_within(value_range, 0);
        buf.truncate(value_len);
        Ok(Some(buf))
    }

    /// Reads and verifies a record using caller-provided storage.
    ///
    /// The returned value borrows the buffer until the caller releases the slice.
    /// The buffer holds the encoded record on a hit and is cleared on a miss or error.
    /// Reuse the same buffer across calls to avoid allocating for each lookup.
    pub fn get_with_buffer<'buffer>(
        &self,
        key: &[u8],
        buffer: &'buffer mut Vec<u8>,
    ) -> Result<Option<&'buffer [u8]>> {
        let Some(ptr) = self.key_dir.get(key) else {
            buffer.clear();
            return Ok(None);
        };

        buffer.resize(ptr.len as usize, 0);
        let value = self.read_value_range(ptr, buffer);
        if !matches!(value, Ok(Some(_))) {
            buffer.clear();
        }
        Ok(value?.map(|range| &buffer[range]))
    }

    fn read_value_range(
        &self,
        ptr: &LogPointer,
        buffer: &mut [u8],
    ) -> Result<Option<Range<usize>>> {
        self.reader.read_exact_at(buffer, ptr.offset)?;
        let (key_len, _, flags) = Entry::verify_header_and_crc(buffer)?;
        Ok((flags != FLAG_TOMBSTONE).then_some(HEADER_SIZE + key_len..buffer.len()))
    }

    /// Appends operations in order and publishes their index changes after the append succeeds.
    ///
    /// With `SyncPolicy::Always`, a nonempty batch shares one sync before returning success.
    /// Recovery can apply a valid prefix of an interrupted batch. Each delete writes a
    /// tombstone, including when its key is absent. Encoded records are buffered together,
    /// so callers should choose batch sizes that fit their memory and latency budgets.
    pub fn write_batch(&mut self, operations: impl IntoIterator<Item = WriteOp>) -> Result<()> {
        self.write_batch_with_sync(operations, File::sync_data)
    }

    fn write_batch_with_sync(
        &mut self,
        operations: impl IntoIterator<Item = WriteOp>,
        sync_data: impl FnOnce(&File) -> Result<()>,
    ) -> Result<()> {
        self.ensure_writable()?;
        self.with_append_buffer(|db, data| {
            let mut updates = Vec::new();
            let timestamp = Self::now_millis();
            for operation in operations {
                let (key, value, flags) = match operation {
                    WriteOp::Set { key, value } => (key, value, FLAG_STANDARD),
                    WriteOp::Delete { key } => (key, Vec::new(), FLAG_TOMBSTONE),
                };
                let entry = Entry {
                    key,
                    value,
                    timestamp,
                    flags,
                };
                let offset = data.len() as u64;
                let len = entry.encode_into(data)?;
                let ptr = (flags == FLAG_STANDARD).then_some(LogPointer { offset, len });
                updates.push((entry.key, ptr));
            }

            if data.is_empty() {
                return Ok(());
            }
            let start = db.write_offset;
            db.append_bytes_with_sync(data, sync_data)?;

            for (key, ptr) in updates {
                if let Some(mut ptr) = ptr {
                    ptr.offset += start;
                    db.key_dir.insert(key, ptr);
                } else {
                    db.key_dir.remove(&key);
                }
            }
            Ok(())
        })
    }

    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        self.ensure_writable()?;
        let entry = Entry {
            key,
            value,
            timestamp: Self::now_millis(),
            flags: FLAG_STANDARD,
        };

        let ptr = self.append_entry(&entry)?;
        self.key_dir.insert(entry.key, ptr);
        Ok(())
    }

    pub fn delete(&mut self, key: Vec<u8>) -> Result<()> {
        self.ensure_writable()?;
        if !self.key_dir.contains_key(&key) {
            return Ok(());
        }

        let entry = Entry {
            key,
            value: Vec::new(),
            timestamp: Self::now_millis(),
            flags: FLAG_TOMBSTONE,
        };

        self.append_entry(&entry)?;
        self.key_dir.remove(&entry.key);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::OpenOptions;
    use tempfile::TempDir;

    #[test]
    fn caller_buffer_is_reusable_and_cleared_on_miss_or_corruption() {
        let dir = TempDir::new().unwrap();
        let mut db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
        db.set(b"key".to_vec(), b"value".to_vec()).unwrap();
        db.set(b"empty".to_vec(), Vec::new()).unwrap();
        let mut buffer = Vec::new();

        assert_eq!(
            db.get_with_buffer(b"key", &mut buffer).unwrap(),
            Some(&b"value"[..])
        );
        let capacity = buffer.capacity();
        assert_eq!(
            db.get_with_buffer(b"empty", &mut buffer).unwrap(),
            Some(&[][..])
        );
        assert_eq!(db.get_with_buffer(b"missing", &mut buffer).unwrap(), None);
        assert!(buffer.is_empty());
        assert_eq!(buffer.capacity(), capacity);

        let log = OpenOptions::new()
            .write(true)
            .open(dir.path().join(LOG_FILE_NAME))
            .unwrap();
        log.write_all_at(b"x", (HEADER_SIZE + b"key".len()) as u64)
            .unwrap();
        let error = db.get_with_buffer(b"key", &mut buffer).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(buffer.is_empty());
        assert_eq!(buffer.capacity(), capacity);
    }

    #[test]
    fn batch_sync_failure_leaves_the_index_unchanged_and_requires_reopen() {
        let dir = TempDir::new().unwrap();
        let mut db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
        db.set(b"keep".to_vec(), b"original".to_vec()).unwrap();
        let offset = db.write_offset;

        db.write_batch_with_sync([], |_| panic!("an empty batch must not sync"))
            .unwrap();
        assert_eq!(db.writer.metadata().unwrap().len(), offset);
        let err = db
            .write_batch_with_sync(
                [
                    WriteOp::Delete {
                        key: b"keep".to_vec(),
                    },
                    WriteOp::Set {
                        key: b"new".to_vec(),
                        value: b"present".to_vec(),
                    },
                ],
                |file| {
                    assert!(file.metadata().unwrap().len() > offset);
                    Err(Error::other("injected batch sync failure"))
                },
            )
            .unwrap_err();

        assert_eq!(err.to_string(), "injected batch sync failure");
        assert_eq!(db.write_offset, offset);
        assert_eq!(db.get(b"keep").unwrap().as_deref(), Some(&b"original"[..]));
        assert_eq!(db.get(b"new").unwrap(), None);
        assert!(
            db.write_batch([WriteOp::Delete {
                key: b"keep".to_vec()
            }])
            .is_err()
        );
        drop(db);

        let db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
        assert_eq!(db.get(b"keep").unwrap(), None);
        assert_eq!(db.get(b"new").unwrap().as_deref(), Some(&b"present"[..]));
    }

    #[test]
    fn failed_append_sync_blocks_mutations_until_reopen() {
        let dir = TempDir::new().unwrap();
        let mut db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
        db.set(b"keep".to_vec(), b"original".to_vec()).unwrap();
        let offset = db.write_offset;
        let entry = Entry {
            key: b"keep".to_vec(),
            value: b"replacement".to_vec(),
            timestamp: 0,
            flags: FLAG_STANDARD,
        };

        let err = db
            .append_with_sync(&entry, |file| {
                assert!(file.metadata().unwrap().len() > offset);
                Err(Error::other("injected append sync failure"))
            })
            .err()
            .unwrap();
        assert_eq!(err.to_string(), "injected append sync failure");
        assert_eq!(db.get(b"keep").unwrap().as_deref(), Some(&b"original"[..]));
        let len_after_error = db.writer.metadata().unwrap().len();
        assert!(db.set(b"other".to_vec(), b"blocked".to_vec()).is_err());
        assert!(db.delete(b"keep".to_vec()).is_err());
        assert!(db.compact().is_err());
        assert_eq!(db.writer.metadata().unwrap().len(), len_after_error);
        drop(db);

        let mut db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
        assert_eq!(
            db.get(b"keep").unwrap().as_deref(),
            Some(&b"replacement"[..])
        );
        db.set(b"other".to_vec(), b"new".to_vec()).unwrap();
        assert_eq!(db.get(b"other").unwrap().as_deref(), Some(&b"new"[..]));
    }
}
