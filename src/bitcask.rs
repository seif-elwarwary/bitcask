mod compaction;
mod mmap;
mod recovery;

pub use compaction::CompactionStats;

use crate::entry::{Entry, FLAG_STANDARD, FLAG_TOMBSTONE, HEADER_SIZE};
use foldhash::fast::RandomState;
use mmap::ReadMap;
use std::collections::HashMap;
use std::fs::File;
use std::io::{Error, ErrorKind, Result, Write};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

const LOG_FILE_NAME: &str = "data.log";
const TEMP_LOG_FILE_NAME: &str = "data.log.tmp";
const WRITE_BUFFER_SIZE: usize = 256 * 1024;
const MAX_RETAINED_WRITE_BUFFER: usize = 256 * 1024;
const PREALLOCATE_CHUNK_SIZE: u64 = 4 * 1024 * 1024;

type KeyDir = HashMap<Box<[u8]>, LogPointer, RandomState>;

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
    key_dir: KeyDir,
    sync_policy: SyncPolicy,
    writes_blocked: bool,
    write_offset: u64,
    flushed_offset: u64,
    preallocated_offset: u64,
    write_buffer: Vec<u8>,
    writer: File,
    reader: File,
    use_mmap: bool,
    read_map: Option<ReadMap>,
    dir: PathBuf,
}

impl Drop for Bitcask {
    fn drop(&mut self) {
        if !self.writes_blocked && !self.write_buffer.is_empty() {
            let _ = self.writer.write_all(&self.write_buffer);
        }
    }
}

impl Bitcask {
    fn ensure_writable(&self) -> Result<()> {
        if self.writes_blocked {
            return Err(Error::other("reopen Bitcask after a write or sync failure"));
        }
        Ok(())
    }

    pub(crate) fn refresh_read_map(&mut self) {
        if !self.use_mmap || self.flushed_offset == 0 {
            self.read_map = None;
            return;
        }
        match ReadMap::map(&self.reader, self.flushed_offset) {
            Ok(map) => self.read_map = map,
            Err(_) => self.read_map = None,
        }
    }

    /// Flushes buffered writes to the underlying log file without syncing to disk.
    pub fn flush(&mut self) -> Result<()> {
        self.ensure_writable()?;
        self.flush_buffer_with_sync(|_| Ok(()))
    }

    fn flush_buffer_with_sync(
        &mut self,
        sync_data: impl FnOnce(&File) -> Result<()>,
    ) -> Result<()> {
        if self.write_buffer.is_empty() {
            return Ok(());
        }
        let next_flushed = self
            .flushed_offset
            .checked_add(self.write_buffer.len() as u64)
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "log offset overflow"))?;
        if next_flushed > self.preallocated_offset {
            let target = next_flushed.next_multiple_of(PREALLOCATE_CHUNK_SIZE);
            self.preallocated_offset = preallocate(&self.writer, self.preallocated_offset, target);
        }

        let result = self
            .writer
            .write_all(&self.write_buffer)
            .and_then(|()| match self.sync_policy {
                SyncPolicy::Always => sync_data(&self.writer),
                SyncPolicy::None => Ok(()),
            });
        if let Err(e) = result {
            self.writes_blocked = true;
            return Err(e);
        }

        self.flushed_offset = next_flushed;
        self.write_offset = next_flushed;
        if self.write_buffer.capacity() > MAX_RETAINED_WRITE_BUFFER {
            self.write_buffer = Vec::new();
        } else {
            self.write_buffer.clear();
        }
        self.refresh_read_map();
        Ok(())
    }

    fn append_parts_with_sync(
        &mut self,
        timestamp: u64,
        flags: u8,
        key: &[u8],
        value: &[u8],
        sync_data: impl FnOnce(&File) -> Result<()>,
    ) -> Result<LogPointer> {
        let offset = self.write_offset;
        let prev_buf_len = self.write_buffer.len();
        let len = match Entry::encode_parts_into(timestamp, flags, key, value, &mut self.write_buffer)
        {
            Ok(len) => len,
            Err(e) => {
                self.write_buffer.truncate(prev_buf_len);
                return Err(e);
            }
        };
        let Some(next_offset) = offset.checked_add(u64::from(len)) else {
            self.write_buffer.truncate(prev_buf_len);
            return Err(Error::new(ErrorKind::InvalidInput, "log offset overflow"));
        };

        let should_flush = matches!(self.sync_policy, SyncPolicy::Always)
            || self.write_buffer.len() >= WRITE_BUFFER_SIZE;
        if should_flush {
            if let Err(e) = self.flush_buffer_with_sync(sync_data) {
                self.write_buffer.truncate(prev_buf_len);
                return Err(e);
            }
        } else {
            self.write_offset = next_offset;
        }
        Ok(LogPointer { offset, len })
    }

    #[cfg(test)]
    fn append_with_sync(
        &mut self,
        entry: &Entry,
        sync_data: impl FnOnce(&File) -> Result<()>,
    ) -> Result<LogPointer> {
        self.append_parts_with_sync(
            entry.timestamp,
            entry.flags,
            &entry.key,
            &entry.value,
            sync_data,
        )
    }

    fn now_millis() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    #[inline]
    fn read_slice(&self, ptr: &LogPointer) -> Option<&[u8]> {
        let len = ptr.len as usize;
        if ptr.offset >= self.flushed_offset {
            let rel_start = usize::try_from(ptr.offset - self.flushed_offset).ok()?;
            let rel_end = rel_start.checked_add(len)?;
            return self.write_buffer.get(rel_start..rel_end);
        }
        let map = self.read_map.as_ref()?;
        let start = usize::try_from(ptr.offset).ok()?;
        let end = start.checked_add(len)?;
        map.as_slice().get(start..end)
    }

    #[inline]
    fn verify_value_range(record: &[u8]) -> Result<Option<Range<usize>>> {
        let (key_len, _, flags) = Entry::verify_header_and_crc(record)?;
        Ok((flags != FLAG_TOMBSTONE).then_some(HEADER_SIZE + key_len..record.len()))
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(ptr) = self.key_dir.get(key) else {
            return Ok(None);
        };

        if let Some(record) = self.read_slice(ptr) {
            let Some(value_range) = Self::verify_value_range(record)? else {
                return Ok(None);
            };
            return Ok(Some(record[value_range].to_vec()));
        }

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
    /// The buffer is cleared on a miss or error. Reuse the same buffer across
    /// calls to avoid allocating for each lookup.
    pub fn get_with_buffer<'buffer>(
        &self,
        key: &[u8],
        buffer: &'buffer mut Vec<u8>,
    ) -> Result<Option<&'buffer [u8]>> {
        let Some(ptr) = self.key_dir.get(key) else {
            buffer.clear();
            return Ok(None);
        };

        if let Some(record) = self.read_slice(ptr) {
            match Self::verify_value_range(record) {
                Ok(Some(value_range)) => {
                    buffer.clear();
                    buffer.extend_from_slice(&record[value_range]);
                    return Ok(Some(buffer.as_slice()));
                }
                Ok(None) => {
                    buffer.clear();
                    return Ok(None);
                }
                Err(e) => {
                    buffer.clear();
                    return Err(e);
                }
            }
        }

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
        Self::verify_value_range(buffer)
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
        let prev_buf_len = self.write_buffer.len();
        let start_offset = self.write_offset;
        let mut current_offset = start_offset;
        let mut updates = Vec::new();
        let timestamp = Self::now_millis();

        for operation in operations {
            let (key, value, flags) = match operation {
                WriteOp::Set { key, value } => (key, value, FLAG_STANDARD),
                WriteOp::Delete { key } => (key, Vec::new(), FLAG_TOMBSTONE),
            };
            let len = match Entry::encode_parts_into(
                timestamp,
                flags,
                &key,
                &value,
                &mut self.write_buffer,
            ) {
                Ok(len) => len,
                Err(e) => {
                    self.write_buffer.truncate(prev_buf_len);
                    return Err(e);
                }
            };
            let Some(next_offset) = current_offset.checked_add(u64::from(len)) else {
                self.write_buffer.truncate(prev_buf_len);
                return Err(Error::new(ErrorKind::InvalidInput, "log offset overflow"));
            };
            let ptr = (flags == FLAG_STANDARD).then_some(LogPointer {
                offset: current_offset,
                len,
            });
            updates.push((key.into_boxed_slice(), ptr));
            current_offset = next_offset;
        }

        if self.write_buffer.len() == prev_buf_len {
            return Ok(());
        }

        let should_flush = matches!(self.sync_policy, SyncPolicy::Always)
            || self.write_buffer.len() >= WRITE_BUFFER_SIZE;
        if should_flush {
            if let Err(e) = self.flush_buffer_with_sync(sync_data) {
                self.write_buffer.truncate(prev_buf_len);
                return Err(e);
            }
        } else {
            self.write_offset = current_offset;
        }

        for (key, ptr) in updates {
            if let Some(ptr) = ptr {
                self.key_dir.insert(key, ptr);
            } else {
                self.key_dir.remove(key.as_ref());
            }
        }
        Ok(())
    }

    pub fn set(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<()> {
        self.ensure_writable()?;
        let key = key.as_ref();
        let value = value.as_ref();
        let ptr = self.append_parts_with_sync(
            Self::now_millis(),
            FLAG_STANDARD,
            key,
            value,
            File::sync_data,
        )?;
        if let Some(existing) = self.key_dir.get_mut(key) {
            *existing = ptr;
        } else {
            self.key_dir.insert(key.into(), ptr);
        }
        Ok(())
    }

    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Result<()> {
        self.ensure_writable()?;
        let key = key.as_ref();
        if !self.key_dir.contains_key(key) {
            return Ok(());
        }

        self.append_parts_with_sync(
            Self::now_millis(),
            FLAG_TOMBSTONE,
            key,
            &[],
            File::sync_data,
        )?;
        self.key_dir.remove(key);
        Ok(())
    }
}

#[cfg(target_os = "macos")]
fn preallocate(file: &File, current_len: u64, target_len: u64) -> u64 {
    use std::os::fd::AsRawFd;

    if target_len <= current_len {
        return current_len;
    }
    let Ok(add) = libc::off_t::try_from(target_len - current_len) else {
        return current_len;
    };
    let mut store = libc::fstore_t {
        fst_flags: libc::F_ALLOCATECONTIG,
        fst_posmode: libc::F_PEOFPOSMODE,
        fst_offset: 0,
        fst_length: add,
        fst_bytesalloc: 0,
    };
    // SAFETY: `file` is open and `store` is a valid initialized `fstore_t`.
    let mut rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &mut store) };
    if rc == -1 {
        store.fst_flags = libc::F_ALLOCATEALL;
        // SAFETY: `file` is open and `store` is a valid initialized `fstore_t`.
        rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &mut store) };
    }
    if rc == -1 {
        return current_len;
    }
    current_len.saturating_add(store.fst_bytesalloc.max(0) as u64)
}

#[cfg(target_os = "linux")]
fn preallocate(file: &File, current_len: u64, target_len: u64) -> u64 {
    use std::os::fd::AsRawFd;

    if target_len <= current_len {
        return current_len;
    }
    let Ok(offset) = libc::off_t::try_from(current_len) else {
        return current_len;
    };
    let Ok(len) = libc::off_t::try_from(target_len - current_len) else {
        return current_len;
    };
    // SAFETY: `file` is open and `FALLOC_FL_KEEP_SIZE` preserves logical file length.
    let rc = unsafe { libc::fallocate(file.as_raw_fd(), libc::FALLOC_FL_KEEP_SIZE, offset, len) };
    if rc == 0 { target_len } else { current_len }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn preallocate(_file: &File, current_len: u64, _target_len: u64) -> u64 {
    current_len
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
        db.flush().unwrap();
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

    #[test]
    fn buffered_writes_are_readable_before_flush_and_persisted_on_drop() {
        let dir = TempDir::new().unwrap();
        let mut db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
        db.set(b"k1", b"v1").unwrap();
        db.set(b"k2", b"v2").unwrap();
        db.set(b"k1", b"v1-updated").unwrap();
        db.delete(b"k2").unwrap();

        assert_eq!(db.flushed_offset, 0);
        assert!(db.write_offset > 0);
        assert_eq!(db.get(b"k1").unwrap().as_deref(), Some(&b"v1-updated"[..]));
        assert_eq!(db.get(b"k2").unwrap(), None);

        let mut buffer = Vec::new();
        assert_eq!(
            db.get_with_buffer(b"k1", &mut buffer).unwrap(),
            Some(&b"v1-updated"[..])
        );
        drop(db);

        let db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
        assert_eq!(db.get(b"k1").unwrap().as_deref(), Some(&b"v1-updated"[..]));
        assert_eq!(db.get(b"k2").unwrap(), None);
        assert!(db.read_map.is_some());
    }

    #[test]
    fn mmap_tracks_flushes_and_compaction() {
        let dir = TempDir::new().unwrap();
        let mut db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
        let payload = vec![b'a'; 1024];
        for i in 0u32..400 {
            db.set(i.to_le_bytes(), &payload).unwrap();
        }
        assert!(db.flushed_offset > 0);
        assert!(db.read_map.is_some());

        for i in 0u32..400 {
            assert_eq!(db.get(&i.to_le_bytes()).unwrap().as_deref(), Some(payload.as_slice()));
        }

        for i in 0u32..200 {
            db.delete(i.to_le_bytes()).unwrap();
        }
        db.compact().unwrap();
        assert_eq!(db.flushed_offset, db.write_offset);
        assert_eq!(
            db.read_map.as_ref().map(ReadMap::len),
            Some(db.flushed_offset)
        );
        for i in 0u32..200 {
            assert_eq!(db.get(&i.to_le_bytes()).unwrap(), None);
        }
        for i in 200u32..400 {
            assert_eq!(db.get(&i.to_le_bytes()).unwrap().as_deref(), Some(payload.as_slice()));
        }
    }
}
