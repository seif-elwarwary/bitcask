mod compaction;
mod recovery;

use crate::entry::{Entry, FLAG_STANDARD, FLAG_TOMBSTONE};
use std::collections::HashMap;
use std::fs::File;
use std::io::{Error, Result, Write};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

const LOG_FILE_NAME: &str = "data.log";
const TEMP_LOG_FILE_NAME: &str = "data.log.tmp";

pub enum SyncPolicy {
    Always,
    None,
}

/// A record location in the store's single log file.
pub struct LogPointer {
    offset: u64,
    len: u32,
}

/// A single-owner store backed by an append-only log.
///
/// An append I/O error can leave a complete record on disk. After an append
/// I/O error or a compaction directory-sync error, reopen before mutating the
/// store. Replay determines which records survived.
pub struct Bitcask {
    key_dir: HashMap<Vec<u8>, LogPointer>,
    sync_policy: SyncPolicy,
    writes_blocked: bool,
    write_offset: u64,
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
        let data = entry.encode()?;
        let len = data.len() as u32; // Safe: validated in Entry::encode()
        let offset = self.write_offset;

        let result = self
            .writer
            .write_all(&data)
            .and_then(|()| match self.sync_policy {
                SyncPolicy::Always => sync_data(&self.writer),
                SyncPolicy::None => Ok(()),
            });
        if let Err(e) = result {
            self.writes_blocked = true;
            return Err(e);
        }

        self.write_offset += len as u64;
        Ok(LogPointer { offset, len })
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
        self.reader.read_exact_at(&mut buf, ptr.offset)?;

        let entry = Entry::decode(&buf)?;
        if entry.flags == FLAG_TOMBSTONE {
            return Ok(None);
        }
        Ok(Some(entry.value))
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
    use tempfile::TempDir;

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
