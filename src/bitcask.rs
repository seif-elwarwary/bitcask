mod compaction;
mod recovery;

use crate::entry::{Entry, FLAG_STANDARD, FLAG_TOMBSTONE};
use std::collections::HashMap;
use std::fs::File;
use std::io::{Result, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

const LOG_FILE_NAME: &str = "data.log";
const TEMP_LOG_FILE_NAME: &str = "data.log.tmp";

pub enum SyncPolicy {
    Always,
    None,
}

pub struct LogPointer {
    offset: u64,
    len: u32,
}

pub struct Bitcask {
    key_dir: HashMap<Vec<u8>, LogPointer>,
    sync_policy: SyncPolicy,
    write_offset: u64,
    writer: File,
    reader: File,
    dir: PathBuf,
}

impl Bitcask {
    fn append_entry(&mut self, entry: &Entry) -> Result<LogPointer> {
        let data = entry.encode()?;
        let len = data.len() as u32; // Safe: validated in Entry::encode()
        let offset = self.write_offset;

        if let Err(e) = self.writer.write_all(&data) {
            let _ = self.writer.set_len(self.write_offset);
            let _ = self.writer.seek(SeekFrom::Start(self.write_offset));
            return Err(e);
        }

        if matches!(self.sync_policy, SyncPolicy::Always) {
            self.writer.sync_data()?;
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
