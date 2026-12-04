use super::{Bitcask, LOG_FILE_NAME, TEMP_LOG_FILE_NAME};
use crate::entry::Entry;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Result, Write};
use std::os::unix::fs::FileExt;
use std::time::{Duration, Instant};

const COPY_BUFFER_SIZE: usize = 256 * 1024;

/// Elapsed time for each measured phase of a successful compaction.
#[derive(Debug)]
pub struct CompactionStats {
    /// Sorting, reading, verifying, and writing the live records.
    pub copy: Duration,
    /// Syncing the replacement log before the rename.
    pub file_sync: Duration,
    /// Syncing the directory after the rename.
    pub directory_sync: Duration,
}

impl Bitcask {
    pub fn compact(&mut self) -> Result<()> {
        self.compact_with_stats().map(|_| ())
    }

    /// Compacts the log and returns phase timings.
    pub fn compact_with_stats(&mut self) -> Result<CompactionStats> {
        self.compact_with_sync(File::sync_all)
    }

    fn compact_with_sync(
        &mut self,
        sync_directory: impl FnOnce(&File) -> Result<()>,
    ) -> Result<CompactionStats> {
        self.ensure_writable()?;
        self.flush()?;
        let live_path = self.dir.join(LOG_FILE_NAME);
        let tmp_path = self.dir.join(TEMP_LOG_FILE_NAME);

        let tmp_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        let mut tmp_writer = BufWriter::with_capacity(COPY_BUFFER_SIZE, tmp_file);

        let copy_start = Instant::now();
        let mut records: Vec<_> = self.key_dir.values_mut().collect();
        records.sort_unstable_by_key(|ptr| ptr.offset);
        let mut remaining = records.as_slice();
        let mut buf = Vec::new();

        while let Some((first, rest)) = remaining.split_first() {
            let mut len = first.len as usize;
            let mut count = 1;
            for ptr in rest {
                if ptr.offset - first.offset != len as u64
                    || len as u64 + u64::from(ptr.len) > COPY_BUFFER_SIZE as u64
                {
                    break;
                }
                len += ptr.len as usize;
                count += 1;
            }

            buf.resize(len, 0);
            self.reader.read_exact_at(&mut buf, first.offset)?;
            let mut start = 0;
            for ptr in &remaining[..count] {
                let end = start + ptr.len as usize;
                Entry::verify_header_and_crc(&buf[start..end])?;
                start = end;
            }
            tmp_writer.write_all(&buf)?;
            remaining = &remaining[count..];
        }

        let tmp_file = tmp_writer.into_inner().map_err(|e| e.into_error())?;
        let copy = copy_start.elapsed();
        let file_sync_start = Instant::now();
        tmp_file.sync_all()?;
        let file_sync = file_sync_start.elapsed();
        let new_reader = File::open(&tmp_path)?;
        let directory = File::open(&self.dir)?;

        fs::rename(&tmp_path, &live_path)?;

        // The renamed file is now authoritative, even if the directory sync fails.
        self.writer = tmp_file;
        self.reader = new_reader;
        let mut new_offset = 0;
        for ptr in records {
            ptr.offset = new_offset;
            new_offset += u64::from(ptr.len);
        }
        self.write_offset = new_offset;
        self.flushed_offset = new_offset;
        self.preallocated_offset = new_offset;
        self.refresh_read_map();

        let directory_sync_start = Instant::now();
        if let Err(e) = sync_directory(&directory) {
            self.writes_blocked = true;
            return Err(e);
        }

        Ok(CompactionStats {
            copy,
            file_sync,
            directory_sync: directory_sync_start.elapsed(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bitcask::SyncPolicy;
    use std::io::Error;
    use std::os::unix::fs::MetadataExt;
    use tempfile::TempDir;

    #[test]
    fn compaction_copies_live_records_in_log_order() {
        let dir = TempDir::new().unwrap();
        let mut db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
        let path = dir.path().join(LOG_FILE_NAME);
        db.set(b"b".to_vec(), b"live".to_vec()).unwrap();
        let first_end = db.write_offset as usize;
        db.set(b"a".to_vec(), b"stale".to_vec()).unwrap();
        let skipped_end = db.write_offset as usize;
        db.set(b"c".to_vec(), b"live".to_vec()).unwrap();
        db.set(b"a".to_vec(), b"live".to_vec()).unwrap();
        db.flush().unwrap();
        let original = fs::read(&path).unwrap();

        db.compact().unwrap();
        assert_eq!(
            fs::read(path).unwrap(),
            [&original[..first_end], &original[skipped_end..]].concat()
        );
        for key in [b"a", b"b", b"c"] {
            assert_eq!(db.get(key).unwrap().as_deref(), Some(&b"live"[..]));
        }
    }

    #[test]
    fn failed_compaction_directory_sync_keeps_handles_on_the_new_log_and_blocks_writes() {
        let dir = TempDir::new().unwrap();
        let mut db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
        db.set(b"keep".to_vec(), b"original".to_vec()).unwrap();
        db.set(b"keep".to_vec(), b"live".to_vec()).unwrap();
        let path = dir.path().join(LOG_FILE_NAME);
        let old_log = fs::metadata(&path).unwrap();

        let err = db
            .compact_with_sync(|directory| {
                assert!(directory.metadata().unwrap().is_dir());
                assert_ne!(fs::metadata(&path).unwrap().ino(), old_log.ino());
                Err(Error::other("injected directory sync failure"))
            })
            .unwrap_err();
        assert_eq!(err.to_string(), "injected directory sync failure");
        let new_log = fs::metadata(&path).unwrap();
        assert!(new_log.len() < old_log.len());
        assert_eq!(db.writer.metadata().unwrap().ino(), new_log.ino());
        assert_eq!(db.reader.metadata().unwrap().ino(), new_log.ino());
        assert_eq!(db.get(b"keep").unwrap().as_deref(), Some(&b"live"[..]));
        assert!(db.set(b"later".to_vec(), b"blocked".to_vec()).is_err());
        assert!(db.delete(b"keep".to_vec()).is_err());
        assert!(db.compact().is_err());
        assert_eq!(fs::metadata(&path).unwrap().len(), new_log.len());
        drop(db);

        let mut db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
        db.set(b"later".to_vec(), b"fresh".to_vec()).unwrap();
        drop(db);
        let db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
        assert_eq!(db.get(b"keep").unwrap().as_deref(), Some(&b"live"[..]));
        assert_eq!(db.get(b"later").unwrap().as_deref(), Some(&b"fresh"[..]));
    }
}
