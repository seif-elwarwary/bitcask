use super::{Bitcask, LOG_FILE_NAME, LogPointer, TEMP_LOG_FILE_NAME};
use crate::entry::Entry;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Result, Write};
use std::os::unix::fs::FileExt;

impl Bitcask {
    pub fn compact(&mut self) -> Result<()> {
        self.compact_with_sync(File::sync_all)
    }

    fn compact_with_sync(
        &mut self,
        sync_directory: impl FnOnce(&File) -> Result<()>,
    ) -> Result<()> {
        self.ensure_writable()?;
        let live_path = self.dir.join(LOG_FILE_NAME);
        let tmp_path = self.dir.join(TEMP_LOG_FILE_NAME);

        let tmp_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        let mut tmp_writer = BufWriter::new(tmp_file);

        let mut new_key_dir = HashMap::with_capacity(self.key_dir.len());
        let mut new_offset: u64 = 0;
        let mut buf = Vec::new();

        for (key, ptr) in &self.key_dir {
            buf.resize(ptr.len as usize, 0);
            self.reader.read_exact_at(&mut buf, ptr.offset)?;

            // Verify integrity before copying so bit-rot isn't propagated
            Entry::verify_header_and_crc(&buf)?;

            tmp_writer.write_all(&buf)?;

            new_key_dir.insert(
                key.clone(),
                LogPointer {
                    offset: new_offset,
                    len: ptr.len,
                },
            );
            new_offset += ptr.len as u64;
        }

        tmp_writer.flush()?;
        let tmp_file = tmp_writer.into_inner().map_err(|e| e.into_error())?;
        tmp_file.sync_all()?;
        let new_reader = File::open(&tmp_path)?;
        let directory = File::open(&self.dir)?;

        fs::rename(&tmp_path, &live_path)?;

        // The renamed file is now authoritative, even if the directory sync fails.
        self.writer = tmp_file;
        self.reader = new_reader;
        self.key_dir = new_key_dir;
        self.write_offset = new_offset;

        if let Err(e) = sync_directory(&directory) {
            self.writes_blocked = true;
            return Err(e);
        }

        Ok(())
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
