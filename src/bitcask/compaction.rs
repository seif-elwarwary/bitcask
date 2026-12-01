use super::{Bitcask, LOG_FILE_NAME, LogPointer, TEMP_LOG_FILE_NAME};
use crate::entry::Entry;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Result, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;

impl Bitcask {
    pub fn compact(&mut self) -> Result<()> {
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
        drop(tmp_file);

        fs::rename(&tmp_path, &live_path)?;
        File::open(&self.dir)?.sync_all()?;

        let mut new_writer = OpenOptions::new().read(true).write(true).open(&live_path)?;
        new_writer.seek(SeekFrom::End(0))?;

        self.writer = new_writer;
        self.reader = File::open(&live_path)?;
        self.key_dir = new_key_dir;
        self.write_offset = new_offset;

        Ok(())
    }
}
