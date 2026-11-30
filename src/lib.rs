use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Error, ErrorKind, Read, Result, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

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

pub const HEADER_SIZE: usize = 21;
pub const FLAG_STANDARD: u8 = 0x00;
pub const FLAG_TOMBSTONE: u8 = 0x01;

pub struct Entry {
    pub timestamp: u64,
    pub flags: u8,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

impl Entry {
    fn verify_header_and_crc(buf: &[u8]) -> Result<(usize, usize, u8)> {
        if buf.len() < HEADER_SIZE {
            return Err(Error::new(
                ErrorKind::UnexpectedEof,
                "buffer shorter than 21-byte header",
            ));
        }

        let stored_crc = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        let computed_crc = crc32fast::hash(&buf[4..]);
        if stored_crc != computed_crc {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "CRC32 checksum mismatch",
            ));
        }

        let key_len = u32::from_le_bytes(buf[12..16].try_into().unwrap()) as usize;
        let val_len = u32::from_le_bytes(buf[16..20].try_into().unwrap()) as usize;
        let flags = buf[20];

        if flags != FLAG_STANDARD && flags != FLAG_TOMBSTONE {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("unknown entry flag: {flags:#x}"),
            ));
        }

        let expected_len = HEADER_SIZE
            .checked_add(key_len)
            .and_then(|n| n.checked_add(val_len))
            .ok_or_else(|| Error::new(ErrorKind::InvalidData, "record length overflow"))?;

        if buf.len() != expected_len {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "buffer length does not match header lengths",
            ));
        }

        Ok((key_len, val_len, flags))
    }

    pub fn decode_key_and_flags(buf: &[u8]) -> Result<(Vec<u8>, u8)> {
        let (key_len, _, flags) = Self::verify_header_and_crc(buf)?;
        let key = buf[HEADER_SIZE..HEADER_SIZE + key_len].to_vec();
        Ok((key, flags))
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let key_len = u32::try_from(self.key.len())
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "key exceeds u32::MAX"))?;
        let val_len = u32::try_from(self.value.len())
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "value exceeds u32::MAX"))?;

        let total_len = HEADER_SIZE
            .checked_add(self.key.len())
            .and_then(|n| n.checked_add(self.value.len()))
            .ok_or_else(|| Error::new(ErrorKind::InvalidData, "record length overflow"))?;

        u32::try_from(total_len)
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "encoded record exceeds u32::MAX"))?;

        let mut buf = Vec::with_capacity(total_len);

        buf.extend_from_slice(&[0u8; 4]);
        buf.extend_from_slice(&self.timestamp.to_le_bytes());
        buf.extend_from_slice(&key_len.to_le_bytes());
        buf.extend_from_slice(&val_len.to_le_bytes());
        buf.push(self.flags);
        buf.extend_from_slice(&self.key);
        buf.extend_from_slice(&self.value);

        let crc = crc32fast::hash(&buf[4..]);
        buf[0..4].copy_from_slice(&crc.to_le_bytes());

        Ok(buf)
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        let (key_len, val_len, flags) = Self::verify_header_and_crc(buf)?;
        let timestamp = u64::from_le_bytes(buf[4..12].try_into().unwrap());

        let key_end = HEADER_SIZE + key_len;
        let key = buf[HEADER_SIZE..key_end].to_vec();
        let value = buf[key_end..key_end + val_len].to_vec();

        Ok(Self {
            timestamp,
            flags,
            key,
            value,
        })
    }
}

impl Bitcask {
    pub fn open(dir: impl AsRef<Path>, sync_policy: SyncPolicy) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        // Clean up any leftover temp file from an interrupted compaction
        let tmp_path = dir.join("data.log.tmp");
        if let Err(e) = fs::remove_file(&tmp_path) {
            if e.kind() != ErrorKind::NotFound {
                return Err(e);
            }
        }

        let log_path = dir.join("data.log");
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&log_path)?;

        let file_len = file.metadata()?.len();
        let mut key_dir = HashMap::new();
        let mut last_valid_offset: u64 = 0;

        {
            let mut reader = BufReader::with_capacity(256 * 1024, &mut file);
            let mut header = [0u8; HEADER_SIZE];
            let mut frame = Vec::new();

            while last_valid_offset < file_len {
                match reader.read_exact(&mut header) {
                    Ok(()) => {}
                    Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
                    Err(e) => return Err(e),
                }

                let key_len = u32::from_le_bytes(header[12..16].try_into().unwrap()) as usize;
                let val_len = u32::from_le_bytes(header[16..20].try_into().unwrap()) as usize;

                let Some(total_len) = HEADER_SIZE
                    .checked_add(key_len)
                    .and_then(|n| n.checked_add(val_len))
                else {
                    break;
                };

                let Ok(record_len) = u32::try_from(total_len) else {
                    break;
                };

                let Some(next_offset) = last_valid_offset.checked_add(total_len as u64) else {
                    break;
                };

                if next_offset > file_len {
                    break;
                }

                frame.resize(total_len, 0);
                frame[..HEADER_SIZE].copy_from_slice(&header);
                match reader.read_exact(&mut frame[HEADER_SIZE..]) {
                    Ok(()) => {}
                    Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
                    Err(e) => return Err(e),
                }

                let Ok((key, flags)) = Entry::decode_key_and_flags(&frame) else {
                    break;
                };

                if flags == FLAG_TOMBSTONE {
                    key_dir.remove(&key);
                } else {
                    key_dir.insert(
                        key,
                        LogPointer {
                            offset: last_valid_offset,
                            len: record_len,
                        },
                    );
                }

                last_valid_offset = next_offset;
            }
        }

        if last_valid_offset < file_len {
            file.set_len(last_valid_offset)?;
            file.sync_all()?;
        }

        file.seek(SeekFrom::Start(last_valid_offset))?;
        let reader = File::open(&log_path)?;

        Ok(Self {
            dir,
            writer: file,
            reader,
            write_offset: last_valid_offset,
            key_dir,
            sync_policy,
        })
    }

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

    pub fn compact(&mut self) -> Result<()> {
        let live_path = self.dir.join("data.log");
        let tmp_path = self.dir.join("data.log.tmp");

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
