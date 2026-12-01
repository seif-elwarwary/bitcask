use super::{Bitcask, LOG_FILE_NAME, LogPointer, SyncPolicy, TEMP_LOG_FILE_NAME};
use crate::entry::{Entry, FLAG_TOMBSTONE, HEADER_SIZE};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, ErrorKind, Read, Result, Seek, SeekFrom};
use std::path::Path;

impl Bitcask {
    pub fn open(dir: impl AsRef<Path>, sync_policy: SyncPolicy) -> Result<Self> {
        Self::open_with_reader(dir.as_ref(), sync_policy, |_| Ok(()))
    }

    /// Opens the database with `F_NOCACHE` enabled for log replay and point reads.
    #[cfg(target_os = "macos")]
    pub fn open_uncached(dir: impl AsRef<Path>, sync_policy: SyncPolicy) -> Result<Self> {
        use std::os::fd::AsRawFd;

        Self::open_with_reader(dir.as_ref(), sync_policy, |reader| {
            // SAFETY: The descriptor is live and F_NOCACHE expects an integer argument.
            if unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_NOCACHE, 1 as libc::c_int) } == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        })
    }

    fn open_with_reader(
        dir: &Path,
        sync_policy: SyncPolicy,
        configure_reader: impl FnOnce(&File) -> Result<()>,
    ) -> Result<Self> {
        fs::create_dir_all(dir)?;

        // Clean up any leftover temp file from an interrupted compaction
        let tmp_path = dir.join(TEMP_LOG_FILE_NAME);
        match fs::remove_file(&tmp_path) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => {}
        }

        let log_path = dir.join(LOG_FILE_NAME);
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&log_path)?;
        let reader = File::open(&log_path)?;
        configure_reader(&reader)?;

        let file_len = file.metadata()?.len();
        let mut key_dir = HashMap::new();
        let mut last_valid_offset: u64 = 0;

        {
            let mut reader = BufReader::with_capacity(256 * 1024, &reader);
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

        Ok(Self {
            dir: dir.to_path_buf(),
            writer: file,
            reader,
            write_offset: last_valid_offset,
            key_dir,
            sync_policy,
        })
    }
}
