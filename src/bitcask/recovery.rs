use super::{Bitcask, KeyDir, LOG_FILE_NAME, LogPointer, SyncPolicy, TEMP_LOG_FILE_NAME};
use crate::entry::{Entry, FLAG_STANDARD, FLAG_TOMBSTONE, HEADER_SIZE};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Error, ErrorKind, Read, Result, Seek, SeekFrom};
use std::os::unix::fs::FileExt;
use std::path::Path;

const REPLAY_BUFFER_SIZE: usize = 256 * 1024;

impl Bitcask {
    pub fn open(dir: impl AsRef<Path>, sync_policy: SyncPolicy) -> Result<Self> {
        Self::open_inner(dir.as_ref(), sync_policy, true, |_| Ok(()), sync_directory)
    }

    /// Opens the database with `F_NOCACHE` enabled for log replay and point reads.
    #[cfg(target_os = "macos")]
    pub fn open_uncached(dir: impl AsRef<Path>, sync_policy: SyncPolicy) -> Result<Self> {
        use std::os::fd::AsRawFd;

        Self::open_inner(
            dir.as_ref(),
            sync_policy,
            false,
            |reader| {
                // SAFETY: The descriptor is live and F_NOCACHE expects an integer argument.
                if unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_NOCACHE, 1 as libc::c_int) }
                    == -1
                {
                    return Err(Error::last_os_error());
                }
                Ok(())
            },
            sync_directory,
        )
    }

    fn open_inner(
        dir: &Path,
        sync_policy: SyncPolicy,
        use_mmap: bool,
        configure_reader: impl FnOnce(&File) -> Result<()>,
        sync_directory: impl Fn(&Path) -> Result<()>,
    ) -> Result<Self> {
        let dir = if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        };
        create_database_dir(dir, &sync_directory)?;

        // Clean up any leftover temp file from an interrupted compaction
        let tmp_path = dir.join(TEMP_LOG_FILE_NAME);
        match fs::remove_file(&tmp_path) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => {}
        }

        let log_path = dir.join(LOG_FILE_NAME);
        let mut options = OpenOptions::new();
        options.read(true).write(true);
        let (mut file, created) = match options.open(&log_path) {
            Ok(file) => (file, false),
            Err(e) if e.kind() == ErrorKind::NotFound => {
                (options.create_new(true).open(&log_path)?, true)
            }
            Err(e) => return Err(e),
        };
        if created {
            file.sync_all()?;
        }
        // A durable reopen also covers an earlier failure to sync a creation or rename.
        if created || matches!(sync_policy, SyncPolicy::Always) {
            sync_directory(dir)?;
        }

        let reader = File::open(&log_path)?;
        configure_reader(&reader)?;

        let file_len = file.metadata()?.len();
        let mut key_dir = KeyDir::default();
        let mut last_valid_offset: u64 = 0;

        {
            let mut reader = BufReader::with_capacity(REPLAY_BUFFER_SIZE, &reader);
            let mut split_header = [0u8; HEADER_SIZE];
            let mut frame = Vec::new();

            while last_valid_offset < file_len {
                let buffered = match reader.fill_buf() {
                    Ok(bytes) => bytes,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                };
                let (header, buffered) = if let Some(header) = buffered.first_chunk::<HEADER_SIZE>()
                {
                    (header, buffered)
                } else {
                    match reader.read_exact(&mut split_header) {
                        Ok(()) => (&split_header, &[][..]),
                        Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
                        Err(e) => return Err(e),
                    }
                };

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

                let ptr = LogPointer {
                    offset: last_valid_offset,
                    len: record_len,
                };

                if let Some(bytes) = buffered.get(..total_len) {
                    let Ok((key, flags)) = Entry::decode_key_slice_and_flags(bytes) else {
                        break;
                    };
                    apply_replay_update(&mut key_dir, key, flags, ptr);
                    reader.consume(total_len);
                } else {
                    let header = *header;
                    // A split header was already consumed by read_exact.
                    if !buffered.is_empty() {
                        reader.consume(HEADER_SIZE);
                    }
                    if total_len <= REPLAY_BUFFER_SIZE {
                        frame.resize(total_len, 0);
                        frame[..HEADER_SIZE].copy_from_slice(&header);
                        match reader.read_exact(&mut frame[HEADER_SIZE..]) {
                            Ok(()) => {}
                            Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
                            Err(e) => return Err(e),
                        }
                        let Ok((key, flags)) = Entry::decode_key_slice_and_flags(&frame) else {
                            break;
                        };
                        apply_replay_update(&mut key_dir, key, flags, ptr);
                    } else {
                        let Some((key, flags)) = read_large_record_key(
                            &mut reader,
                            &header,
                            key_len,
                            total_len - HEADER_SIZE,
                            last_valid_offset + HEADER_SIZE as u64,
                        )?
                        else {
                            break;
                        };
                        if flags == FLAG_TOMBSTONE {
                            key_dir.remove(key.as_slice());
                        } else {
                            key_dir.insert(key.into_boxed_slice(), ptr);
                        }
                    }
                }

                last_valid_offset = next_offset;
            }
        }

        if last_valid_offset < file_len {
            file.set_len(last_valid_offset)?;
            file.sync_all()?;
        }

        file.seek(SeekFrom::Start(last_valid_offset))?;

        let mut db = Self {
            dir: dir.to_path_buf(),
            writer: file,
            reader,
            write_offset: last_valid_offset,
            flushed_offset: last_valid_offset,
            preallocated_offset: last_valid_offset,
            write_buffer: Vec::new(),
            key_dir,
            sync_policy,
            writes_blocked: false,
            use_mmap,
            read_map: None,
        };
        db.refresh_read_map();
        Ok(db)
    }
}

fn apply_replay_update(key_dir: &mut KeyDir, key: &[u8], flags: u8, ptr: LogPointer) {
    if flags == FLAG_TOMBSTONE {
        key_dir.remove(key);
    } else if let Some(existing) = key_dir.get_mut(key) {
        *existing = ptr;
    } else {
        key_dir.insert(key.into(), ptr);
    }
}

fn sync_directory(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()
}

fn create_database_dir(dir: &Path, sync_directory: &impl Fn(&Path) -> Result<()>) -> Result<()> {
    let missing = match fs::metadata(dir) {
        Ok(metadata) if metadata.is_dir() => return Ok(()),
        Ok(_) => return Err(ErrorKind::NotADirectory.into()),
        Err(e) if e.kind() == ErrorKind::NotFound => e,
        Err(e) => return Err(e),
    };
    let Some(parent) = dir.parent() else {
        return Err(missing);
    };
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    if parent == dir {
        return Err(missing);
    }
    create_database_dir(parent, sync_directory)?;
    match fs::create_dir(dir) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::AlreadyExists && dir.is_dir() => {
            return sync_directory(parent);
        }
        Err(e) => return Err(e),
    }
    if let Err(e) = sync_directory(parent) {
        let _ = fs::remove_dir(dir);
        return Err(e);
    }
    Ok(())
}

fn read_large_record_key(
    reader: &mut BufReader<&File>,
    header: &[u8; HEADER_SIZE],
    key_len: usize,
    mut payload_len: usize,
    key_offset: u64,
) -> Result<Option<(Vec<u8>, u8)>> {
    let flags = header[20];
    if !matches!(flags, FLAG_STANDARD | FLAG_TOMBSTONE) {
        return Ok(None);
    }

    // Validate untrusted lengths by hashing in chunks before allocating the key.
    let mut crc = crc32fast::Hasher::new();
    crc.update(&header[4..]);
    while payload_len > 0 {
        let bytes = match reader.fill_buf() {
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            result => result?,
        };
        if bytes.is_empty() {
            return Ok(None);
        }
        let len = bytes.len().min(payload_len);
        crc.update(&bytes[..len]);
        reader.consume(len);
        payload_len -= len;
    }
    let expected_crc = u32::from_le_bytes(header[..4].try_into().unwrap());
    if crc.finalize() != expected_crc {
        return Ok(None);
    }

    let mut key = Vec::new();
    key.try_reserve_exact(key_len).map_err(Error::other)?;
    key.resize(key_len, 0);
    reader.get_ref().read_exact_at(&mut key, key_offset)?;
    Ok(Some((key, flags)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use tempfile::TempDir;

    #[test]
    fn replays_split_headers_and_payloads_and_truncates_a_corrupt_split_record() {
        for bytes_left in [1, HEADER_SIZE + 1] {
            let dir = TempDir::new().unwrap();
            let mut db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
            let boundary = REPLAY_BUFFER_SIZE - bytes_left;
            db.set(
                b"first".to_vec(),
                vec![1; boundary - HEADER_SIZE - b"first".len()],
            )
            .unwrap();
            db.set(b"split".to_vec(), b"value".to_vec()).unwrap();
            db.set(b"last".to_vec(), b"value".to_vec()).unwrap();
            drop(db);

            let db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
            assert_eq!(db.get(b"split").unwrap().as_deref(), Some(&b"value"[..]));
            assert_eq!(db.get(b"last").unwrap().as_deref(), Some(&b"value"[..]));
            drop(db);

            let path = dir.path().join(LOG_FILE_NAME);
            let file = OpenOptions::new().write(true).open(&path).unwrap();
            let last_byte = boundary + HEADER_SIZE + b"split".len() + b"value".len() - 1;
            file.write_all_at(b"x", last_byte as u64).unwrap();
            drop(file);
            let db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
            assert!(db.get(b"first").unwrap().is_some());
            assert_eq!(db.get(b"split").unwrap(), None);
            assert_eq!(db.get(b"last").unwrap(), None);
            assert_eq!(fs::metadata(&path).unwrap().len(), boundary as u64);
        }
    }

    #[test]
    fn open_syncs_each_new_directory_link_and_the_log_entry() {
        let root = TempDir::new().unwrap();
        let parent = root.path().join("parent");
        let db_dir = parent.join("database");
        let expected = [
            (root.path(), parent.as_path()),
            (parent.as_path(), db_dir.as_path()),
            (db_dir.as_path(), &db_dir.join(LOG_FILE_NAME)),
        ];
        let synced = RefCell::new(Vec::new());

        Bitcask::open_inner(
            &db_dir,
            SyncPolicy::None,
            true,
            |_| Ok(()),
            |path| {
                let mut synced = synced.borrow_mut();
                let (directory, new_entry) = expected[synced.len()];
                assert_eq!(path, directory);
                assert!(new_entry.exists());
                synced.push(path.to_path_buf());
                sync_directory(path)
            },
        )
        .unwrap();

        assert_eq!(synced.into_inner(), expected.map(|(path, _)| path));
    }

    #[test]
    fn durable_reopen_retries_the_log_entry_sync_after_a_creation_error() {
        let dir = TempDir::new().unwrap();
        let result = Bitcask::open_inner(
            dir.path(),
            SyncPolicy::Always,
            true,
            |_| Ok(()),
            |path| {
                assert!(path.join(LOG_FILE_NAME).is_file());
                Err(Error::other("injected directory sync failure"))
            },
        );
        assert_eq!(
            result.err().unwrap().to_string(),
            "injected directory sync failure"
        );

        let synced = RefCell::new(Vec::new());
        let mut db = Bitcask::open_inner(
            dir.path(),
            SyncPolicy::Always,
            true,
            |_| Ok(()),
            |path| {
                synced.borrow_mut().push(path.to_path_buf());
                sync_directory(path)
            },
        )
        .unwrap();
        assert_eq!(synced.into_inner(), [dir.path()]);
        db.set(b"key".to_vec(), b"value".to_vec()).unwrap();
    }
}
