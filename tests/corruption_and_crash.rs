use bitcask_lab::{
    Bitcask, Entry, FLAG_STANDARD, FLAG_TOMBSTONE, HEADER_SIZE, SyncPolicy, WriteOp,
};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::Path;
use tempfile::TempDir;

fn record(key: &[u8], value: &[u8], flags: u8) -> Vec<u8> {
    Entry {
        timestamp: 12_345,
        flags,
        key: key.to_vec(),
        value: value.to_vec(),
    }
    .encode()
    .unwrap()
}

fn seed_three_records(dir: &Path) -> u64 {
    let mut db = Bitcask::open(dir, SyncPolicy::Always).unwrap();
    db.set(b"k1".to_vec(), b"value-one".to_vec()).unwrap();
    db.set(b"k2".to_vec(), b"value-two".to_vec()).unwrap();
    let boundary = fs::metadata(dir.join("data.log")).unwrap().len();
    db.set(b"k3".to_vec(), b"value-three-payload".to_vec())
        .unwrap();
    boundary
}

fn assert_tail_repaired(dir: &Path, boundary: u64) -> Bitcask {
    let db = Bitcask::open(dir, SyncPolicy::Always).unwrap();
    assert_eq!(db.get(b"k1").unwrap().as_deref(), Some(&b"value-one"[..]));
    assert_eq!(db.get(b"k2").unwrap().as_deref(), Some(&b"value-two"[..]));
    assert_eq!(db.get(b"k3").unwrap(), None);
    assert_eq!(fs::metadata(dir.join("data.log")).unwrap().len(), boundary);
    db
}

#[test]
fn recovers_from_mid_header_truncation_and_accepts_new_writes() {
    let dir = TempDir::new().unwrap();
    let boundary = seed_three_records(dir.path());
    OpenOptions::new()
        .write(true)
        .open(dir.path().join("data.log"))
        .unwrap()
        .set_len(boundary + 10)
        .unwrap();

    let mut db = assert_tail_repaired(dir.path(), boundary);
    db.set(b"k4".to_vec(), b"fresh".to_vec()).unwrap();
    drop(db);

    let db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
    assert_eq!(db.get(b"k4").unwrap().as_deref(), Some(&b"fresh"[..]));
}

#[test]
fn recovers_from_mid_payload_truncation() {
    let dir = TempDir::new().unwrap();
    let boundary = seed_three_records(dir.path());
    let log = OpenOptions::new()
        .write(true)
        .open(dir.path().join("data.log"))
        .unwrap();
    log.set_len(log.metadata().unwrap().len() - 5).unwrap();

    assert_tail_repaired(dir.path(), boundary);
}

#[test]
fn recovers_from_a_single_bit_flip_anywhere_in_the_tail_record() {
    let dir = TempDir::new().unwrap();
    let boundary = seed_three_records(dir.path());
    let path = dir.path().join("data.log");
    let mut bytes = fs::read(&path).unwrap();

    for offset in boundary as usize..bytes.len() {
        for bit in 0..8 {
            bytes[offset] ^= 1 << bit;
            fs::write(&path, &bytes).unwrap();
            let db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
            assert_eq!(db.get(b"k3").unwrap(), None, "byte {offset}, bit {bit}");
            assert_eq!(db.get(b"k1").unwrap().as_deref(), Some(&b"value-one"[..]));
            assert_eq!(db.get(b"k2").unwrap().as_deref(), Some(&b"value-two"[..]));
            assert_eq!(fs::metadata(&path).unwrap().len(), boundary);
            bytes[offset] ^= 1 << bit;
        }
    }
}

#[test]
fn rejects_huge_corrupt_lengths_before_allocating() {
    let dir = TempDir::new().unwrap();
    let boundary = seed_three_records(dir.path());
    let path = dir.path().join("data.log");
    let mut bytes = fs::read(&path).unwrap();
    bytes.truncate(boundary as usize);
    let mut bad_header = [0; HEADER_SIZE];
    bad_header[12..20].fill(0xff);
    bytes.extend_from_slice(&bad_header);
    fs::write(&path, bytes).unwrap();

    assert_tail_repaired(dir.path(), boundary);
}

#[test]
fn streams_corrupt_record_within_file_bounds_and_truncates_it() {
    let dir = TempDir::new().unwrap();
    let boundary = seed_three_records(dir.path());
    let path = dir.path().join("data.log");
    let mut log = OpenOptions::new().append(true).open(&path).unwrap();
    let claimed_key_len = 4 * 1024 * 1024u32;
    let mut header = [0; HEADER_SIZE];
    header[12..16].copy_from_slice(&claimed_key_len.to_le_bytes());
    log.set_len(boundary).unwrap();
    log.write_all(&header).unwrap();
    // The claimed frame fits in the sparse log and must reach CRC validation.
    log.set_len(boundary + HEADER_SIZE as u64 + u64::from(claimed_key_len))
        .unwrap();
    drop(log);

    assert_tail_repaired(dir.path(), boundary);
}

#[test]
fn replays_large_keys_values_and_tombstones_without_skipping_following_records() {
    let dir = TempDir::new().unwrap();
    let key = vec![b'k'; 300 * 1024];
    let value = vec![b'v'; 600 * 1024];
    let mut db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
    db.set(key.clone(), value.clone()).unwrap();
    db.set(b"next".to_vec(), b"present".to_vec()).unwrap();
    drop(db);

    let mut db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
    assert_eq!(db.get(&key).unwrap(), Some(value));
    assert_eq!(db.get(b"next").unwrap().as_deref(), Some(&b"present"[..]));
    db.delete(key.clone()).unwrap();
    db.set(b"last".to_vec(), b"present".to_vec()).unwrap();
    drop(db);

    let db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
    assert_eq!(db.get(&key).unwrap(), None);
    assert_eq!(db.get(b"last").unwrap().as_deref(), Some(&b"present"[..]));
}

#[test]
fn rejects_unknown_flags_even_with_a_valid_crc() {
    let bytes = record(b"k", b"v", 0xff);
    assert_eq!(
        Entry::decode(&bytes).err().unwrap().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(
        Entry::decode_key_and_flags(&bytes).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    let dir = TempDir::new().unwrap();
    let boundary = seed_three_records(dir.path());
    let path = dir.path().join("data.log");
    let mut log = fs::read(&path).unwrap();
    log.truncate(boundary as usize);
    log.extend(bytes);
    fs::write(path, log).unwrap();
    assert_tail_repaired(dir.path(), boundary);
}

#[test]
fn replay_applies_overwrites_and_deletes_only_at_complete_record_boundaries() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.log");
    let original = record(b"key", b"original", FLAG_STANDARD);
    let overwrite = record(b"key", b"new", FLAG_STANDARD);
    let tombstone = record(b"key", b"", FLAG_TOMBSTONE);

    for (last, complete_value) in [(&overwrite, Some(&b"new"[..])), (&tombstone, None)] {
        // Each prefix is the log image left if the write stops at that byte.
        for end in 0..=last.len() {
            fs::write(&path, [&original[..], &last[..end]].concat()).unwrap();
            let db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
            let (value, len) = if end == last.len() {
                (complete_value, original.len() + last.len())
            } else {
                (Some(&b"original"[..]), original.len())
            };
            assert_eq!(
                db.get(b"key").unwrap().as_deref(),
                value,
                "tail length {end}"
            );
            assert_eq!(fs::metadata(&path).unwrap().len(), len as u64);
        }
    }
}

#[test]
fn interrupted_write_batch_replays_only_its_valid_prefix() {
    let dir = TempDir::new().unwrap();
    let mut db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
    db.set(b"existing".to_vec(), b"value".to_vec()).unwrap();
    db.write_batch([
        WriteOp::Set {
            key: b"first".to_vec(),
            value: b"a".to_vec(),
        },
        WriteOp::Delete {
            key: b"existing".to_vec(),
        },
        WriteOp::Set {
            key: b"last".to_vec(),
            value: b"b".to_vec(),
        },
    ])
    .unwrap();
    assert_eq!(db.get(b"existing").unwrap(), None);
    assert_eq!(db.get(b"last").unwrap().as_deref(), Some(&b"b"[..]));
    drop(db);

    let log = OpenOptions::new()
        .write(true)
        .open(dir.path().join("data.log"))
        .unwrap();
    let valid_prefix = log.metadata().unwrap().len() - (HEADER_SIZE + b"last".len() + 1) as u64;
    log.set_len(valid_prefix + HEADER_SIZE as u64).unwrap();
    drop(log);

    let db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
    assert_eq!(db.get(b"existing").unwrap(), None);
    assert_eq!(db.get(b"first").unwrap().as_deref(), Some(&b"a"[..]));
    assert_eq!(db.get(b"last").unwrap(), None);
    assert_eq!(
        fs::metadata(dir.path().join("data.log")).unwrap().len(),
        valid_prefix
    );
}

#[test]
fn recovery_before_compaction_rename_keeps_the_authoritative_log() {
    let dir = TempDir::new().unwrap();
    seed_three_records(dir.path());
    let tmp_path = dir.path().join("data.log.tmp");

    for staged in [
        b"partial compaction".to_vec(),
        record(b"tmp-only", b"staged", FLAG_STANDARD),
    ] {
        fs::write(&tmp_path, staged).unwrap();
        let db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
        assert!(!tmp_path.exists());
        assert_eq!(db.get(b"tmp-only").unwrap(), None);
        assert_eq!(
            db.get(b"k3").unwrap().as_deref(),
            Some(&b"value-three-payload"[..])
        );
    }
}

#[test]
fn compacted_log_survives_reopen_and_accepts_new_writes() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.log");
    let mut db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
    for i in 0..100 {
        db.set(b"hot-key".to_vec(), format!("v{i}").into_bytes())
            .unwrap();
    }
    db.set(b"deleted-key".to_vec(), b"bye".to_vec()).unwrap();
    db.delete(b"deleted-key".to_vec()).unwrap();

    let before = fs::metadata(&path).unwrap().len();
    db.compact().unwrap();
    let after = fs::metadata(&path).unwrap().len();
    assert!(after < before);
    assert_eq!(
        after,
        (HEADER_SIZE + b"hot-key".len() + b"v99".len()) as u64
    );
    assert!(!dir.path().join("data.log.tmp").exists());
    assert_eq!(db.get(b"hot-key").unwrap().as_deref(), Some(&b"v99"[..]));
    assert_eq!(db.get(b"deleted-key").unwrap(), None);
    db.set(b"after-rename".to_vec(), b"fresh".to_vec()).unwrap();
    drop(db);

    let db = Bitcask::open(dir.path(), SyncPolicy::Always).unwrap();
    assert_eq!(db.get(b"hot-key").unwrap().as_deref(), Some(&b"v99"[..]));
    assert_eq!(db.get(b"deleted-key").unwrap(), None);
    assert_eq!(
        db.get(b"after-rename").unwrap().as_deref(),
        Some(&b"fresh"[..])
    );
}
