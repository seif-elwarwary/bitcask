use bitcask_lab::{Bitcask, HEADER_SIZE, SyncPolicy, WriteOp};
use hdrhistogram::Histogram;
use redb::{ReadableDatabase, ReadableTable};
use std::fs;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::fs::File;
use std::path::Path;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const KEY_SIZE: usize = 16;
const VALUE_SIZE: usize = 256;
const SYNC_WRITES: usize = 500;
const BATCH_SYNC_WRITES: usize = 512;
const BUFFERED_WRITES: usize = 50_000;
const POINT_READS: usize = 50_000;
const COLD_READS: usize = 2_000;
const COMPACT_KEYS: usize = 50_000;
const COMPACT_ROUNDS: usize = 8;
const COMPACT_DELETE_EVERY: usize = 4;
const RECOVERY_SIZES: [usize; 3] = [10_000, 100_000, 500_000];
const RECOVERY_RUNS: usize = 3;
const MIB: f64 = 1024.0 * 1024.0;

type Pair = ([u8; KEY_SIZE], [u8; VALUE_SIZE]);
const REDB_TABLE: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("kv");

struct BenchResult {
    name: &'static str,
    ops: usize,
    elapsed: Duration,
    hist: Histogram<u64>,
    disk_bytes: Option<u64>,
}

fn dataset(count: usize) -> impl Iterator<Item = Pair> {
    let mut rng = fastrand::Rng::with_seed(42);
    (0..count).map(move |index| {
        let mut key = [0; KEY_SIZE];
        key[..8].copy_from_slice(&(index as u64).to_be_bytes());
        rng.fill(&mut key[8..]);
        let mut value = [0; VALUE_SIZE];
        rng.fill(&mut value);
        (key, value)
    })
}

fn directory_bytes(dir: &Path) -> u64 {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            if metadata.is_dir() {
                directory_bytes(&entry.path())
            } else {
                metadata.len()
            }
        })
        .sum()
}

fn measure<T>(name: &'static str, items: &[T], mut op: impl FnMut(&T)) -> BenchResult {
    let mut hist = Histogram::new(3).unwrap();
    let start = Instant::now();
    for item in items {
        let before = Instant::now();
        op(item);
        hist.record(before.elapsed().as_nanos().max(1) as u64)
            .unwrap();
    }

    BenchResult {
        name,
        elapsed: start.elapsed(),
        ops: items.len(),
        hist,
        disk_bytes: None,
    }
}

fn measure_writes(
    name: &'static str,
    dir: &Path,
    data: &[Pair],
    write: impl FnMut(&Pair),
) -> BenchResult {
    let mut result = measure(name, data, write);
    result.disk_bytes = Some(directory_bytes(dir));
    result
}

fn measure_reads(
    name: &'static str,
    data: &[Pair],
    indices: &[usize],
    mut read_and_check: impl FnMut(&Pair),
) -> BenchResult {
    measure(name, indices, |&index| read_and_check(&data[index]))
}

fn format_ns(ns: u64) -> String {
    match ns {
        1_000_000.. => format!("{:.2} ms", ns as f64 / 1_000_000.0),
        1_000.. => format!("{:.2} µs", ns as f64 / 1_000.0),
        _ => format!("{ns} ns"),
    }
}

fn print_table(title: &str, results: &[BenchResult]) {
    println!("\n{title}");
    println!(
        "{:<25} {:>12} {:>11} {:>11} {:>11} {:>11} {:>11} {:>12}",
        "Engine", "ops/s", "p50", "p95", "p99", "p99.9", "max", "File size"
    );
    for result in results {
        let quantile = |q| format_ns(result.hist.value_at_quantile(q));
        let disk = result.disk_bytes.map_or_else(
            || "—".to_owned(),
            |size| format!("{:.2} MiB", size as f64 / MIB),
        );
        println!(
            "{:<25} {:>12.0} {:>11} {:>11} {:>11} {:>11} {:>11} {:>12}",
            result.name,
            result.ops as f64 / result.elapsed.as_secs_f64(),
            quantile(0.5),
            quantile(0.95),
            quantile(0.99),
            quantile(0.999),
            format_ns(result.hist.max()),
            disk
        );
    }
}

fn check_bitcask(db: &Bitcask, (key, expected): &Pair) {
    let actual = db.get(key).unwrap().unwrap();
    assert_eq!(actual.as_slice(), expected);
}

fn bench_batches(data: &[Pair]) {
    println!("\nBitcask write batches ({KEY_SIZE} B keys, {VALUE_SIZE} B values)");
    println!(
        "{:<15} {:>12} {:>12} {:>12} {:>12}",
        "Policy", "Batch size", "Records", "Records/s", "Batch p50"
    );
    for (sync, data) in [(true, &data[..BATCH_SYNC_WRITES]), (false, data)] {
        let label = if sync { "Always" } else { "None" };
        for size in [8, 32] {
            let dir = TempDir::new().unwrap();
            let policy = if sync {
                SyncPolicy::Always
            } else {
                SyncPolicy::None
            };
            let mut db = Bitcask::open(dir.path(), policy).unwrap();
            let batches: Vec<_> = data.chunks(size).collect();
            let result = measure(label, &batches, |batch| {
                db.write_batch(batch.iter().map(|(key, value)| WriteOp::Set {
                    key: key.to_vec(),
                    value: value.to_vec(),
                }))
                .unwrap();
            });
            for pair in data {
                check_bitcask(&db, pair);
            }
            println!(
                "{label:<15} {size:>12} {:>12} {:>12.0} {:>12}",
                data.len(),
                data.len() as f64 / result.elapsed.as_secs_f64(),
                format_ns(result.hist.value_at_quantile(0.5)),
            );
        }
    }
}

fn compare_engines(data: &[Pair], sync: bool, indices: &[usize]) {
    let mut writes = Vec::new();
    let mut reads = Vec::new();

    let bitcask_dir = TempDir::new().unwrap();
    let (policy, bitcask_name) = if sync {
        (SyncPolicy::Always, "Bitcask (Always)")
    } else {
        (SyncPolicy::None, "Bitcask (None)")
    };
    let mut bitcask = Bitcask::open(bitcask_dir.path(), policy).unwrap();
    writes.push(measure_writes(
        bitcask_name,
        bitcask_dir.path(),
        data,
        |(k, v)| {
            bitcask.set(k.as_slice(), v.as_slice()).unwrap();
        },
    ));
    bitcask.flush().unwrap();
    if let Some(last) = writes.last_mut() {
        last.disk_bytes = Some(directory_bytes(bitcask_dir.path()));
    }
    if !indices.is_empty() {
        reads.push(measure_reads("Bitcask", data, indices, |pair| {
            check_bitcask(&bitcask, pair)
        }));
        let mut buffer = Vec::new();
        reads.push(measure_reads(
            "Bitcask (reused buffer)",
            data,
            indices,
            |(key, expected)| {
                let actual = bitcask.get_with_buffer(key, &mut buffer).unwrap().unwrap();
                assert_eq!(actual, expected);
            },
        ));
    }

    {
        let dir = TempDir::new().unwrap();
        let db = redb::Database::create(dir.path().join("data.redb")).unwrap();
        let (durability, name) = if sync {
            (redb::Durability::Immediate, "redb (Immediate)")
        } else {
            (redb::Durability::None, "redb (None)")
        };
        let mut setup = db.begin_write().unwrap();
        setup.set_durability(durability).unwrap();
        setup.open_table(REDB_TABLE).unwrap();
        setup.commit().unwrap();

        writes.push(measure_writes(name, dir.path(), data, |(key, value)| {
            let mut txn = db.begin_write().unwrap();
            txn.set_durability(durability).unwrap();
            txn.open_table(REDB_TABLE)
                .unwrap()
                .insert(key.as_slice(), value.as_slice())
                .unwrap();
            txn.commit().unwrap();
        }));
        if !indices.is_empty() {
            let txn = db.begin_read().unwrap();
            let table = txn.open_table(REDB_TABLE).unwrap();
            reads.push(measure_reads("redb", data, indices, |(key, expected)| {
                let value = table.get(key.as_slice()).unwrap().unwrap();
                assert_eq!(value.value(), expected);
            }));
        }
    }

    {
        let dir = TempDir::new().unwrap();
        let db = fjall::Database::builder(dir.path()).open().unwrap();
        let keyspace = db
            .keyspace("kv", || {
                fjall::KeyspaceCreateOptions::default().manual_journal_persist(sync)
            })
            .unwrap();
        let name = if sync {
            "Fjall (SyncData)"
        } else {
            "Fjall (Buffered)"
        };
        writes.push(measure_writes(name, dir.path(), data, |(key, value)| {
            keyspace.insert(key.as_slice(), value.as_slice()).unwrap();
            if sync {
                db.persist(fjall::PersistMode::SyncData).unwrap();
            }
        }));
        if !indices.is_empty() {
            reads.push(measure_reads("Fjall", data, indices, |(key, expected)| {
                let value = keyspace.get(key.as_slice()).unwrap().unwrap();
                assert_eq!(value.as_ref(), expected);
            }));
        }
    }

    {
        let dir = TempDir::new().unwrap();
        let db = rusqlite::Connection::open(dir.path().join("data.sqlite")).unwrap();
        let journal_mode: String = db
            .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
            .unwrap();
        assert_eq!(journal_mode, "wal");
        let (setting, name) = if sync {
            ("FULL", "SQLite (WAL+FULL)")
        } else {
            ("OFF", "SQLite (WAL+OFF)")
        };
        db.pragma_update(None, "synchronous", setting).unwrap();
        let name = if cfg!(target_os = "macos") && sync {
            // Rust's File::sync_data uses F_FULLFSYNC on macOS.
            db.pragma_update(None, "fullfsync", "ON").unwrap();
            "SQLite (FULL+fullfsync)"
        } else {
            name
        };
        db.execute(
            "CREATE TABLE kv (k BLOB PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID",
            [],
        )
        .unwrap();
        let mut stmt = db.prepare("INSERT INTO kv (k, v) VALUES (?1, ?2)").unwrap();
        writes.push(measure_writes(name, dir.path(), data, |(key, value)| {
            assert_eq!(stmt.execute([key.as_slice(), value.as_slice()]).unwrap(), 1);
        }));
        if !indices.is_empty() {
            let mut stmt = db.prepare("SELECT v FROM kv WHERE k = ?1").unwrap();
            reads.push(measure_reads(
                "SQLite (WAL)",
                data,
                indices,
                |(key, expected)| {
                    let value: Vec<u8> =
                        stmt.query_row([key.as_slice()], |row| row.get(0)).unwrap();
                    assert_eq!(value.as_slice(), expected);
                },
            ));
        }
    }

    let write_mode = if sync { "Durable" } else { "Buffered" };
    print_table(
        &format!(
            "{write_mode} single-key writes ({} ops, {KEY_SIZE} B keys, {VALUE_SIZE} B values)",
            data.len()
        ),
        &writes,
    );
    if !indices.is_empty() {
        print_table(
            &format!(
                "Random point reads ({} ops over {} keys)",
                indices.len(),
                data.len()
            ),
            &reads,
        );
        bench_cache_reads(bitcask_dir.path(), bitcask, data);
    }
}

#[cfg(target_os = "macos")]
const CACHE_MODE: &str = "clone + F_NOCACHE";
#[cfg(target_os = "linux")]
const CACHE_MODE: &str = "after DONTNEED";

#[cfg(target_os = "linux")]
fn advise_drop_cache(path: &Path) {
    use std::os::fd::AsRawFd;

    let file = File::open(path.join("data.log")).unwrap();
    // SAFETY: The descriptor stays open for the call, and (0, 0) covers the whole file.
    let status = unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    assert_eq!(status, 0, "{}", std::io::Error::from_raw_os_error(status));
}

#[cfg(target_os = "macos")]
fn clone_log(dir: &Path) -> Option<TempDir> {
    use std::os::fd::AsRawFd;

    let clone = tempfile::tempdir_in(dir).unwrap();
    let source = File::open(dir.join("data.log")).unwrap();
    let dest = File::open(clone.path()).unwrap();
    // A new inode avoids reusing the warm fixture's cached pages without a global purge.
    // SAFETY: Both descriptors and the NUL-terminated destination name are live.
    let status = unsafe {
        libc::fclonefileat(
            source.as_raw_fd(),
            dest.as_raw_fd(),
            c"data.log".as_ptr(),
            0,
        )
    };
    if status == -1 {
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::Unsupported
            || error.raw_os_error() == Some(libc::ENOTSUP)
        {
            return None;
        }
        panic!("cloning the Bitcask benchmark log failed: {error}");
    }
    Some(clone)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn sync_log(dir: &Path) {
    File::options()
        .write(true)
        .open(dir.join("data.log"))
        .unwrap()
        .sync_data()
        .unwrap();
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn bench_cache_reads(dir: &Path, db: Bitcask, data: &[Pair]) {
    let mut rng = fastrand::Rng::with_seed(100);
    let indices: Vec<_> = (0..COLD_READS).map(|_| rng.usize(..data.len())).collect();
    let mut db = db;
    db.flush().unwrap();
    sync_log(dir);
    let warm = measure_reads("Bitcask (warm)", data, &indices, |pair| {
        check_bitcask(&db, pair)
    });
    drop(db);

    #[cfg(target_os = "macos")]
    let cache_dir = clone_log(dir);
    #[cfg(target_os = "macos")]
    let Some(cache_dir) = cache_dir else {
        print_table("Bitcask warm point reads", &[warm]);
        println!(
            "Cold point reads skipped because the temporary volume does not support file clones."
        );
        return;
    };
    #[cfg(target_os = "macos")]
    let db = Bitcask::open_uncached(cache_dir.path(), SyncPolicy::None).unwrap();
    #[cfg(target_os = "linux")]
    let db = {
        let db = Bitcask::open(dir, SyncPolicy::None).unwrap();
        // Replay reads the entire file, so request eviction after rebuilding the index.
        advise_drop_cache(dir);
        db
    };
    let cold = measure_reads(CACHE_MODE, data, &indices, |pair| check_bitcask(&db, pair));
    print_table(
        &format!("Bitcask warm vs cache-controlled point reads ({COLD_READS} ops)"),
        &[warm, cold],
    );
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn bench_cache_reads(_: &Path, _: Bitcask, _: &[Pair]) {
    println!("Cache-controlled point reads are available on macOS and Linux.");
}

fn bench_compaction() {
    let dir = TempDir::new().unwrap();
    let mut db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
    let data: Vec<_> = dataset(COMPACT_KEYS).collect();

    for round in 0..COMPACT_ROUNDS {
        for (key, value) in &data {
            let mut value = value.to_vec();
            value[0] = round as u8;
            db.set(key.to_vec(), value).unwrap();
        }
    }
    let mut deleted = 0;
    for (key, _) in data.iter().step_by(COMPACT_DELETE_EVERY) {
        db.delete(key.to_vec()).unwrap();
        deleted += 1;
    }

    let live = data.len() - deleted;
    let log = dir.path().join("data.log");
    let before = fs::metadata(&log).unwrap().len();
    let start = Instant::now();
    let phases = db.compact_with_stats().unwrap();
    let elapsed = start.elapsed();
    let after = fs::metadata(&log).unwrap().len();
    assert_eq!(after, (live * (HEADER_SIZE + KEY_SIZE + VALUE_SIZE)) as u64);

    drop(db);
    let db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
    for (index, (key, value)) in data.into_iter().enumerate() {
        let expected = if index % COMPACT_DELETE_EVERY == 0 {
            None
        } else {
            let mut value = value.to_vec();
            value[0] = (COMPACT_ROUNDS - 1) as u8;
            Some(value)
        };
        assert_eq!(db.get(&key).unwrap(), expected);
    }

    let reclaimed = before - after;
    println!("\nBitcask compaction");
    println!("{live} live keys, {deleted} deleted keys, {COMPACT_ROUNDS} write rounds");
    println!(
        "{:.2} ms | {:.2} MiB → {:.2} MiB | reclaimed {:.1}% ({:.1} MiB/s) | live log copied at {:.1} MiB/s",
        elapsed.as_secs_f64() * 1_000.0,
        before as f64 / MIB,
        after as f64 / MIB,
        reclaimed as f64 / before as f64 * 100.0,
        reclaimed as f64 / MIB / elapsed.as_secs_f64(),
        after as f64 / MIB / elapsed.as_secs_f64(),
    );
    println!(
        "Copy {:.2} ms | file sync {:.2} ms | directory sync {:.2} ms",
        phases.copy.as_secs_f64() * 1_000.0,
        phases.file_sync.as_secs_f64() * 1_000.0,
        phases.directory_sync.as_secs_f64() * 1_000.0,
    );
}

fn report_recovery(
    dir: &Path,
    records: usize,
    last_pair: &Pair,
    mode: &str,
    mut open: impl FnMut() -> (Bitcask, Duration),
) {
    let mut runs = [Duration::ZERO; RECOVERY_RUNS];
    for elapsed in &mut runs {
        let (db, duration) = open();
        *elapsed = duration;
        check_bitcask(&db, last_pair);
    }
    runs.sort_unstable();
    let median = runs[RECOVERY_RUNS / 2];
    let mib = fs::metadata(dir.join("data.log")).unwrap().len() as f64 / MIB;
    println!(
        "{records:>8} {mib:>8.2} {mode:<18} {:>10.2} {:>13.0} {:>11.1}",
        median.as_secs_f64() * 1_000.0,
        records as f64 / median.as_secs_f64(),
        mib / median.as_secs_f64(),
    );
}

fn bench_startup_recovery() {
    println!("\nBitcask startup recovery (median of {RECOVERY_RUNS} opens per mode)");
    println!(
        "{:>8} {:>8} {:<18} {:>10} {:>13} {:>11}",
        "Records", "Log MiB", "Mode", "Open ms", "Records/s", "MiB/s",
    );
    for count in RECOVERY_SIZES {
        let dir = TempDir::new().unwrap();
        let mut db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
        let last = dataset(count)
            .inspect(|(key, value)| db.set(key.to_vec(), value.to_vec()).unwrap())
            .last()
            .unwrap();
        drop(db);
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        sync_log(dir.path());

        let warmup = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
        check_bitcask(&warmup, &last);
        drop(warmup);
        report_recovery(dir.path(), count, &last, "warm", || {
            let start = Instant::now();
            let db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
            (db, start.elapsed())
        });

        #[cfg(target_os = "linux")]
        report_recovery(dir.path(), count, &last, CACHE_MODE, || {
            advise_drop_cache(dir.path());
            let start = Instant::now();
            let db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
            (db, start.elapsed())
        });

        #[cfg(target_os = "macos")]
        if let Some(clones) = (0..RECOVERY_RUNS)
            .map(|_| clone_log(dir.path()))
            .collect::<Option<Vec<_>>>()
        {
            let mut clones = clones.iter();
            report_recovery(dir.path(), count, &last, CACHE_MODE, || {
                let clone = clones.next().unwrap();
                let start = Instant::now();
                let db = Bitcask::open_uncached(clone.path(), SyncPolicy::None).unwrap();
                (db, start.elapsed())
            });
        } else {
            println!(
                "Cold open skipped because the temporary volume does not support file clones."
            );
        }
    }
}

fn main() {
    println!("Write sizes are logical file sizes sampled while each engine is open.");
    let data: Vec<_> = dataset(BUFFERED_WRITES).collect();
    let mut rng = fastrand::Rng::with_seed(99);
    let indices: Vec<_> = (0..POINT_READS).map(|_| rng.usize(..data.len())).collect();
    compare_engines(&data[..SYNC_WRITES], true, &[]);
    compare_engines(&data, false, &indices);
    bench_batches(&data);
    bench_compaction();
    bench_startup_recovery();
}
