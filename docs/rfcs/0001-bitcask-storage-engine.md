# RFC 0001 — Bitcask Storage Engine Architecture & Performance

*Status: Implemented.*

## Summary

Bitcask Lab is a single-owner, append-only key-value store in Rust backed by a single log file (`data.log`) and an in-memory hash index (`key_dir`). Every write appends an IEEE CRC32-protected record, every point read verifies the record's checksum before exposing value bytes, and crash recovery replays the valid prefix of the log and truncates any incomplete or corrupt tail.

This RFC specifies the complete storage engine design—on-disk format, in-memory indexing, buffered and durable write paths, extent preallocation, read-only memory mapping (`mmap`), crash recovery, and offline compaction—alongside correctness verification and cross-engine benchmark results against `redb`, `fjall`, and `SQLite (WAL)`.

---

## Architecture & State

Open each database directory with one `Bitcask` instance at a time. The authoritative log file `data.log` holds live values, superseded versions, and delete tombstones.

```rust
pub struct Bitcask {
    key_dir: HashMap<Box<[u8]>, LogPointer, foldhash::fast::RandomState>,
    sync_policy: SyncPolicy,
    writes_blocked: bool,
    write_offset: u64,
    flushed_offset: u64,
    preallocated_offset: u64,
    write_buffer: Vec<u8>,
    writer: File,
    reader: File,
    use_mmap: bool,
    read_map: Option<ReadMap>,
    dir: PathBuf,
}
```

Key design choices:

- **Compact, fast in-memory index (`key_dir`):** Maps each live key (`Box<[u8]>`, 16 bytes vs. `Vec<u8>`'s 24 bytes) to a `LogPointer { offset: u64, len: u32 }` using `foldhash::fast::RandomState` instead of SipHash-1-3. Overwrites update the existing `LogPointer` in place via `get_mut()` without reallocating the key.
- **Separate write and read handles:** `writer` appends sequentially at `flushed_offset`; `reader` backs positioned reads (`read_exact_at`) and the read-only `ReadMap` without disturbing the writer's file cursor.
- **Buffer invariant:** At all valid states between calls, `flushed_offset + write_buffer.len() as u64 == write_offset`.
- **Error latching (`writes_blocked`):** After an append I/O error, sync failure, or post-rename compaction directory-sync failure, `writes_blocked` is set to `true`. Subsequent mutations fail until the caller drops and reopens the store so replay can determine the exact durable state.

Relevant source files: [src/bitcask.rs](../../src/bitcask.rs) · [src/entry.rs](../../src/entry.rs) · [src/bitcask/mmap.rs](../../src/bitcask/mmap.rs) · [src/bitcask/recovery.rs](../../src/bitcask/recovery.rs) · [src/bitcask/compaction.rs](../../src/bitcask/compaction.rs)

---

## On-Disk Record Format

Each record consists of a fixed 21-byte header followed by the raw key and value bytes. Multi-byte integers are little-endian. The IEEE CRC32 covers every byte after the checksum field (timestamp, lengths, flag, key, and value).

| Offset | Size (bytes) | Field | Notes |
| ---: | ---: | --- | --- |
| 0 | 4 | `crc32` | IEEE CRC32 over bytes `4..total_len` (`crc32fast`) |
| 4 | 8 | `timestamp` | Unix timestamp in milliseconds |
| 12 | 4 | `key_len` (`K`) | Rejects keys exceeding `u32::MAX` |
| 16 | 4 | `val_len` (`V`) | Rejects values exceeding `u32::MAX` |
| 20 | 1 | `flags` | `0x00` (`FLAG_STANDARD`) or `0x01` (`FLAG_TOMBSTONE`) |
| 21 | `K` | `key` | Raw key bytes |
| `21 + K` | `V` | `value` | Raw value bytes (empty for tombstones) |

Total encoded length `21 + K + V` must fit in a `u32`. Replay resolves overwrites strictly by log order; timestamps are informational metadata captured once per single mutation or batch.

---

## Write Path, Buffering, Preallocation & Batching

### Single-key mutations

- `set(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>)` encodes directly from borrowed slices via `Entry::encode_parts_into()` into `write_buffer` with zero temporary `Vec<u8>` allocations.
- `delete(&mut self, key: impl AsRef<[u8]>)` checks `key_dir.contains_key(key)` first (no-op for absent keys), appends a tombstone record, and removes the key from `key_dir`.

### Buffering & durability policies

| Policy | Write behavior | Durability guarantee |
| --- | --- | --- |
| `SyncPolicy::Always` | Encodes into `write_buffer`, flushes immediately via `write_all()`, and calls `File::sync_data()` before updating `key_dir`. | Durable before returning `Ok(())`. On macOS, `sync_data()` issues `F_FULLFSYNC`. |
| `SyncPolicy::None` | Accumulates encoded frames in `write_buffer` and flushes to `writer` when `write_buffer.len() >= 256 KiB`, on explicit `flush()`, before `compact()`, and on `Drop`. | Leaves disk writeback to the OS; a power loss or crash can lose buffered or unsynced writes. |

When `write_buffer` is flushed, its capacity is retained for reuse up to `MAX_RETAINED_WRITE_BUFFER` (256 KiB); oversized allocations from large records or batches are released.

### Chunked extent preallocation

Extending `data.log` in small increments triggers repeated filesystem extent allocation and metadata updates. Before flushing past `preallocated_offset`, `Bitcask` preallocates space in 4 MiB chunks without changing the file's logical EOF:

- **macOS:** `fcntl(fd, F_PREALLOCATE, ...)` (`F_ALLOCATECONTIG`, falling back to `F_ALLOCATEALL`).
- **Linux:** `fallocate(fd, FALLOC_FL_KEEP_SIZE, ...)`.

Because logical file length stays exact, recovery and truncation boundaries remain unchanged.

### Batch writes

`write_batch()` accepts an iterator of `WriteOp::Set` and `WriteOp::Delete`, shares a single timestamp across the batch, encodes all frames into `write_buffer`, and publishes index updates in input order after the append succeeds.

```rust
use bitcask_lab::{Bitcask, WriteOp};

fn update(db: &mut Bitcask) -> std::io::Result<()> {
    db.write_batch([
        WriteOp::Set {
            key: b"current".to_vec(),
            value: b"v2".to_vec(),
        },
        WriteOp::Delete {
            key: b"previous".to_vec(),
        },
    ])
}
```

- Under `SyncPolicy::Always`, a nonempty batch shares a single `write_all()` and `sync_data()`.
- An empty batch performs no I/O or sync.
- Each `WriteOp::Delete` emits a tombstone even if the key is currently absent.
- An encoding error truncates `write_buffer` back to its prior length without performing I/O.
- An append or sync error leaves `key_dir` unchanged and sets `writes_blocked = true`. Because each frame is self-contained and CRC-protected, recovery after an interrupted batch applies any valid prefix.

### Example log layout

Setting `a = "one"`, `b = "two"`, then running a batch that sets `a = "x"` and deletes `b` produces:

| Offset | Encoded bytes | Record |
| ---: | ---: | --- |
| 0 | 25 | Set `a = "one"` |
| 25 | 25 | Set `b = "two"` |
| 50 | 23 | Set `a = "x"` |
| 73 | 22 | Delete `b` |

After the batch succeeds, `key_dir["a"]` points to `(offset: 50, len: 23)`, `b` is absent, and `write_offset == 95`. If a crash leaves the tombstone at offset 73 partial, replay retains `a = "x"` and `b = "two"`, truncates `data.log` at offset 73, and resumes appending there.

---

## Read Path & Memory Mapping (`ReadMap`)

A miss ends immediately at `key_dir.get(key)`. On a hit, `Bitcask` resolves the record bytes in three tiers without disturbing the writer cursor:

1. **Unflushed tail (`ptr.offset >= flushed_offset`):** Slices directly out of `self.write_buffer` for zero-syscall read-your-own-writes under `SyncPolicy::None`.
2. **Read-only `mmap` (`ReadMap`):** Slices directly out of a `PROT_READ | MAP_SHARED` mapping covering `[0..flushed_offset)` of `data.log`. The mapping is refreshed on `open()`, after each `write_buffer` flush, and after `compact()`. Because it is `MAP_SHARED`, it stays coherent with the OS page cache and avoids double-caching. `Bitcask::open_uncached()` disables `ReadMap` so macOS `F_NOCACHE` cold-read measurements hit storage directly.
3. **Positioned read fallback:** If `ReadMap` is disabled or unavailable, falls back to `self.reader.read_exact_at(buf, ptr.offset)`.

Every hit runs `Entry::verify_header_and_crc()` (IEEE CRC32, flag check, and exact length check) before returning the value slice.

| API | Return type | Allocation & buffer behavior |
| --- | --- | --- |
| `get(&self, key: &[u8])` | `Result<Option<Vec<u8>>>` | On mapped/buffered hits, validates CRC in place and copies only the value bytes into an exact-sized `Vec<u8>`. On `pread` fallback, reuses the frame buffer when the value is at least half the frame. |
| `get_with_buffer(&self, key: &[u8], buf: &mut Vec<u8>)` | `Result<Option<&[u8]>>` | On mapped/buffered hits, validates CRC in place and copies only the value bytes into the caller's reused buffer. Clears the buffer on a miss or error. |

---

## Open, Replay & Crash Recovery

`Bitcask::open()` performs:

1. **Directory setup:** Recursively creates missing directories, syncing each newly created parent directory entry.
2. **Temp cleanup & log open:** Removes any leftover `data.log.tmp` from an interrupted compaction, opens or creates `data.log`, syncs a newly created log file, and syncs the database directory on creation or under `SyncPolicy::Always`.
3. **Sequential replay (`256 KiB` `BufReader`):** Scans from offset `0` and advances `last_valid_offset` only after validating a frame and updating `key_dir`:
   - **Frame fits in the replay buffer:** Validates directly in-buffer via `Entry::decode_key_slice_and_flags()` and updates `key_dir` in place (zero allocation on tombstones and overwrites).
   - **Small frame crosses a buffer boundary:** Assembles into a reusable scratch buffer, then validates and indexes.
   - **Frame larger than `256 KiB`:** Streams the CRC32 through the replay buffer before allocating the key, preventing untrusted or corrupt length fields from triggering large allocations.
4. **Tail repair & mapping:** At the first incomplete or invalid record, replay stops, truncates `data.log` to `last_valid_offset`, calls `sync_all()`, seeks `writer` to `last_valid_offset`, and initializes `ReadMap`.

---

## Compaction

`compact()` / `compact_with_stats()` reclaims overwritten records and tombstones while holding `&mut self`:

1. Flushes any buffered writes in `write_buffer` so all live records reside in `data.log`.
2. Collects mutable references to all live `LogPointer`s and sorts them by `offset` (`O(n log n)`).
3. Reads adjacent live records in coalesced runs of up to `256 KiB` (or individually for larger records), validates every record's header and CRC32, and writes verified runs to `data.log.tmp` through a `256 KiB` `BufWriter`.
4. Flushes and `sync_all()`s `data.log.tmp`, opens a fresh read handle, and atomically renames `data.log.tmp` over `data.log`.
5. Switches `writer` and `reader` to the replacement file, updates every live `LogPointer.offset` in place, resets `write_offset`, `flushed_offset`, and `preallocated_offset`, and refreshes `ReadMap`.
6. Calls `sync_all()` on the database directory so the rename is durable.

Any error before the rename leaves the original log, handles, and index intact. A directory-sync failure after the rename keeps the handle serving from the replacement log and sets `writes_blocked = true` until reopen. `compact_with_stats()` reports `copy`, `file_sync`, and `directory_sync` durations.

---

## Validation & Test Suite

```sh
cargo test --locked
PROPTEST_CASES=500 cargo test --locked --test differential
cargo test --locked --test corruption_and_crash -- --nocapture
```

- **Unit tests (10 tests):** Buffer reuse and corruption clearing, buffered read-your-own-writes and `Drop` flush, `mmap` tracking across flushes and compaction, append/batch sync failure latching, compaction log ordering and directory-sync failure handling, split-buffer replay, and directory-sync ordering on creation/reopen.
- **Corruption & crash suite (11 tests):** Mid-header and mid-payload truncation, single-bit flips at every bit of a tail record, huge corrupt length rejection before allocation, streaming corrupt large frames, valid large records (`300 KiB` keys / `600 KiB` values), unknown flag rejection with valid CRC, byte-by-byte interrupted overwrites/tombstones/batches, and pre/post-compaction recovery.
- **Differential testing (500 proptest cases):** Randomized sequences of `set`, `delete`, `write_batch`, `get`, `compact`, and `reopen` verified against a `BTreeMap` reference model after every operation.

---

## Benchmarks

### Setup

Measured with `cargo bench --locked --bench kv_benchmark` on an Apple M4 with a single caller, deterministic 16-byte keys, and 256-byte values. Each write workload uses a fresh temporary directory. Reported file sizes are logical directory totals sampled while each engine is open. Tested peer engines: `redb 5.0.0`, `fjall 3.1.13`, and bundled SQLite via `rusqlite 0.43.0`. [Benchmark harness](../../benches/kv_benchmark.rs) · [Lockfile](../../Cargo.lock)

### Durable single-key writes (500 ops)

Every engine performs a full durable flush per single-key write (`F_FULLFSYNC` on macOS, ~4 ms hardware floor).

| Engine and write settings | ops/s | p50 | p95 | p99 | File size |
| --- | ---: | ---: | ---: | ---: | ---: |
| Bitcask (`SyncPolicy::Always`) | 250 | 3.99 ms | 4.16 ms | 4.34 ms | 0.14 MiB |
| `redb` (`Durability::Immediate`) | 256 | 3.98 ms | 4.18 ms | 6.21 ms | 0.21 MiB |
| `fjall` (`PersistMode::SyncData`) | 252 | 3.99 ms | 4.09 ms | 4.26 ms | 64.00 MiB |
| SQLite (`WAL`, `FULL` + `fullfsync`) | 263 | 3.98 ms | 4.11 ms | 5.02 ms | 3.54 MiB |

### Buffered single-key writes (50,000 ops)

| Engine and write settings | ops/s | p50 | p95 | p99 | File size |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Bitcask (`SyncPolicy::None`)** | **2,738,332** | **125 ns** | **208 ns** | **583 ns** | **13.97 MiB** |
| `fjall` (default buffered journal) | 324,080 | 2.62 µs | 4.83 µs | 7.79 µs | 64.00 MiB |
| `redb` (`Durability::None`, 1 txn/op) | 66,329 | 14.13 µs | 15.96 µs | 21.17 µs | 17.00 MiB |
| SQLite (`WAL`, `synchronous=OFF`) | 64,891 | 9.17 µs | 35.55 µs | 57.02 µs | 18.88 MiB |

### Random point reads (50,000 ops over 50,000 keys)

`redb` reuses a single read transaction across the lookup loop; Bitcask verifies the full record CRC32 on every hit.

| Engine | ops/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| **Bitcask (`get_with_buffer`)** | **2,798,677** | **292 ns** | **583 ns** | **750 ns** |
| **Bitcask (`get`)** | **2,229,406** | **416 ns** | **625 ns** | **1.46 µs** |
| `redb` | 1,395,391 | 625 ns | 1.00 µs | 1.38 µs |
| `fjall` | 730,940 | 1.21 µs | 2.00 µs | 3.12 µs |
| SQLite (`WAL`) | 240,512 | 3.79 µs | 5.71 µs | 11.46 µs |

### Bitcask optimization progression

Comparing the prior build (`522bc02`, unbuffered `File` + `pread` + SipHash `HashMap<Vec<u8>, LogPointer>`) against this build on the same Apple M4:

| Workload | Previous (`522bc02`) | Current | Change |
| --- | ---: | ---: | ---: |
| Buffered single-key writes (50k ops) | 263,091 ops/s (3.21 µs p50) | **2,738,332 ops/s (125 ns p50)** | **10.4×** |
| Random point reads — `get` (50k ops) | 889,173 ops/s (1.04 µs p50) | **2,229,406 ops/s (416 ns p50)** | **2.5×** |
| Random point reads — `get_with_buffer` | 920,603 ops/s (1.04 µs p50) | **2,798,677 ops/s (292 ns p50)** | **3.0×** |
| Buffered batch writes (size 32) | 2,291,589 rec/s (11.92 µs p50) | **4,111,222 rec/s (3.42 µs p50)** | **1.8×** |
| Warm startup recovery (500k records, 140 MiB) | 96.67 ms (1,445 MiB/s) | **64.66 ms (2,161 MiB/s)** | **1.5×** |

### Bitcask batch writes

Durable runs write 512 records per batch size; buffered runs write 50,000 records.

| Sync policy | Batch size | Records/s | Batch p50 |
| --- | ---: | ---: | ---: |
| `Always` | 8 | 1,995 | 4.00 ms |
| `Always` | 32 | 7,987 | 4.02 ms |
| `None` | 8 | 3,422,431 | 1.17 µs |
| `None` | 32 | 4,111,222 | 3.42 µs |

### Warm vs. cache-controlled point reads (2,000 ops)

On macOS, cold reads clone `data.log` to a fresh inode (`fclonefileat`) and open with `open_uncached()` (`F_NOCACHE`, `ReadMap` disabled).

| Mode | ops/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| Bitcask (warm, `ReadMap`) | 1,072,242 | 583 ns | 2.25 µs | 3.29 µs |
| `clone + F_NOCACHE` | 11,435 | 87.81 µs | 110.91 µs | 241.92 µs |

### Compaction (50,000 keys × 8 rounds, 25% deleted)

- **Size:** `112.04 MiB → 10.48 MiB` (`90.6%` reclaimed, `37,500` live keys, `12,500` deleted keys).
- **Timing:** `37.49 ms` total (`12.35 ms` copy + CRC, `15.93 ms` file sync, `4.42 ms` directory sync).

### Startup recovery (median of 3 opens)

| Records | Log MiB | Mode | Open ms | Records/s | MiB/s |
| ---: | ---: | --- | ---: | ---: | ---: |
| 10,000 | 2.79 | warm | 2.30 | 4,354,849 | 1,216.9 |
| 10,000 | 2.79 | `clone + F_NOCACHE` | 4.95 | 2,020,219 | 564.5 |
| 100,000 | 27.94 | warm | 13.71 | 7,292,705 | 2,037.8 |
| 100,000 | 27.94 | `clone + F_NOCACHE` | 36.19 | 2,762,991 | 772.1 |
| 500,000 | 139.71 | warm | 64.66 | 7,733,170 | 2,160.9 |
| 500,000 | 139.71 | `clone + F_NOCACHE` | 202.70 | 2,466,698 | 689.3 |

---

## Known Structural Limitations

These constraints are inherent to the single-log, single-owner Bitcask architecture and remain future work:

- **O(log size) startup:** Without persisted hint files, `open()` must scan and CRC-verify the entire `data.log`.
- **RAM-bound keyspace:** `key_dir` retains every live key and `LogPointer` in memory.
- **Stop-the-world compaction:** `compact()` holds `&mut self` and rewrites all live data into a single replacement log rather than compacting immutable segments incrementally in the background.
- **No range scans:** The hash index provides O(1) point lookups only, not sorted iteration.
- **Single-writer durability floor:** Without multi-writer group commit, unbatched `SyncPolicy::Always` throughput is bounded by one `F_FULLFSYNC` per call (~250 ops/s).
