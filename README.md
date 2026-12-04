# Bitcask Lab

Bitcask Lab is a single-owner, append-only key-value store in Rust. It was built for Phase 0 to measure the cost of durable writes and explore what happens when a write or compaction stops partway through. Keys and values are byte arrays. Each database directory holds one active log and an in-memory index maps live keys to record offsets.

## Quick start

Use a recent Rust toolchain with edition 2024 support on a Unix-like system. The test and benchmark dependencies include bundled SQLite, which needs a C compiler.

```rust
use bitcask_lab::{Bitcask, SyncPolicy};

fn main() -> std::io::Result<()> {
    let mut db = Bitcask::open("./bitcask-data", SyncPolicy::Always)?;
    db.set(b"greeting", b"hello")?;
    assert_eq!(db.get(b"greeting")?.as_deref(), Some(&b"hello"[..]));

    db.delete(b"greeting")?;
    db.compact()?;
    assert_eq!(db.get(b"greeting")?, None);
    Ok(())
}
```

Open a database directory with one engine instance at a time. The engine supports point lookups and manual compaction. The other engines and SQL appear only in the benchmark harness.

Use `write_batch()` with `WriteOp` to append multiple sets and deletes in order with one sync under `SyncPolicy::Always`. Recovery can apply a valid prefix of an interrupted batch. See the [Bitcask storage engine RFC](docs/rfcs/0001-bitcask-storage-engine.md) for the full design, durability contract, and benchmarks.

For repeated reads, pass the same `Vec<u8>` to `get_with_buffer()` and use the returned slice before the next lookup. The method reads and verifies each record and borrows the value from the caller's buffer.

## How storage works

See [RFC 0001 — Bitcask Storage Engine Architecture & Performance](docs/rfcs/0001-bitcask-storage-engine.md) for the complete specification of the log, index, buffered/durable write paths, memory-mapped read path, recovery, compaction, and cross-engine benchmarks.

1. `set()` appends a record and updates the in-memory `foldhash` index. Under `SyncPolicy::None`, writes are buffered in userspace (256 KiB) and flushed automatically, on `flush()`, before `compact()`, and on `Drop`. `delete()` appends a tombstone for an existing key and removes it from the index.
2. `get()` / `get_with_buffer()` look up the offset and length, read from the unflushed write buffer or a read-only `mmap` of `data.log` (falling back to positioned I/O when unmapped or `open_uncached()`), verify the CRC32, and return the value.
3. `open()` scans `data.log` in order and rebuilds the index. Large records are checked in chunks before allocating their keys. At the first incomplete or invalid record, replay truncates and syncs the log to the last valid boundary. This also discards any records after a corrupt frame.
4. `compact()` copies the current live records into `data.log.tmp`, syncs the new file, then renames it over `data.log` and syncs the database directory. The engine switches its handles and index to the replacement file. On open, a leftover `data.log.tmp` is discarded.

### Record format

Records have a 21-byte header followed by the key and value. Multi-byte fields use little-endian encoding. The checksum is IEEE CRC32 over every byte following the checksum field, including the payload.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 4 | IEEE CRC32 |
| 4 | 8 | Unix timestamp in milliseconds |
| 12 | 4 | Key length (`K`) |
| 16 | 4 | Value length (`V`) |
| 20 | 1 | `0x00` for a value, `0x01` for a tombstone |
| 21 | `K` | Key bytes |
| `21 + K` | `V` | Value bytes |

### Durability

| Policy | Write behavior |
| --- | --- |
| `SyncPolicy::Always` | Calls `File::sync_data()` after each single-key mutation or nonempty batch before returning success. |
| `SyncPolicy::None` | Buffers writes in userspace (up to 256 KiB) and flushes to the OS without syncing; `flush()` and `Drop` flush pending bytes. A hard reset can lose recent writes. |

Both modes sync a newly created log and its directory entry. If `open()` creates directories along the path, it also syncs each new entry in its parent. Compaction syncs the replacement file and the directory in either mode.

An append I/O error can leave complete records in the log. An append I/O error or a directory-sync failure after compaction blocks further mutations on that handle. Drop and reopen the engine before writing again. Replay rebuilds the index from the valid records it finds.

### Source layout

| File | Responsibility |
| --- | --- |
| [src/lib.rs](src/lib.rs) | Public crate exports |
| [src/bitcask.rs](src/bitcask.rs) | Engine state, `foldhash` index, reads, buffered/synced appends, and preallocation |
| [src/bitcask/mmap.rs](src/bitcask/mmap.rs) | Read-only `MAP_SHARED` mapping for syscall-free warm reads |
| [src/entry.rs](src/entry.rs) | Binary record encoding and validation |
| [src/bitcask/recovery.rs](src/bitcask/recovery.rs) | Directory setup, log replay, and tail repair |
| [src/bitcask/compaction.rs](src/bitcask/compaction.rs) | Offline compaction and file replacement |

## Correctness tests

```sh
cargo test --locked
PROPTEST_CASES=500 cargo test --locked --test differential
cargo test --locked --test corruption_and_crash -- --nocapture
```

- **Differential testing** generates sequences of sets, deletes, gets, compactions, and reopens. It compares all 32 keys to a `BTreeMap` after each operation. The default run generates 64 sequences. [Differential suite](tests/differential.rs)
- **Recovery testing** truncates headers and payloads, flips every bit of a tail record one at a time, and injects invalid flags and lengths. It also checks every byte boundary of an overwrite and a tombstone, replays valid large records, and verifies that writes still work after recovery and compaction. [Corruption and crash suite](tests/corruption_and_crash.rs)
- **Durability tests** check the order of directory sync calls and inject failures after an append and after a compaction rename. These tests exercise filesystem state and error handling. Physical power-loss behavior remains untested. [Append tests](src/bitcask.rs) · [Recovery tests](src/bitcask/recovery.rs) · [Compaction tests](src/bitcask/compaction.rs)

## Benchmarks

```sh
cargo bench --locked --bench kv_benchmark
```

The release harness uses deterministic inputs, a single caller, 16-byte keys, and 256-byte values. Each engine gets a fresh directory for each write workload. The harness uses HdrHistogram to report p50, p95, p99, p99.9, and max latency alongside throughput. Timed lookups check the returned bytes against the input dataset. Reported file sizes are logical sizes sampled while the engine is open. [Benchmark harness](benches/kv_benchmark.rs)

| Workload | Operations |
| --- | --- |
| Durable writes | 500 single-key inserts with a sync or durable commit per insert |
| Buffered writes | 50,000 single-key inserts without a per-insert durability sync |
| Random point reads | 50,000 lookups against each engine's buffered-write dataset |
| Bitcask cache-controlled reads | The same 2,000 lookups in warm and cache-controlled conditions |
| Bitcask batch writes | Batch sizes of 8 and 32 under both sync policies. Reports records per second and median batch completion time. |
| Bitcask compaction | 50,000 keys written eight times, then 25% deleted. Reports reclaimed bytes, live copy throughput, and timings for copy and both syncs. |
| Bitcask startup recovery | Logs of 10,000, 100,000, and 500,000 records. Reports median reopen time, records/s, and MiB/s over three opens per mode. |

| Engine | Durable writes | Buffered writes |
| --- | --- | --- |
| Bitcask | `SyncPolicy::Always` | `SyncPolicy::None` |
| redb | `Durability::Immediate` | `Durability::None` |
| Fjall | `PersistMode::SyncData` after every insert | Default buffered journal persistence |
| SQLite | WAL with `synchronous=FULL` and `fullfsync=ON` on macOS | WAL with `synchronous=OFF` |

On macOS, the cache-controlled workloads use fresh file clones and `F_NOCACHE`. They skip cold measurements if the temporary volume lacks clone support. On Linux, the harness requests page-cache eviction with `POSIX_FADV_DONTNEED` after syncing the log. It requests eviction after rebuilding the index for point reads and before replay for startup measurements. Later reads can warm pages again. These runs measure the effects of the cache controls on the tested system.

Start by comparing Bitcask's durable and buffered write tails. A p99 of 5 ms means roughly 99% of measured operations finished within 5 ms. With 500 durable samples, p99.9 falls at the maximum, so p95 and p99 are more informative for that workload. The cross-engine results describe single-key operations with the listed settings. The batch benchmark measures calls with input ready and reports Bitcask's batch completion latency.
