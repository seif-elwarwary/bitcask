# RFC 0001 — Bitcask storage performance

*Implemented and open for review.*

## Summary

Add an explicit API for batching log writes and reduce work in point reads, replay, and compaction. Keep the single-owner model, use the existing record format, and continue verifying every checksum on each of these read paths.

## Motivation

The original release benchmark on an Apple M4 measured about 258 durable inserts per second. A durable single-key insert took about 4 ms, including its own sync. Once the log is in the page cache, point reads also spend time allocating and copying data. Startup copies each small frame out of its replay buffer, and compaction reads live records in hash-table order.

## Design

### Batch writes

`Bitcask::write_batch()` takes an iterator of `WriteOp::Set` and `WriteOp::Delete` operations. It encodes the records into one buffer with a shared timestamp and appends them in iterator order. Repeated operations on the same key take effect in that order. A delete emits a tombstone even for an absent key. An empty batch performs no I/O.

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

Under `SyncPolicy::Always`, the append shares one `sync_data()` call and publishes index updates after the sync succeeds. Under `SyncPolicy::None`, it publishes after the append and leaves durability to OS writeback. Single-key `set()` and `delete()` retain their existing sync behavior.

An encoding error precedes any append. An append or sync error leaves the in-memory index at the previous state and blocks further mutations until reopen. If an interrupted or failed batch reaches disk, recovery can apply any valid prefix, including the whole batch. This gives ordered writes and a shared durability boundary for successful calls. Crash-atomic batches would require an on-disk commit marker or an enclosing frame.

Memory use includes the encoded batch and pending index updates. Callers choose the batch size and control how long they spend assembling it.

### Point reads and replay

`get()` still performs one positioned read and validates the full record. It reuses the read buffer when the value occupies at least half the record. For a smaller value it copies the value into its own allocation so the caller can release the larger record buffer. Both paths avoid the key allocation previously required by decoding an owned entry.

Replay verifies complete frames directly in the existing 256 KiB buffer. Small frames spanning buffers use a reusable scratch allocation. Large frames continue to stream through the checksum before replay allocates their keys. Replay stops at the first incomplete or invalid record and truncates the log at the last valid boundary.

### Compaction

Sort live pointers by log offset and read adjacent live records together in runs of up to 256 KiB. A larger record is read individually. Verify each record before writing its run to the replacement log. Sorting costs O(n log n) time and O(n) temporary pointers for n live keys. The existing key directory can be reused because only its offsets change.

Sync the replacement log, rename it, update the handles and offsets, then sync the directory. Errors before the rename preserve the original handles and offsets. A directory sync error after the rename leaves the handle reading the replacement log and blocks mutations until reopen. `compact_with_stats()` reports copy, file sync, and directory sync durations. The copy measurement includes sorting, validation, and flushing the output buffer.

## Validation

Run `cargo test --locked` and `PROPTEST_CASES=500 cargo test --locked --test differential`. The test suite exercises mixed batches, interrupted batch prefixes, sync failure, replay across buffer boundaries, and compaction order.

Run `cargo bench --locked --bench kv_benchmark`. Compare single-key throughput with batch sizes of 8 and 32 for both sync policies. Batch completion is measured after the input is available. The harness also reports point reads under warm and cache-controlled conditions, startup replay, and compaction of a roughly 112 MiB overwrite-heavy log.

### Benchmark setup

The release harness ran on an Apple M4 with a single caller, deterministic 16-byte keys, and 256-byte values. Each write workload used a fresh database. File sizes are the sum of logical file lengths while the engine is open. The tested dependencies were Fjall 3.1.13, redb 5.0.0, and bundled SQLite via rusqlite 0.43.0. [Benchmark harness](../../benches/kv_benchmark.rs) · [Dependency lockfile](../../Cargo.lock)

### Single-key engine comparison

The updated build ran 500 durable inserts per engine. Each insert synced or committed before the next insert.

| Engine and write settings | Records/s | p50 | p99 | Files (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Bitcask `SyncPolicy::Always` | 259 | 4.00 ms | 4.55 ms | 0.14 |
| Fjall `PersistMode::SyncData` after each insert | 251 | 4.00 ms | 4.37 ms | 64.00 |
| redb `Durability::Immediate`, one transaction per insert | 257 | 3.98 ms | 7.94 ms | 0.21 |
| SQLite WAL, `synchronous=FULL`, `fullfsync=ON` | 262 | 3.98 ms | 5.01 ms | 3.54 |

The buffered workload ran 50,000 single-key inserts per engine.

| Engine and write settings | Records/s | p50 | p99 | Files (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Bitcask `SyncPolicy::None` | 217,491 | 3.88 µs | 12.05 µs | 13.97 |
| Fjall default journal persistence | 339,257 | 2.58 µs | 7.04 µs | 64.00 |
| redb `Durability::None`, one transaction per insert | 66,138 | 14.26 µs | 17.71 µs | 17.00 |
| SQLite WAL, `synchronous=OFF` | 68,139 | 8.92 µs | 51.49 µs | 18.88 |

The point-read workload ran the same 50,000 random lookups against each engine's buffered-write dataset and checked the returned values.

| Engine | Lookups/s | p50 | p99 |
| --- | ---: | ---: | ---: |
| Bitcask | 791,110 | 1.17 µs | 2.33 µs |
| Fjall | 852,754 | 1.08 µs | 2.21 µs |
| redb | 1,256,218 | 708 ns | 1.50 µs |
| SQLite WAL | 260,582 | 3.71 µs | 5.92 µs |

### Bitcask batch writes

The batch workload measures Bitcask with input ready. The durable runs wrote 512 records per batch size. The buffered runs wrote 50,000.

| Sync policy | Records per batch | Records/s | Batch p50 |
| --- | ---: | ---: | ---: |
| `Always` | 8 | 2,202 | 3.97 ms |
| `Always` | 32 | 8,915 | 3.93 ms |
| `None` | 8 | 743,457 | 8.75 µs |
| `None` | 32 | 2,153,996 | 12.96 µs |

### Bitcask before and after

The paired release run compared the updated build with baseline `a12c35d` using the same 50,000-key compaction fixture. Startup times are medians of three opens per build.

| Workload | Baseline | With this change |
| --- | ---: | ---: |
| Durable single-key inserts | 257 records/s | 259 records/s |
| Buffered single-key inserts | 238,050 records/s | 217,491 records/s |
| Random point reads, p50 over 50,000 lookups | 1.42 µs | 1.17 µs |
| Bitcask cache-controlled point reads, p50 over 2,000 lookups | 85.95 µs | 85.06 µs |
| Compaction of a 112 MiB log | 69.90 ms | 27.60 ms |
| Warm startup replay of a 140 MiB log | 115.25 ms | 108.22 ms |
| Cache-controlled startup replay of a 140 MiB log | 206.33 ms | 196.55 ms |

The macOS cache-controlled workloads use fresh file clones and `F_NOCACHE`. Compaction spent 13.28 ms copying, 6.15 ms syncing the replacement file, and 3.88 ms syncing the directory. Setup, rename, and pointer updates contribute to the remaining elapsed time.

A separate seven-trial check alternated the old and new builds on 50,000 buffered single-key inserts and 50,000 warm reads. Median total write time was 174.9 ms before and 175.9 ms after. Median total read time was 56.4 ms before and 52.8 ms after.

### Buffer reuse follow-up

Single writes and batches share an encoding buffer. The store retains it between calls when its capacity is at most 64 KiB. `get_with_buffer()` lets a caller reuse its own buffer and borrow the verified value. It reads the record and checks its CRC on each hit.

A separate seven-trial release check used 50,000 operations per workload, 16-byte keys, and 256-byte values. Write trials alternated the builds. Read trials alternated the two read APIs on the updated build.

| Workload | Baseline median | With buffer reuse |
| --- | ---: | ---: |
| Buffered single-key inserts | 186.9 ms | 178.2 ms |
| Buffered inserts in batches of 32 | 23.88 ms | 22.53 ms |
| Warm random lookups | 64.77 ms | 63.71 ms |

In one full harness run, warm random-read p50 was 1.17 µs for `get()` and 1.00 µs for `get_with_buffer()`. The harness measured the reused-buffer path second.
