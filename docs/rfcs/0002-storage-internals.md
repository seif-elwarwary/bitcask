# RFC 0002 — How Bitcask storage works

*Implementation walkthrough.*

## Storage model

Open each database directory with one Bitcask instance at a time. Its authoritative file, `data.log`, holds values, older versions, and delete records. The in-memory key directory maps each live key to a `LogPointer` containing the record's byte offset and encoded length. The read handle supports positioned I/O, while the writer's cursor and `write_offset` track where the next append begins. The index is rebuilt from the log on every open. [Engine state](../../src/bitcask.rs) · [Open and replay](../../src/bitcask/recovery.rs)

A record consists of a 21-byte header followed by the key and value. The header stores an IEEE CRC32, a timestamp in milliseconds, two 32-bit lengths, and a flag for a value or a tombstone. Integers are little-endian. The checksum covers everything after the checksum field, including the lengths and payload. Replay resolves overwrites by log order. The engine takes the timestamp before encoding each single mutation or batch. [Record layout](../../README.md#record-format) · [Encoder and validator](../../src/entry.rs)

## Writes and batches

1. `set()` builds a value record. `delete()` appends a tombstone for a live key. The encoder checks that the frame length fits in a `u32`, reserves space, writes the header and payload, and fills in the checksum over that frame.
2. The writer calls `write_all()` on the encoded bytes. This handles short writes. Under `SyncPolicy::Always`, the writer also calls `sync_data()` and waits for success. Under `SyncPolicy::None`, the OS is responsible for writing dirty pages back.
3. After those steps succeed, the engine advances `write_offset` and applies the index update. An overwrite replaces the pointer. A tombstone removes it. An append or sync error blocks further mutations on the handle while reads can still use the previous index. On reopen, the log determines which complete records are visible.

`write_batch()` encodes the whole input into one buffer, with one timestamp and a separate CRC per record. It stages each key's relative offset or deletion as it encodes. The append shares one `write_all()` call and, under `Always`, one sync. After success, the engine adds the batch's starting offset to the staged pointers and applies the updates in input order. A delete in a batch emits a tombstone even for an absent key. An empty batch performs no append or sync. Recovery can retain a valid prefix of an interrupted batch because each frame is independently replayable.

Single writes and batches reuse the same encoding buffer allocation. The engine clears it after the operation and keeps it for a later call when its capacity is at most 64 KiB. Large frames and batches can grow the buffer for the current operation. Staging uses memory proportional to the encoded batch and the pending index updates. [Write path](../../src/bitcask.rs) · [Performance results](0001-storage-performance.md#bitcask-batch-writes)

### Example log

Suppose two calls set `a = "one"` and `b = "two"`. A later batch sets `a = "x"` and deletes `b`. The bytes are laid out like this.

| Offset | Encoded bytes | Record |
| ---: | ---: | --- |
| 0 | 25 | Set `a = "one"` |
| 25 | 25 | Set `b = "two"` |
| 50 | 23 | Set `a = "x"` |
| 73 | 22 | Delete `b` |

After the batch succeeds, the index points `a` at offset 50 and has no entry for `b`. The next append starts at offset 95. If an interruption leaves the new value complete and the tombstone partial, replay keeps the new `a` and the old `b`, truncates at offset 73, and resumes appending there.

## Point reads

A miss ends at the key directory. A hit uses the pointer to read exactly one frame at its byte offset, without moving the writer's cursor. The validator checks the CRC, flag, and encoded length before the read path exposes the value bytes.

| API | What the caller receives | Buffer behavior |
| --- | --- | --- |
| `get()` | An owned `Vec<u8>` | Reads into a fresh frame buffer. If the value occupies at least half the frame, moves it to the front and reuses that allocation. For a smaller value, copies the value into its own allocation and drops the frame buffer. |
| `get_with_buffer()` | A slice borrowed from the caller's buffer | Resizes the supplied buffer as needed, reads the entire frame into it, and returns the value range directly. Clears the buffer on a miss or an error. |

The borrowed slice remains valid while the caller holds the buffer borrow. Use the same buffer for the next lookup after releasing the slice. Both APIs perform positioned I/O and verify the frame on a hit. A warm OS page cache can supply the bytes, while buffer reuse saves the per-read allocation and the copy into an owned return value. [Point-read implementation](../../src/bitcask.rs) · [Buffer reuse results](0001-storage-performance.md#buffer-reuse-follow-up)

## Open and recovery

`open()` creates any missing directory entries, syncing their parents. It discards a leftover `data.log.tmp`, opens or creates the authoritative log, and opens a separate read handle. It syncs a newly created log and its directory entry. A durable reopen also syncs the database directory to cover a prior creation or rename whose directory sync failed.

Replay scans from the first frame and advances the last valid byte offset only after validating a frame and applying its index change. Before reading the payload, it checks that the header's lengths fit in a record and that the calculated end is within the file. It then selects a read path based on the frame's layout.

| Frame layout | Validation and indexing |
| --- | --- |
| Entire frame already buffered | Verify directly in the 256 KiB replay buffer and copy out the key. |
| Small frame crosses a buffer boundary | Assemble it in a reusable scratch buffer, then verify and copy out the key. |
| Frame larger than 256 KiB | Stream the checksum through the replay buffer. After validation, allocate the key and read it by offset. |

A value record updates the index and a tombstone removes its key. The first incomplete or invalid frame ends replay. The engine truncates the entire suffix at the last valid offset, syncs the repaired file, and seeks the writer to that boundary. Other read I/O errors are returned to the caller. Replay reads and checks the log payloads even though the index only retains keys and pointers. Consequently, old versions and tombstones contribute to startup work until compaction reclaims them. [Open and replay](../../src/bitcask/recovery.rs) · [Recovery tests](../../tests/corruption_and_crash.rs)

## Compaction

Compaction holds mutable access to the store while it creates `data.log.tmp` in the same directory. It collects the existing live pointers and sorts them by old offset so it can copy in log order. Adjacent frames are read together in runs of up to 256 KiB. A larger frame gets its own read. Every frame in a run is validated before the bytes are copied into the buffered output. The engine reuses the key directory and changes the offsets after the rename.

The replacement follows this order.

1. Drain the output buffer and sync the temporary file.
2. Open a read handle for the temporary file and rename it over `data.log`.
3. Switch both handles to the new file, assign new offsets in copy order, and set the next append offset to the output length.
4. Sync the database directory so the rename is durable.

An error before the rename leaves the original handles and offsets authoritative. If the directory sync fails after the rename, the open handle reads through the replacement file and blocks further mutations until reopen. In the example above, successful compaction leaves just the 23-byte `a = "x"` record at offset 0. The previous versions and the tombstone have no live pointers and are left out of the copy. [Compaction implementation and failure test](../../src/bitcask/compaction.rs)

## What affects performance

| Workload | Work on the timed path |
| --- | --- |
| Durable append | Encoding, appending, and waiting for the sync. A ready batch spreads one sync across several mutations. |
| Buffered append | Encoding, copying into the kernel, and updating the key directory. Buffer reuse saves allocation. Growing the log still has a filesystem cost. |
| Point read | A hash lookup, then a positioned read and CRC on a hit. Borrowing the value from a reused buffer saves allocation and value movement. |
| Reopen | Sequentially reading and checking the valid log prefix, then rebuilding pointers. |
| Compaction | Sorting live pointers, reading and verifying their frames, writing the replacement, and syncing the replacement and its directory. `compact_with_stats()` reports the copy and both sync times. |

The cross-engine benchmark times one mutation per call and reuses a redb read transaction for its point-read workload. Fjall can serve this workload from its memtable, and redb can return a borrowed value from cached B-tree pages. Bitcask's batch benchmark measures calls with input already available. The reported values apply to the tested dataset and cache conditions. [Benchmark harness](../../benches/kv_benchmark.rs) · [Measured results and settings](0001-storage-performance.md#benchmark-setup)
