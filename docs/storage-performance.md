# Retained DAG storage performance

## Workloads and measurement

The engine benchmark uses the same scalar operations, key sequence, values and worker count in both modes. A write creates a context, emits the effect and flushes. Reads call `GetSnapshot` and verify the returned scalar. The resident workload asserts that it performed zero disk retrievals. Both read fixtures seed 64 writes on each of 64 keys and warm the snapshots before timing. The cold workload evicts all 64 and reclaims unreferenced vertices between sweeps. Each timed cold read must retrieve its retained DAG. Filesystem and ZFS caches stay warm. A first read from physical media may take longer.

Throughput divides completed operations by elapsed wall time through `SyncStorage`, including synchronous backpressure and final publication. Application latency measures the individual operation through its return. For the 262,144-operation workloads, the benchmark samples every fourth call per worker. Go allocation counters cover all goroutines during the timed interval. Percentiles and rates below are medians of run statistics. Setup, post-run value verification and explicit cold-fixture eviction are outside the timer. Cold reads include any persistence they trigger, fenced before the next sweep.

Outstanding requests and charged bytes include admitted work in flight in a worker. Each lane is sampled independently immediately before the final fence. The byte count is an admission charge, and Go heap usage includes additional objects. Every measured run asserts zero outstanding requests and bytes after the fence. Storage-enabled writes then evict the keys and verify their last values by reloading. Memory-only runs have no persistence work.

The reference machine is epsilon, an AMD Ryzen 9 7950X3D. The tests used eight Go scheduler threads, serial invocations, and a private directory on ZFS with `sync=standard`. The benchmark used ZFS-backed `TMPDIR`. Epsilon's normal `/tmp` is tmpfs. These runs measure a single-node engine with small scalar values. Remote delivery, wide transactions and sustained physical compaction have separate correctness tests.

[Engine benchmark](../effects/storage_bench_test.go) · [SQLite benchmark](../graphstore/sqlite_bench_test.go)

## Storage design decisions

Direct SQLite measurements came first. The benchmark pre-encodes highly compressible synthetic blocks, then applies a delta insert and manifest upsert per key. Each round ends after the FULL WAL commits of every affected container. This measures the commit component independently of engine execution, encoding and admission. Round latencies describe a durable batch.

On the development workstation, a single hot key at one logical write per commit delivered 125–136 writes/s. With 1,024 updates coalesced in each commit it delivered 203–215 thousand writes/s. For 64 keys with 1,024 writes per round, 41 dirty files delivered 71–73 thousand writes/s. Four files delivered 94–97 thousand at that batch size and 183–192 thousand with 2,048 writes per round. These results motivated separating admission lanes from physical sync domains.

Fresh stores use 256 FNV admission lanes and four physical commit containers. Engine key locks use 4,096 FNV slots and vertex ingestion uses 256 effect-identity stripes. Multiple keys in a container can share one WAL commit. A key with large data or a replacement generation uses the extent path with grouped file syncs. The retained-DAG delta encoding is common to both paths. The 2 ms collection interval and 512 KiB / 4,096 requests per lane are implementation choices. An idle lane accepts one oversized request. At saturation the caller waits. A 2 ms scheduling interval cannot guarantee a 20 ms power-loss window.

The previous per-key extent path, measured locally over 4,096 operations, took a median 575 µs/op for a single writer to one hot key, versus 6.29 µs/op memory-only. Across 64 keys the medians were 1,699 and 6.07 µs/op. The epsilon comparison below evaluates the revised design on its own hardware.

## Epsilon results

These measurements precede the removal of operation-level residency holds.

Four engine trials per mode alternated off/on and on/off order. Each write or resident trial executed 262,144 operations. Each cold trial executed 4,096 verified package reads. Each SQLite trial executed 128 durable rounds. The following are medians across trials.

| Workload / mode | Throughput ops/s (range) | p50 µs | p95 µs | p99 µs | B/op | allocs/op |
|---|---:|---:|---:|---:|---:|---:|
| hot-write/off | 223,799 (222,525–225,430) | 3.91 | 5.91 | 17.65 | 2,563 | 33 |
| hot-write/on | 181,850 (179,545–182,899) | 4.87 | 7.13 | 19.29 | 3,208 | 37 |
| spread-write/off | 216,320 (214,306–226,965) | 4.06 | 6.03 | 17.86 | 2,583 | 33 |
| spread-write/on | 154,301 (150,995–158,371) | 5.67 | 8.92 | 21.42 | 3,773 | 55 |
| parallel-write/off | 751,600 (615,391–769,463) | 5.67 | 31.06 | 91.50 | 2,584 | 33 |
| parallel-write/on | 419,346 (393,353–448,216) | 7.72 | 53.77 | 268.50 | 3,279 | 39 |
| resident-read/off | 14,976 (14,574–15,328) | 56.64 | 116.35 | 179.85 | 100,694 | 253 |
| resident-read/on | 15,408 (14,498–15,863) | 56.39 | 103.60 | 167.90 | 100,694 | 253 |
| ColdRead | 3,214 (2,931–3,410) | 280.85 | 504.85 | 708.55 | 276,168 | 1,426 |

| Storage-enabled workload | Throughput change vs memory | Pending requests (min–max) | Pending charged KiB (min–max) | Drain ms (min–max) |
|---|---:|---:|---:|---:|
| hot-write/on | -18.7% | 87–197 | 7.5–17.1 | 0.2287–0.4489 |
| spread-write/on | -28.7% | 637–910 | 56.4–80.6 | 2.4050–2.9610 |
| parallel-write/on | -44.2% | 529–2,183 | 46.8–193.4 | 0.9176–1.8360 |
| resident-read/on | +2.9% | 0–0 | 0.0–0.0 | 0.0003–0.0005 |
| ColdRead | — | 0–0 | 0.0–0.0 | 0.0001–0.0002 |

Memory-only runs had zero pending work. All modes finished with zero outstanding requests and zero charged bytes. The benchmark drains admitted work and the SQLite FULL WAL commits make it durable. SQLite may subsequently checkpoint WAL pages into its main database.

| SQLite logical keys | Writes/round | Dirty files | Durable logical writes/s | Round p50 ms | Round p99 ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 1 | 8,313 | 0.113 | 0.211 |
| 1 | 64 | 1 | 516,103 | 0.116 | 0.203 |
| 1 | 1024 | 1 | 8,080,432 | 0.117 | 0.203 |
| 64 | 64 | 41 | 62,760 | 0.976 | 1.691 |
| 64 | 1024 | 41 | 963,022 | 1.012 | 1.964 |
| 64 | 2048 | 41 | 1,927,676 | 1.001 | 1.756 |
| 64 | 1024 | 4 | 1,216,079 | 0.823 | 1.436 |
| 64 | 2048 | 4 | 2,257,463 | 0.885 | 1.739 |
| 64 | 1024 | 1 | 417,806 | 2.433 | 4.447 |

## Assessment

Resident-read throughput ranges overlapped, with identical allocation costs. The engine-cold read took about five times as long at p50 and allocated 2.7 times as many bytes as a storage-enabled resident read. That cost includes rebuilding engine state for the same seeded key.

All three write workloads miss the approximate 10% target. The largest regression is eight writers over 64 keys. Throughput fell 44.2% and p99 rose from 91.5 to 268.5 µs, about 2.9×. Serial spread writes incurred the largest additional allocation cost, about 1.2 KiB and 22 allocations per write. Hot writes added 645 bytes and four allocations per write. The improved write path removes the previous order-of-magnitude regression. It still needs work for latency-sensitive parallel writes.

The four-file SQLite calibration sustained 1.22 million pre-encoded logical updates/s at 1,024 writes/round on this host. That gives a reason to pursue further optimization within this architecture. Reusing prepared insert/upsert statements and reducing intermediates between admission, encoding and SQL are concrete candidates. The production worker also reads the manifest separately for each key batch. Removing redundant round trips or amortizing them across more ready keys could help spread writes. The synthetic SQL rate uses fixed, compressible data and deliberately formed batches. It does not establish a future engine throughput or a 10% overhead guarantee.

These results measure timed batches, including their final drain. They do not measure continuous multi-hour traffic, per-write time to durable completion, a physical-media-cold filesystem, or a universal power-loss bound. A queue snapshot counts requests and charged bytes at application completion; it does not measure the peak or the oldest queued request. Periodic latency sampling can favor particular keys in the round-robin workloads.

[All 36 engine samples](storage-performance-samples.csv) · [Architectural review and correctness evidence](larger-than-ram-storage.md)

### Reproduction

Use a fresh benchmark directory on the filesystem under test. For each workload and mode, run the corresponding Go benchmark once per trial, alternating which mode runs first. Use one process at a time. Example commands for a writable ZFS scratch directory:

```sh
export TMPDIR="$PWD" GOMAXPROCS=8
go test ./graphstore -run='^$' -bench='^BenchmarkSQLiteCommit$' -benchtime=128x -count=3
go test ./effects -run='^$' -bench='^BenchmarkStorage$/^parallel-write$/^on$' -benchtime=262144x -benchmem
go test ./effects -run='^$' -bench='^BenchmarkStorageColdRead$' -benchtime=4096x -benchmem
```
