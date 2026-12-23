# Epsilon storage measurements

## Which policy to use

**I would use immediate dispatch as the default for protected writes.** It still groups work arriving during an active commit. At 10k offered writes/s across 64 keys it delivered essentially the same throughput as bounded gathering, with 2.49 ms p99 versus 4.47 ms. Bounded gathering did accept all 60,000 offers across the two runs. Immediate dispatch missed 13 at the generator. On one hot key immediate dispatch also completed more writes, 8,442/s versus 7,764/s, although both fell short of 10k/s.

Bounded gathering improved 64-key throughput by about 2–3% at the higher offered loads. At 100k/s that meant 45.7k completed/s versus 44.6k/s. The earlier fixed-delay run reached 52.8k/s there and had the strongest measured overload throughput, at the cost of limiting an isolated writer to 423/s. The fixed-delay and bounded variants were measured in separate series with a common immediate-dispatch comparison.

**For a requirement to absorb 50–100k protected writes/s, all three fall short in these tests.** Healthy two-peer throughput with the disk tier enabled was 124.6k/s. These dispatch choices matter when replication has degraded and writes require local durability. Immediate dispatch is the build default. Set `BoundedBatchingEnabled = true` in `internal/graphstore/dispatch.go` and rebuild to compare bounded gathering on application traces. The recommendation above weighs the measured latency cost against the small throughput gain in two short runs per variant.

## Bounded batching

The first batch on an idle container starts immediately. Overlapping work shares a deadline set by the first waiting offer. Either 32 offers or 64 KiB of request charges can release the group before 2 ms. A queued update for the same key counts toward early release. The physical writer still groups SQLite commits and synchronizations. The deadline limits intentional gathering, and device or scheduling delays can extend the write latency.

On epsilon, serial protected writes averaged 5,268/s, with 178 µs median and 355 µs p99. Immediate dispatch in the paired runs averaged 5,340/s. The fixed-delay implementation previously measured 423/s.

The dispatch series paired the immediate and bounded implementations in immediate, bounded, bounded, immediate order. Each load sample used 128 application writers, a 128-request generator queue, three seconds of scheduled offers, and a final drain and durable-frontier check. Results are the mean of two runs. p99 includes waiting since scheduled arrival for successful writes. Both configurations used the same physical durability settings. The CSV labels immediate dispatch as `wake`, and the 32-offer threshold as `window`. [All individual samples](epsilon-batching.csv)

| Protected keys | Offered/s | Immediate completed/s | Bounded completed/s | Bounded offers rejected at generator | Bounded p99 ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 10,000 | 8,442 | 7,764 | 21.3% | 64.97 |
| 1 | 50,000 | 7,680 | 7,680 | 84.3% | 81.18 |
| 1 | 100,000 | 7,736 | 7,774 | 92.1% | 80.36 |
| 64 | 10,000 | 9,996 | 9,993 | 0.0% | 4.47 |
| 64 | 50,000 | 37,560 | 38,296 | 23.3% | 9.45 |
| 64 | 100,000 | 44,624 | 45,736 | 54.2% | 8.87 |

A second paired series compared thresholds of 32 and 128 offers, in 128, 32, 32, 128 order. Both retained the 2 ms deadline and 64 KiB charge threshold. The larger threshold failed to recover the earlier fixed-timer result for one hot key under a 100k/s offer. We kept the 32-offer threshold. Every admitted write completed and final frontiers verified in both series. Generator rejections measure the offered load these configurations could not absorb.

## Earlier comparison of immediate and fixed-delay dispatch

The original 12.9k ops/s was a single synchronous SafeMode writer on one key. On the same epsilon setup, 64 concurrent writers over 64 subscribed keys completed 130,560 ops/s with disk disabled and 124,621 ops/s with disk enabled. The two-node loopback QUIC test verified all 64 final values at the receiver. The enabled run averaged 1.28 ms p99.

A 2 ms timer delayed the first storage dispatch for an idle lane. A single protected writer repeatedly returned the lane to idle. Removing the timer changed serial throughput from 423 to 5,340 writes/s, median latency from 2.346 ms to 0.176 ms and p99 from 2.540 ms to 0.351 ms. SQLite still used FULL synchronization. Active-key coalescing and grouped commits remain enabled.

For the offered-load test, 128 writers receive requests from a bounded queue of 128. Each sample offers three seconds of writes at a fixed wall-clock rate, counts offers rejected at the generator, drains admitted writes and verifies all final durable frontiers. Latency runs from scheduled arrival through durable completion for successful offers. The controlled engine fixture protects every key and exercises local publication and durability. The healthy QUIC measurements above use real peers. Rates below are means of two runs per configuration on epsilon, in delayed, immediate, immediate, delayed order. These short samples identify overload and scheduling effects. [Individual samples](epsilon-dispatch.csv)

| Protected keys | Offered/s | Completed/s, delayed | Completed/s, immediate | Offers rejected, immediate | p99 ms, immediate |
|---:|---:|---:|---:|---:|---:|
| 1 | 10,000 | 8,022 | 9,310 | 6.4% | 47.53 |
| 1 | 50,000 | 9,488 | 7,594 | 84.5% | 84.13 |
| 1 | 100,000 | 36,432 | 7,598 | 92.3% | 80.61 |
| 64 | 10,000 | 9,992 | 9,999 | 0.0% | 1.01 |
| 64 | 50,000 | 40,088 | 38,516 | 22.8% | 9.60 |
| 64 | 100,000 | 52,816 | 45,018 | 54.9% | 8.87 |

At 10k/s across 64 keys, both immediate-dispatch runs accepted all 30,000 offers. At higher offered loads the timer sometimes allowed larger groups to accumulate. Immediate dispatch lost throughput under heavy contention, most visibly at 100k/s on one key. The tests did not isolate that high-load regression to a particular lock or storage stage. All admitted application writes completed in these samples, with zero storage skips. Generator rejections are lost offered capacity.

## Earlier measurements with delayed dispatch

The remaining tables and original CSV describe the build before the dispatch change.

The accompanying [CSV](epsilon.csv) contains 153 individual samples. Tables use arithmetic means across repeated runs.
Each latency percentile comes from individual operations within one run. The tables average those measured percentiles.
Two repeats are descriptive and give no confidence interval.

Epsilon used a Ryzen 9 7950X3D with 32 logical CPUs and 124 GiB RAM, Linux 6.18.62-1-lts and mirrored Samsung
MZQL21T9HCJR NVMe drives. The temporary directories were on zroot/ROOT/arch with ZFS sync=standard, compression=zstd,
dedup=off and 128 KiB records. No filesystem durability settings were changed. Go 1.27.2 linux/amd64 test binaries were
built locally and checksum-verified on epsilon. GOMAXPROCS=8, GOGC=100 and GOMEMLIMIT=12GiB. SQLite used FULL
synchronization. Ordinary on/off workloads ran in off, on, on, off order. Cold and policy cases each ran twice.

The real two-peer workload averaged 12,659 writes/s with memory only and 12,886 with the tier enabled. The controlled
healthy and restored workloads recorded zero process write bytes during foreground ingestion. Requiring a local durable
commit for a degraded key reduced single-writer throughput to 422 writes/s with 2.58 ms p99. Deliberately failing
storage produced a durability error on every protected write and zero such errors on healthy writes.

At 400 KiB, end-to-end throughput including the explicit checkpoint was 888–1,001 MiB/s across the three write shapes.
Retaining 800 MiB on the hot key took approximately 2.4 GiB RSS at the post-checkpoint sample. The ample-memory
throughput test therefore illustrates a real working-memory cost of forming a large single-key projection. The separate
restart test measures aggregate capacity under a small engine-owned budget.

With a 400 KiB background writer sustaining 124 MiB/s, unrelated small writes had 19.9 µs p99, up from 18.0 µs with a
48-byte background writer. Concurrent resident reads had 7.70 µs p99, up from 5.59 µs. These measurements cover one
synchronous background writer. Saturation from many concurrent diskside writers remains unmeasured in this interference
comparison.

## Replication and policy

The replicated resident benchmark runs two local QUIC peers in SafeMode, verifies the receiving peer’s final application
value, and times only foreground writes. The phase benchmarks use controlled membership and progress samples on one
engine to isolate the policy cost from network latency. Capacity explicitly persists, evicts, reclaims and reloads the
same growing key. The failure cases inject one sticky physical worker error before timing. Application errors count
already committed writes whose local durability could not be confirmed.

| Workload                 | ops/s   | p50 µs | p95 µs | p99 µs | B/op    | allocs/op | Foreground write bytes | Application errors |
|--------------------------|---------|--------|--------|--------|---------|-----------|------------------------|--------------------|
| Two QUIC peers, disk off | 12,659  | 75.8   | 98.3   | 141    | 13,588  | 194       | —                      | —                  |
| Two QUIC peers, disk on  | 12,886  | 75.2   | 93.9   | 122    | 13,590  | 196       | —                      | —                  |
| healthy                  | 244,732 | 3.41   | 6.01   | 19.4   | 2,521   | 32.0      | 0.00                   | 0.00               |
| degraded                 | 422     | 2,356  | 2,444  | 2,582  | 6,852   | 126       | 10,887,288             | 0.00               |
| restored                 | 264,058 | 3.01   | 5.79   | 21.9   | 2,521   | 32.0      | 0.00                   | 0.00               |
| failed-healthy           | 282,153 | 2.73   | 5.78   | 17.0   | 2,522   | 32.0      | 0.00                   | 0.00               |
| failed-degraded          | 262,833 | 2.99   | 5.80   | 18.1   | 3,026   | 43.0      | 0.00                   | 8,192              |
| capacity                 | 324     | 3,028  | 3,800  | 4,078  | 418,346 | 3,824     | 2,636,456              | 0.00               |

## Resident operations and explicit checkpoints

The ordinary writer uses one standalone engine. The four small writer shapes use 48-byte payloads. Disjoint and
contended runs use eight writers. Large hot and spread use one writer over one and 32 keys respectively. Parallel uses
four writers and 32 keys. Large values come from a seeded pool of pseudorandom buffers, cloned into each application
effect. The compressible control uses zeros. At 400 KiB the ordinary runs process 800 MiB of application input per
sample.

Foreground throughput ends when writers return. End-to-end throughput includes the final explicit checkpoint and its
drain. The checkpoint deliberately saves the working set, including healthy resident writes that had no reason to reach
disk during ingestion. Physical verification after the timer reads every key, checks its frontier and retained resident
coverage, and compares stored envelopes against available immutable effects. Reclamation can supersede earlier input.
Input MiB/s measures application input divided by elapsed time and does not certify that each superseded byte reached
disk.

| Workload          | Off foreground ops/s | On foreground ops/s | Change | On incl. checkpoint ops/s | On input MiB/s incl. checkpoint | On p50 / p95 / p99 µs   | On checkpoint ms |
|-------------------|----------------------|---------------------|--------|---------------------------|---------------------------------|-------------------------|------------------|
| small-hot         | 243,874              | 237,346             | -2.7%  | 183,298                   | 8.39                            | 3.57 / 5.87 / 18.7      | 124              |
| small-spread      | 239,096              | 230,604             | -3.6%  | 126,160                   | 5.78                            | 3.67 / 5.96 / 19.8      | 359              |
| small-disjoint    | 766,725              | 763,042             | -0.5%  | 196,008                   | 8.97                            | 5.25 / 35.2 / 112       | 379              |
| small-contended   | 595,794              | 597,544             | +0.3%  | 269,044                   | 12.3                            | 7.14 / 42.7 / 117       | 204              |
| resident-read     | 311,826              | 327,568             | +5.0%  | 327,532                   | —                               | 2.56 / 4.63 / 7.39      | 0.01             |
| 4096-hot          | 183,354              | 190,962             | +4.1%  | 77,690                    | 303                             | 4.19 / 7.12 / 20.7      | 500              |
| 4096-spread       | 186,774              | 167,018             | -10.6% | 72,942                    | 285                             | 5.14 / 9.20 / 19.9      | 506              |
| 4096-parallel     | 415,338              | 427,326             | +2.9%  | 96,519                    | 377                             | 5.99 / 19.6 / 83.8      | 525              |
| 65536-hot         | 67,529               | 66,796              | -1.1%  | 10,556                    | 660                             | 9.73 / 31.0 / 119       | 654              |
| 65536-spread      | 63,916               | 64,210              | +0.5%  | 9,325                     | 583                             | 10.9 / 42.5 / 104       | 751              |
| 65536-parallel    | 112,982              | 106,931             | -5.4%  | 9,982                     | 624                             | 22.7 / 113 / 243        | 744              |
| 409600-hot        | 15,366               | 15,144              | -1.5%  | 2,562                     | 1,001                           | 57.9 / 128 / 160        | 664              |
| 409600-spread     | 14,848               | 14,910              | +0.4%  | 2,274                     | 888                             | 57.7 / 122 / 233        | 763              |
| 409600-parallel   | 19,876               | 17,862              | -10.1% | 2,272                     | 888                             | 195 / 408 / 603         | 787              |
| 1048576-hot       | 6,878                | 6,894               | +0.2%  | 803                       | 803                             | 154 / 184 / 283         | 1,126            |
| 1048576-spread    | 7,056                | 6,362               | -9.8%  | 922                       | 922                             | 154 / 197 / 675         | 950              |
| 1048576-parallel  | 8,130                | 7,348               | -9.6%  | 912                       | 912                             | 517 / 977 / 1,268       | 984              |
| 16777216-hot      | 473                  | 477                 | +0.8%  | 57.5                      | 920                             | 2,342 / 2,593 / 3,184   | 979              |
| 16777216-spread   | 491                  | 476                 | -3.0%  | 61.6                      | 986                             | 2,326 / 2,760 / 3,576   | 904              |
| 16777216-parallel | 514                  | 496                 | -3.5%  | 54.1                      | 866                             | 7,967 / 11,036 / 15,006 | 1,060            |
| mixed             | 61,551               | 1,272               | -97.9% | 1,242                     | 121                             | 6.21 / 3,206 / 3,346    | 76.9             |
| mixed-control     | 436,969              | 1,685               | -99.6% | 1,633                     | 0.07                            | 4.86 / 2,398 / 2,454    | 77.8             |
| active-read       | 26,580               | 1,184               | -95.5% | 1,184                     | 347                             | 3,274 / 3,664 / 3,995   | 0.01             |
| compressible      | 23,228               | 20,236              | -12.9% | 3,872                     | 1,512                           | 181 / 379 / 533         | 428              |
| reclaim           | 15,220               | 16,886              | +10.9% | 16,647                    | 6,502                           | 48.2 / 112 / 221        | 6.94             |
| paced-reclaim     | 14,941               | 477                 | -96.8% | 477                       | 186                             | 64.8 / 16,399 / 17,106  | 0.00             |
| resident-400k     | 93,250               | 96,066              | +3.0%  | 96,028                    | —                               | 9.84 / 12.0 / 16.1      | 0.01             |

## I/O sharing, cold reads and reclamation

In mixed and mixed-control, one writer waits for its per-key storage batch on each write. The other three writers use
48-byte values on disjoint keys. Their individual p99 is the latency of interest for interference. Active-read uses one
resident reader while three writers wait for physical batches. Cold-read includes snapshot reconstruction and value
comparison. Hydrate measures just package loading. Both exclude explicit eviction and deferred reclamation from the
timer. OS and ZFS caches remain enabled.

| Workload with storage | ops/s incl. drain | p50 / p95 / p99 µs     | Small or reader p99 µs | Package reads | B/op       | allocs/op |
|-----------------------|-------------------|------------------------|------------------------|---------------|------------|-----------|
| mixed-control         | 1,633             | 4.86 / 2,398 / 2,454   | 76.6                   | 0.00          | 4,280      | 58.0      |
| mixed                 | 1,242             | 6.21 / 3,206 / 3,346   | 78.6                   | 0.00          | 419,093    | 94.0      |
| active-read           | 1,184             | 3,274 / 3,664 / 3,995  | 11.1                   | 0.00          | 1,250,532  | 209       |
| resident-read         | 327,532           | 2.56 / 4.63 / 7.39     | —                      | 0.00          | 4,223      | 41.0      |
| resident-400k         | 96,028            | 9.84 / 12.0 / 16.1     | —                      | 0.00          | 4,210      | 41.0      |
| cold-read             | 19,284            | 48.7 / 66.7 / 99.3     | —                      | 4,096         | 9,830      | 144       |
| cold-400k             | 7,154             | 126 / 202 / 271        | —                      | 2,048         | 837,299    | 152       |
| hydrate-400k          | 7,914             | 116 / 182 / 260        | —                      | 2,048         | 832,082    | 103       |
| cold-16m              | 270               | 3,624 / 4,058 / 5,067  | —                      | 128           | 33,573,973 | 162       |
| hydrate-16m           | 346               | 2,789 / 3,601 / 3,992  | —                      | 128           | 33,568,693 | 113       |
| reclaim               | 16,647            | 48.2 / 112 / 221       | —                      | 0.00          | 827,638    | 66.5      |
| paced-reclaim         | 477               | 64.8 / 16,399 / 17,106 | —                      | 0.00          | 3,762,896  | 568       |

The fixed-count mixed tests allow the fast small writers to finish early. A second workload keeps a background writer
active from before the measurement until all 400,000 foreground operations complete. Each background update waits for
its own durable publication. The concurrent commit count excludes the warm-up and any last commit finishing after the
foreground interval. Both key frontiers are checkpointed at the end and the background frontier is verified. Foreground
ops/s excludes this final explicit checkpoint.

| Background bytes / foreground operation | Foreground ops/s | p50 / p95 / p99 µs | Completed concurrent commits | Background input MiB/s | Failures / skips |
|-----------------------------------------|------------------|--------------------|------------------------------|------------------------|------------------|
| 48/read                                 | 379,616          | 2.38 / 3.67 / 5.59 | 442                          | 0.02                   | 0.00 / 0.00      |
| 48/write                                | 214,252          | 4.06 / 6.29 / 18.0 | 796                          | 0.02                   | 0.00 / 0.00      |
| 409600/read                             | 339,142          | 2.60 / 4.47 / 7.70 | 370                          | 122                    | 0.00 / 0.00      |
| 409600/write                            | 196,744          | 4.39 / 7.14 / 19.9 | 645                          | 124                    | 0.00 / 0.00      |

Unpaced reclamation requests a state snapshot every eight writes, so much of its input can be superseded in RAM before
the final checkpoint. Paced reclamation checkpoints each group before compaction and checks the covered frontier. A
second checkpoint follows compaction. The resulting footprint includes reusable capacity. Apparent file size can remain
at its high-water mark.

| Storage-on workload | Process writes / input | Apparent MiB | Allocated MiB | Engine resident MiB | Go heap MiB | RSS MiB | Pending before fence | Skipped | Unverified keys / fences |
|---------------------|------------------------|--------------|---------------|---------------------|-------------|---------|----------------------|---------|--------------------------|
| small-hot           | 1.09                   | 5.29         | 0.01          | 183                 | 195         | 251     | 0.00                 | 0.00    | 0.00 / 0.00              |
| small-contended     | 1.44                   | 6.88         | 0.01          | 208                 | 268         | 317     | 0.00                 | 0.00    | 0.00 / 0.00              |
| 409600-hot          | 1.00                   | 802          | 0.01          | 804                 | 2,042       | 2,407   | 0.00                 | 0.00    | 0.00 / 0.00              |
| 409600-spread       | 1.00                   | 804          | 0.01          | 804                 | 1,308       | 1,837   | 0.00                 | 0.00    | 0.00 / 0.00              |
| 409600-parallel     | 1.00                   | 804          | 0.01          | 804                 | 1,498       | 1,807   | 0.00                 | 0.00    | 0.00 / 0.00              |
| 16777216-hot        | 1.00                   | 1,025        | 605           | 1,024               | 2,293       | 3,175   | 0.00                 | 0.00    | 0.00 / 0.00              |
| mixed               | 1.05                   | 404          | 313           | 407                 | 578         | 652     | 0.00                 | 0.00    | 0.00 / 0.00              |
| compressible        | 0.00                   | 2.57         | 0.03          | 804                 | 1,419       | 1,918   | 0.00                 | 0.00    | 0.00 / 0.00              |
| reclaim             | 0.00                   | 4.23         | 0.01          | 3.81                | 64.3        | 108     | 0.00                 | 0.00    | 0.00 / 0.00              |
| paced-reclaim       | 3.52                   | 13.8         | 12.4          | 3.81                | 41.1        | 105     | 0.00                 | 0.00    | 0.00 / 0.00              |

Linux process write_bytes includes filesystem metadata, WAL and device-accounted writes. ZFS compression, delayed
allocation and mirroring prevent interpreting it as NAND write amplification. Allocated size uses st_blocks at the end
of the checkpoint and can lag apparent size. Memory is a point sample after the timed work. Allocations and B/op include
measured checkpoint work. The CSV also contains pending admission bytes, skips, physical failures and coverage checks
for individual runs.

## Streaming eviction on epsilon

One resident key retained a chain of 400 KiB incompressible values. The first eviction request scheduled a physical
build. After the store drained, eviction released resident ownership and a cold read recovered the final value.
The table reports the largest sampled increase in live Go heap above the resident baseline. The benchmark forced GC
and sampled every ten application records during traversal. It does not measure instantaneous allocation peaks, RSS,
or read-side workspace. The governor was stopped to isolate the eviction. The 2 GiB case used an 8 GiB Go soft limit.

| Retained application payload (MiB) | Extra sampled live heap (MiB) |
|---:|---:|
| 15.62 | 4.005 |
| 62.50 | 4.397 |
| 250 | 4.450 |
| 2,048 | 4.740 |

Separate throughput runs used ordinary GC. Two 800 MiB hot-key runs, including the final checkpoint, completed at
1,038 and 1,012 MiB/s of application input. The single-record physical replacement calibration (64 operations, three
runs) gave medians of 350 MiB/s at 400 KiB and 893 MiB/s at 16 MiB. These measurements used the streaming writer
before the final removal of the slice-based input option used by the single-record calibration. The engine benchmark
used the record emitter throughout.

## Physical calibration

Replacement writes measure the package store directly, including its completion. The SQLite test isolates grouped inline
publication using four containers and 64 keys.

| Benchmark                                     | iterations/run | ms/op | MiB/s | B/op       | allocs/op |
|-----------------------------------------------|----------------|-------|-------|------------|-----------|
| PhysicalReplace/4096                          | 64             | 3.05  | 1.28  | 35,101     | 350       |
| PhysicalReplace/65536                         | 64             | 3.25  | 19.2  | 85,844     | 347       |
| PhysicalReplace/409600                        | 64             | 3.33  | 117   | 429,822    | 346       |
| PhysicalReplace/1048576                       | 64             | 3.64  | 275   | 1,068,847  | 347       |
| PhysicalReplace/16777216                      | 64             | 17.7  | 903   | 16,797,680 | 347       |
| SQLiteCommit/keys=64/writes=1024/containers=4 | 200            | 1.03  | —     | —          | —         |

The grouped SQLite run sustained 995,354 logical writes/s. Individual rounds committed 1,024 writes with p50 0.96 ms and
p99 1.80 ms.

Across 64 storage-enabled engine samples, verification reported 0 unverified final keys and 0 unverified paced fences.
These samples recorded 0 physical worker failures and 0 skipped opportunities. Failures and abandoned admissions in the
deliberately failed policy benchmark are reported separately in the CSV.

The main matrix used engine binary SHA-256 `6a24739b5478d4066f8798a5163c311ce5f19ae4f48f31238b5870ca7b72bf6a`, QUIC
binary `191c5ff0bdbfc9b241457e717fb4f6efe47358fdcfa2ba95cb9969e06fcd9a24`, and physical binary
`18f1ce0aecdc64fa9ac958377c678532b21e6266d63cae99022247b4a71038f4`. The supplemental interference binary was
`985569fbbb010a370c1700cf9b8c7987822ff9fcb6919abd82859b98ba4c1d3e`. A subsequent one-condition change lets discovery
advertise an existing cold frontier after a writer failure. It has a focused regression test. None of the timed
workloads requested cold discovery from a node with a failed writer.
