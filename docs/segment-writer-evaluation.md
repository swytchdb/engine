# Segment writer evaluation

The new local graph store packs independently owned graphs into 64 MiB target
segments. It preserves graph delta encoding and engine hooks, with a new
checksummed container and authoritative manifest. One channel-ordered writer
performs data writes; a separate worker completes flushes and manifest
publication. Write admission does not wait for periodic flush completion.

## Reproducing the sustained writer workload

The opt-in harness exercises 20 producers with a 50/25/20/5 percent mix of
256 B, 1.5 KiB, 4 KiB and 64 KiB payloads. Hot updates submit two hook records;
cold keys submit four, including subscription and frontier publication. It
samples publication/durability with 100 ms Barrier/Sync probes, includes final
Sync in completed throughput, closes/reopens the store and verifies sampled
final graphs. These are writer measurements, not Redis request benchmarks or
end-to-end engine throughput.

```sh
GOMAXPROCS=4 WRITER_SUSTAIN=1 WRITER_SUSTAIN_SECONDS=10 \
  WRITER_SUSTAIN_MAX_OPS=2000000 WRITER_LAB_SCENARIO=hot \
  go test ./graphstore -run '^TestWriterSustained$' -count=1 -v -timeout=180s
```

Use `cold`, `warm`, or `mixed` for `WRITER_LAB_SCENARIO`. Set
`WRITER_SUSTAIN_CPU_PROFILE` to a filename to profile only producer work and
final drain, excluding verification. Run candidates serially on the same
filesystem; during development all substantial jobs used one `flock` file.
The JSON output distinguishes admission rate, completed rate, final drain,
queue charges, conservative durability lag, allocation, and file count. Ensure
`cap_reached` is false when comparing runs intended to have equal duration.

## Local evidence (2026-11-12)

Environment: Linux/WSL2, ext4 under `/tmp`, four Go execution threads. This is
not epsilon's tmpfs. Interleaved four-second runs used identical workloads and
included final durable drain; none reached the 800,000-operation cap.

The selected writer coalesces available work up to 32 requests or 64 KiB,
without an artificial delay. An individual oversized record can exceed the
byte target. Readers see new heads only after the corresponding writes succeed.

| Workload | Individual writes, ops/s | Batched writes, ops/s | Admission p99, individual → batched |
| --- | ---: | ---: | ---: |
| Hot, repeat 1 | 38,172 | 41,435 | 1.325 → 1.093 ms |
| Hot, repeat 2 | 45,984 | 50,342 | 1.160 → 1.011 ms |
| Cold, repeat 1 | 24,824 | 35,818 | 2.256 → 1.779 ms |
| Cold, repeat 2 | 25,128 | 38,820 | 2.075 → 1.705 ms |

These are logical operations: hot uses two writer requests per operation and
cold uses four. The 100k logical-writes/s target is **not demonstrated**.
Batching improved completed throughput and admission p99 in all four pairs,
but the hot runs required **1.46–2.09 seconds of final durable drain** (cold:
69–202 ms). Faster admission must not be described as completed storage work.
Two repeats establish a direction, not a production capacity or tail-latency
guarantee. Post-timing reopen verification sampled at least 40 keys per run.
The condensed measurements, parameters and source hashes are in
[segment-writer-results.json](segment-writer-results.json).

Before batching, a measured-phase CPU sample attributed about 29.7 percent
cumulative time to file Write, 2.9 percent to allocation Fstat, and 4.2 percent
to the flush worker. This motivated bounded coalescing of available requests.
A larger 128-request / 256 KiB variant regressed admission p99 in one hot
comparison. Review also caught an overdue-flush flag that accidentally disabled
coalescing while Sync was pending. The corrected small-batch diagnostic measured
about 14.4 records per write. Earlier short pilots varied substantially and are
not used as the controlled comparison.

## Correctness and inode evidence

The integrated implementation passed `go test -race ./... -timeout=180s`,
`go vet ./...`, repository-configured lint for `graphstore` and `effects`, and
Windows/amd64 graphstore test cross-compilation. CodeRabbit reported no findings
on the earlier segment snapshot; subsequent batching and quota changes received
independent local review and the final integrated checks.

- Actual Swytch V1-to-V2 migration preserved strings, binary hash fields,
  counters, and cross-key MULTI/EXEC data. Updates and deletes survived a V2
  restart; all 136 V1 backup files stayed byte-identical. The actual old binary
  rejected the upgraded directory.
- With 128 MiB of payloads, a 32 MiB configured RAM budget and unlimited disk,
  all 6,144 GETs were correct across two complete read sweeps and restart.
  The active data occupied three segment files. The configured vertex budget
  is not a process RSS limit; measured Go heap after sweeps was about 66–76 MiB.
- Focused race tests cover committed-prefix corruption, incomplete tails,
  durability fences, reader-held retired files, orphan accounting, key buffer
  ownership, recovery after oldest-segment GC, and pending logical deletion.
- Migration tests force process exits at cutover boundaries. They do not
  simulate physical power loss or validate hardware flush guarantees.

Retained V1/legacy backups continue to occupy their old inodes until an operator
retires them. Segment packing fixes active-store inode scaling; it does not
silently delete migration backups. Windows build checks do not prove Windows
runtime or crash behavior. Explicit compaction and reclamation can pause the
data writer; ordinary periodic flush completion is decoupled.
