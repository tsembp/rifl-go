# Matched-payload A/B/C comparison (zero padding), first allocation (Ubuntu 22.04)

> This is the first of two allocations of the same experiment. The second, on
> Ubuntu 24.04 (the OS of the earlier runs), is `../shm-nopayload-20261130-u24`.
> The same configuration differs by up to 14% between them (A at 4 clients), so
> read them together.

Run `shm-nopayload-20261130`, 30 November 2026. One CloudLab `d430` node
(`pc852`; Intel Xeon E5-2630 v3, 2 sockets, 32 CPUs, 62 GiB RAM). Static
binaries built with Go 1.27.0 from commit `e681cc2` (hashes in
`build/build.json`, exact source in `build/source.tar.gz`).

## Why this run

The earlier A/B/C runs (`../shm-20261113`) configured 100 bytes of request
padding, but only TCP serialized it: the shared-memory slots omit
`AddRequest.Padding`. Their A/B ratios therefore mixed transport and payload
differences. This run sets padding to **zero** for all three configurations, so
no configuration transmits any padding.

## Setup

- **Configurations:** A is TCP `net/rpc` over loopback with persistent worker
  connections and bbolt; B is shared-memory slots with bbolt; C is
  shared-memory slots with RIFL state and the redo log in the shared region.
- **Storage:** bbolt files on the node's local SSD (Intel SSDSC2BX200G4R, ext3
  root, under `/var/tmp`) with bbolt's default synchronization. Shared regions
  in `/dev/shm`. Nothing used tmpfs for bbolt.
- **Workload:** 4 workers; 4 and 1,024 logical clients; 15-second measured
  runs; 2,048 warmup requests; zero padding; 5 repetitions; a fresh database,
  region and server per repetition; configuration order rotated between
  repetitions. 30 measured points, plus 3 smoke points.
- **Runner:** `shm_compare.py`, the same phases as before. The only change is a
  `--payload-bytes` option (default 100) and a check that fails any point whose
  recorded `payload_bytes` differs from the requested value. The runner is a
  script change only; the Go source is unmodified `e681cc2`
  (`build/working-tree.patch` touches only `scripts/cloudlab/shm_compare.py`).
- **Difference from the earlier runs:** this allocation runs **Ubuntu 22.04.2**
  (kernel 5.15.0-203). `../shm-20261113` used Ubuntu 24.04.5. The three
  configurations share this node and OS, so the comparison inside this run is
  fair, but absolute numbers are not strictly comparable with the earlier runs.
- **Padding is zero on every path:**
  - Every summary row has `payload_bytes=0`, and the runner would have stopped
    otherwise.
  - A: a throwaway loopback byte count (`wire-check.txt`, not part of the
    results) measured 179 bytes per request and reply at padding 0 and 283 at
    padding 100, so padding adds about 104 bytes and none is sent at zero.
  - B and C: `shm.Client.Call` copies no padding into the slot, by design.

## Validation

All 30 points passed: zero errors, zero attempt errors and zero duplicate
effects, the expected 4 or 1,024 completion records, and a counter increase equal
to the number of effects. The per-request latency samples were recounted from the
raw files (`raw-verification.json`): sample counts equal the summaries'
successful requests, and recomputed p50 and p99 agree with the summaries for all
30 points. No point was discarded or rerun.

## Results

Median over 5 repetitions, with the [min-max] range. Latency columns are the
median of the per-repetition values.

| Clients | Config | Throughput (ops/s) | Spread | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|---|---|---|
| 4 | A | 2,153.2 [2,070.0-2,181.1] | 5.2% | 1.813 [1.783-1.905] | 2.260 [2.247-2.276] | 2.588 [2.568-2.742] |
| 4 | B | 2,431.5 [2,414.7-2,440.2] | 1.0% | 1.452 [1.447-1.464] | 2.350 [2.348-2.354] | 2.495 [2.492-2.499] |
| 4 | C | 356,141.5 [353,284.7-358,546.9] | 1.5% | 0.0068 [0.0068-0.0069] | 0.0191 [0.0189-0.0192] | 0.0303 [0.0292-0.0305] |
| 1,024 | A | 1,681.7 [1,665.9-1,691.4] | 1.5% | 2.297 [2.265-2.319] | 3.022 [2.990-3.026] | 3.337 [3.320-3.383] |
| 1,024 | B | 1,846.0 [1,840.3-1,866.1] | 1.4% | 1.938 [1.889-1.948] | 3.058 [3.051-3.094] | 3.305 [3.268-3.316] |
| 1,024 | C | 324,719.7 [314,428.3-340,058.3] | 7.9% | 0.0080 [0.0078-0.0081] | 0.0203 [0.0198-0.0207] | 0.0312 [0.0304-0.0320] |

Full per-point data: `comparison.csv`, `comparison.md` and the
`throughput-*-summary.csv` files.

| Ratio of medians | 4 clients | 1,024 clients |
|---|---|---|
| B / A | 1.13x | 1.10x |
| C / B | 146x | 176x |

Variability: spread is (max - min) / median. All points are within 8%. A at four
clients is the widest of the disk-backed points (5.2%): one repetition was at
2,070 ops/s against 2,153 for the median. C at 1,024 clients varies the most
(7.9%).

## Interpretation

- **A vs B, with matched payload.** Replacing loopback TCP `net/rpc` with
  shared-memory slots, while keeping the same synchronous bbolt commit, raises
  throughput by 13% at 4 clients and 10% at 1,024. The p50 latency falls by
  0.36 ms and 0.36 ms. The 100-byte run reported 1.29x and 1.20x, but a
  second zero-padding allocation (`../shm-nopayload-20261130-u24`) gave 1.24x and
  1.10x, so the 4-client ratio varies between allocations and padding is not the
  main cause of the difference from the 100-byte run. It still compares two
  implementations (TCP + `net/rpc` + gob vs custom slots with polling), not an
  isolated "TCP cost". The p95 and p99 of A and B are nearly the same, because
  the disk-sync stalls dominate the tail in both.
- **The cost lies in the disk commit.** With the transport removed as a
  variable, B is still at about 2,400 ops/s and A at about 2,150, as both wait
  for a synchronous commit.
- **B vs C changes durability, not only the storage code.** C is 146x to 176x
  faster than B, but it keeps RIFL state in shared memory. It survives a server
  process crash, but not power loss or a machine crash. The speedup comes from
  removing the disk sync and bbolt's B+tree and JSON work, not from a better
  protocol. A and B survive a process crash. Whether they survive power loss
  also depends on the device honoring sync; the process-crash tests do not
  establish it, and we did not test power loss.
- **Not measured:** CXL hardware latency or bandwidth, multi-host coherence,
  cross-machine takeover. `/dev/shm` between processes on one host stands in for
  a CXL memory pool. Server polling CPU cost was not measured.
- **Failover.** This run does not measure takeover. For takeover timing use
  `../shm-failover-20261113` (kill to standby serving), not the longest request
  latency.

## Comparison with the earlier payload-mismatched run

The earlier `../shm-20261113` run reported A/B/C medians of 1,803 / 2,319 /
375,175 ops/s at 4 clients and 1,638 / 1,962 / 325,482 at 1,024 clients. The
numbers in this run are 2,153 / 2,432 / 356,142 and 1,682 / 1,846 / 324,720.
The runs differ in padding, in the OS image (Ubuntu 24.04.5 vs 22.04.2) and in
the node allocation, so we do not attribute the differences to any one cause.
The old figures remain recorded observations of those implementations with
mismatched payloads. They should not be replaced, and the A/B ratios in them
(1.29x, 1.20x) should not be read as transport speedups.

## Data and omissions

- `throughput-{A,B,C}-summary.csv`, `smoke-summary.csv`: summaries of the
  measured and smoke points.
- `results-reduced.tar.gz` (4.6 MB): every server log, timeline and summary, and
  the per-request latency samples for A and B and the smoke points.
- **Omitted from git:** `throughput-C-latency.csv` (4.28 GB uncompressed, 51.3
  million samples). It exceeds GitHub's file limit and is kept with the full
  raw archive outside the repository (`results.tar.gz`, 324 MB, SHA-256
  `0995745898314d0343822662f850a260bbb43fe9013f89929e96654f82983c21`, also
  confirmed against the node's copy). All figures here come from the committed
  summaries; `analyze.py` recomputes the check against the raw files when given
  the extracted archive.
- `build/` has the binary hashes, the working-tree patch and the source archive,
  but not the compiled binaries. `node-environment.txt`, `manifest.json`,
  `run.log` and `completed-points.txt` record the node and the run.

## Limits

One node, one allocation, one OS image, and 5 repetitions per point. No
statistical tests were run. This is a loopback measurement of process-shared
memory on one Linux host. The repository has not yet had its final
submission-readiness review: the full `go test ./...`, `go test -race ./...` and
`go vet ./...` pass is deferred.
