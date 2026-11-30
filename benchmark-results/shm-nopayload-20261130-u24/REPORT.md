# Matched-payload A/B/C comparison (zero padding, Ubuntu 24.04)

Run `shm-nopayload-20261130-u24`, 30 November 2026. One CloudLab `d430` node
(`pc812`, Emulab; Intel Xeon E5-2630 v3, 2 sockets, 32 CPUs, 62 GiB RAM) running
**Ubuntu 24.04.5** (kernel 6.8.0-149), the same OS image as `../shm-20261113`.
Static binaries built with Go 1.27.0 from commit `e681cc2` (hashes in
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
  recorded `payload_bytes` differs from the requested value. The runner's SSH
  control socket path was too long for this run ID, so the runner was invoked
  with `XDG_RUNTIME_DIR=/tmp`; this does not affect measurements.
- **Source and provenance:** the Go source is unmodified `e681cc2`, and the
  binary hashes are identical to those of a first run of this experiment on a
  different node. `build/working-tree.patch` is not empty: it contains
  uncommitted documentation edits and the runner change (it touches no Go file).
- **Padding is zero on every path:**
  - Every summary row has `payload_bytes=0`, and the runner would have stopped
    otherwise.
  - A: a throwaway loopback byte count (`wire-check.txt`, not part of the
    results) measured 179 bytes per request and reply at padding 0 and 283 at
    padding 100, so padding adds about 100 bytes and none is sent at zero.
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
| 4 | A | 1,889.8 [1,781.2-1,941.2] | 8.5% | 2.085 [2.035-2.227] | 2.447 [2.342-2.547] | 2.935 [2.800-3.002] |
| 4 | B | 2,339.0 [2,330.2-2,366.6] | 1.6% | 1.544 [1.516-1.555] | 2.411 [2.405-2.416] | 2.550 [2.544-2.561] |
| 4 | C | 355,199.6 [350,406.4-361,427.2] | 3.1% | 0.0065 [0.0064-0.0066] | 0.0195 [0.0194-0.0202] | 0.0324 [0.0316-0.0343] |
| 1,024 | A | 1,619.3 [1,533.1-1,640.1] | 6.6% | 2.385 [2.359-2.575] | 3.079 [3.044-3.114] | 3.468 [3.417-3.568] |
| 1,024 | B | 1,785.8 [1,777.7-1,809.5] | 1.8% | 2.021 [1.982-2.049] | 3.118 [3.105-3.127] | 3.378 [3.365-3.393] |
| 1,024 | C | 320,197.5 [306,187.2-330,128.4] | 7.5% | 0.0077 [0.0074-0.0080] | 0.0215 [0.0204-0.0220] | 0.0353 [0.0328-0.0359] |

Full per-point data: `comparison.csv`, `comparison.md` and the
`throughput-*-summary.csv` files.

| Ratio of medians | 4 clients | 1,024 clients |
|---|---|---|
| B / A | 1.24x | 1.10x |
| C / B | 152x | 179x |

Variability: spread is (max - min) / median. A is the noisiest disk-backed
configuration (8.5% at four clients, 6.6% at 1,024), with one slow repetition at
each point. B is steady (under 2%). C at 1,024 clients varies 7.5%.

## Interpretation

- **A vs B, with matched payload.** Replacing loopback TCP `net/rpc` with
  shared-memory slots, while keeping the same synchronous bbolt commit, raises
  throughput by 24% at 4 clients and 10% at 1,024. Median latency falls by
  0.54 ms and 0.36 ms. This still compares two implementations (TCP +
  `net/rpc` + gob against custom slots with polling), not an isolated "TCP
  cost". A's wider spread at four clients makes its 4-client ratio less certain
  than B's own repetitions suggest.
- **The disk commit dominates.** B and A both wait for a synchronous commit;
  the p95 and p99 of A and B are close, because disk-sync stalls dominate the
  tail in both.
- **B vs C changes durability, not only the storage code.** C is 152x to 179x
  faster than B, but it keeps RIFL state in shared memory. It survives a server
  process crash, but not power loss or a machine crash. The speedup comes from
  removing the disk sync and bbolt's B+tree and JSON work, not from a better
  protocol. A and B survive a process crash; whether they survive power loss also
  depends on the device honoring sync. The process-crash tests do not establish
  it, and we did not test power loss.
- **Not measured:** CXL hardware latency or bandwidth, multi-host coherence,
  cross-machine takeover. `/dev/shm` between processes on one host stands in for
  a CXL memory pool. Server polling CPU cost was not measured.
- **Failover.** This run does not measure takeover. For takeover timing use
  `../shm-failover-20261113` (kill to standby serving), not the longest request
  latency.

## Comparison with the earlier payload-mismatched run

Both runs used Ubuntu 24.04.5 and the same hardware type, on different node
allocations. Medians, old run with 100-byte configured padding (`../shm-20261113`)
against this run with zero padding:

| Clients | Config | Old (ops/s) | This run (ops/s) | Change |
|---|---|---|---|---|
| 4 | A | 1,803.3 | 1,889.8 | +4.8% |
| 4 | B | 2,319.0 | 2,339.0 | +0.9% |
| 4 | C | 375,175 | 355,200 | -5.3% |
| 1,024 | A | 1,638.2 | 1,619.3 | -1.2% |
| 1,024 | B | 1,962.3 | 1,785.8 | -9.0% |
| 1,024 | C | 325,482 | 320,198 | -1.6% |

- **Removing padding changed A little, if at all.** B and C never transmit
  padding, yet their medians moved by +0.9% to -9.0% between the two allocations.
  A's changes (+4.8% and -1.2%) sit inside that range, so this data cannot
  separate a padding effect on A from allocation-to-allocation variation.
- **The A/B ratios moved, mostly through B.** B/A went from 1.29x to 1.24x at
  4 clients and from 1.20x to 1.10x at 1,024. At 1,024 clients the change comes
  from B being 9% lower in this allocation, not from A changing. The old
  100-byte mismatch therefore does not explain much of the older A/B gap, and
  between-allocation variation of about 10% is as large as the effect of
  matching the payload.
- The old figures remain recorded observations of those implementations with
  mismatched payloads and should not be replaced.
- A single allocation per run cannot estimate between-allocation variance; a
  statement like "B is 1.10x to 1.24x A" is a range from the two runs, not a
  confidence interval.

## Second allocation (Ubuntu 22.04)

The same experiment ran earlier on another node, `pc852`, on Ubuntu 22.04.2
(`../shm-nopayload-20261130`; same hardware type and settings, 30 valid points).
Medians in ops/s:

| Clients | Config | 22.04 (pc852) | 24.04 (pc812, this run) |
|---|---|---|---|
| 4 | A | 2,153.2 | 1,889.8 |
| 4 | B | 2,431.5 | 2,339.0 |
| 4 | C | 356,141.5 | 355,199.6 |
| 1,024 | A | 1,681.7 | 1,619.3 |
| 1,024 | B | 1,846.0 | 1,785.8 |
| 1,024 | C | 324,719.7 | 320,197.5 |

- **B/A:** 1.13x and 1.10x on 22.04; 1.24x and 1.10x on 24.04. At 1,024 clients
  the ratio is the same; at 4 clients it differs because A's throughput differs
  by 14% between the allocations (A is also the noisiest configuration).
- **C/B:** 146x and 176x against 152x and 179x.
- The two allocations differ in OS image and node, so we cannot attribute the
  differences to the OS. Together with the 100-byte run they indicate that the
  A/B ratio at four clients is uncertain by roughly +/-10%.

## Data and omissions

- `throughput-{A,B,C}-summary.csv`, `smoke-summary.csv`: summaries of the
  measured and smoke points.
- `results-reduced.tar.gz` (4.3 MB): every server log, timeline and summary, and
  the per-request latency samples for A and B and the smoke points.
- **Omitted from git:** `throughput-C-latency.csv` (4.22 GB uncompressed, 50.7
  million samples). It exceeds GitHub's file limit and is kept with the full
  raw archive outside the repository (`results.tar.gz`, 319 MB, SHA-256
  `d0cca2ee72c10b3d6d3179d49a6ba68c10b1d0eba397c6a420a95f0d0c803d32`, also
  confirmed against the node's copy). All figures here come from the committed
  summaries; `analyze.py` recomputes the check against the raw files when given
  the extracted archive.
- `build/` has the binary hashes, the working-tree patch and the source archive,
  but not the compiled binaries. `node-environment.txt`, `manifest.json`,
  `run.log` and `completed-points.txt` record the node and the run.

## Limits

One node, one allocation and 5 repetitions per point. No statistical tests were
run. This is a loopback measurement of process-shared memory on one Linux host.
The repository has not yet had its final submission-readiness review: the full
`go test ./...`, `go test -race ./...` and `go vet ./...` pass is deferred.
