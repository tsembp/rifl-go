#!/usr/bin/env python3
"""Summarise and verify shm-nopayload-20261130.

Usage: analyze.py RAW_DIR   (directory holding the extracted results.tar.gz)
Writes comparison.csv, comparison.md and raw-verification.json next to this file.
Throughput/latency come from the committed *-summary.csv files; RAW_DIR is used
only to recompute throughput counts and percentiles from the per-request samples.
"""
import csv, json, statistics, sys
from collections import defaultdict
from pathlib import Path

here, raw = Path(__file__).parent, Path(sys.argv[1])
configs, clients = 'ABC', (4, 1024)
rows = {c: list(csv.DictReader((here / f'throughput-{c}-summary.csv').open())) for c in configs}

def pct(sorted_ns, q):  # nearest-rank, the same rule family as the benchmark's percentiles
    return sorted_ns[min(len(sorted_ns) - 1, max(0, int(-(-q * len(sorted_ns) // 1)) - 1))] / 1e6

problems, table = [], []
for v in clients:
    for c in configs:
        rs = [r for r in rows[c] if int(r['virtual_clients']) == v]
        if len(rs) != 5:
            problems.append(f'{c} v{v}: {len(rs)} repetitions')
        for r in rs:
            for k in ('errors', 'attempt_errors', 'duplicate_effects'):
                if int(r[k]): problems.append(f'{c} v{v} r{r["repeat"]}: {k}={r[k]}')
            if int(r['payload_bytes']) != 0: problems.append(f'{c} v{v}: payload_bytes')
            if int(r['completions_after']) != v: problems.append(f'{c} v{v}: completions_after={r["completions_after"]}')
            if int(r['actual_effects']) != int(r['intended_effects']): problems.append(f'{c} v{v} r{r["repeat"]}: effects')
            if int(r['value_after']) - int(r['value_before']) != int(r['actual_effects']): problems.append(f'{c} v{v} r{r["repeat"]}: counter')
        f = lambda k: [float(r[k]) for r in rs]
        t = f('throughput_ops_s')
        row = dict(config=c, clients=v, reps=len(rs), median_ops_s=round(statistics.median(t), 1),
                   min_ops_s=round(min(t), 1), max_ops_s=round(max(t), 1),
                   spread_pct=round(100 * (max(t) - min(t)) / statistics.median(t), 1))
        for k in ('p50_ms', 'p95_ms', 'p99_ms'):
            row[k] = round(statistics.median(f(k)), 4); row[k + '_min'] = round(min(f(k)), 4); row[k + '_max'] = round(max(f(k)), 4)
        row['median_total_requests'] = int(statistics.median(int(r['successes']) for r in rs))
        table.append(row)

with (here / 'comparison.csv').open('w', newline='') as out:
    w = csv.DictWriter(out, fieldnames=list(table[0])); w.writeheader(); w.writerows(table)

# Raw verification: per (config, clients, repeat) sample count and p99 vs summary.
verify = []
for c in configs:
    groups = defaultdict(list)
    with (raw / f'throughput-{c}-latency.csv').open() as f:
        for r in csv.DictReader(f):
            if r['kind'] == 'operation' and r['success'] == 'true':
                groups[(int(r['virtual_clients']), int(r['repeat']))].append(int(r['latency_ns']))
    for r in rows[c]:
        key = (int(r['virtual_clients']), int(r['repeat']))
        ns = sorted(groups[key])
        entry = dict(config=c, clients=key[0], repeat=key[1], samples=len(ns), summary_successes=int(r['successes']),
                     p50_raw=round(pct(ns, .5), 4), p50_sum=float(r['p50_ms']), p99_raw=round(pct(ns, .99), 4), p99_sum=float(r['p99_ms']))
        entry['ok'] = len(ns) == entry['summary_successes'] and abs(entry['p99_raw'] - entry['p99_sum']) <= 0.01 * max(entry['p99_sum'], 1e-3) + 1e-4
        verify.append(entry)
(here / 'raw-verification.json').write_text(json.dumps(dict(problems=problems, all_ok=all(e['ok'] for e in verify), points=verify), indent=1) + '\n')

with (here / 'comparison.md').open('w') as md:
    md.write('| Clients | Config | Throughput median [min-max] (ops/s) | spread | p50 (ms) | p95 (ms) | p99 (ms) |\n|---|---|---|---|---|---|---|\n')
    for r in table:
        md.write(f"| {r['clients']} | {r['config']} | {r['median_ops_s']:,} [{r['min_ops_s']:,}-{r['max_ops_s']:,}] | {r['spread_pct']}% | "
                 f"{r['p50_ms']} [{r['p50_ms_min']}-{r['p50_ms_max']}] | {r['p95_ms']} [{r['p95_ms_min']}-{r['p95_ms_max']}] | {r['p99_ms']} [{r['p99_ms_min']}-{r['p99_ms_max']}] |\n")
print(open(here / 'comparison.md').read())
print('validation problems:', problems or 'none')
bad = [e for e in verify if not e['ok']]
print('raw verification:', 'all', len(verify), 'points ok' if not bad else f'{len(bad)} mismatches: {bad[:3]}')
