"""Summarize TSV samples for the v2 Ingress test. Only Python's standard library is needed."""
import collections
import csv
import gzip
import json
import math
import random
import statistics
import sys
from pathlib import Path


def compare(blocks, ref, stats):
    rng = random.Random(42)
    pairs = [(r[ref], r['on']) for r in blocks]
    vals = []
    for _ in range(10000):
        sample = rng.choices(pairs, k=len(pairs))
        vals.append(100 * (1 - sum(y for x, y in sample) / sum(x for x, y in sample)))
    vals.sort()
    result = {k: round(100 * (1 - stats['on'][k] / stats[ref][k]), 3)
              for k in ('mean_ms', 'p50_ms', 'p95_ms', 'p99_ms')}
    result.update(faster_blocks=sum(x > y for x, y in pairs), blocks=len(pairs),
                  ci95=[round(vals[249], 2), round(vals[9749], 2)])
    return result


def summarize(rows, n):
    blocks = collections.defaultdict(lambda: collections.defaultdict(list))
    stats = {}
    allowed = {'on': {'go', 'redis', 'compute'}, 'redis': {'redis', 'compute'}, 'off': {'bypass'}}
    for mode in allowed:
        subset = [r for r in rows if r['mode'] == mode]
        if len(subset) != n:
            raise ValueError(f'expected {n} samples for {mode}, got {len(subset)}')
        times = []
        for r in subset:
            if r['status'] != '200' or r['equal'] != 'true' or r['source'] not in allowed[mode]:
                raise ValueError(f'unexpected response: {r}')
            if r['cache'] != ('HIT' if r['source'] in ('redis', 'go') else 'MISS'):
                raise ValueError('invalid hit status')
            t = int(r['ns']) / 1e6
            times.append(t)
            blocks[int(r['block'])][mode].append(t)
        times.sort()
        stats[mode] = dict(count=n, mean_ms=statistics.mean(times),
                           sources=dict(collections.Counter(r['source'] for r in subset)))
        for pct in (50, 95, 99):
            stats[mode][f'p{pct}_ms'] = times[math.ceil(pct * n / 100) - 1]
    means = [{m: statistics.mean(b[m]) for m in allowed} for b in blocks.values()]
    stats['block_means_ms'] = means
    for ref in ('off', 'redis'):
        stats['vs_' + ref] = compare(means, ref, stats)
    return stats


def main():
    path = Path(sys.argv[1])
    with (gzip.open if path.suffix == '.gz' else open)(path, 'rt') as f:
        rows = list(csv.DictReader(f, delimiter='\t'))
    result = {}
    for phase, n in [('warmup', 1000), ('mixed', 15000), ('separate', 18000)]:
        group = [r for r in rows if r['phase'] == phase]
        if len(group) != n * 3:
            raise ValueError('incomplete phase ' + phase)
        stats = summarize(group, n)
        result[phase] = stats
        if phase == 'warmup':
            continue
        print(f'{phase}   500 RPS   {len(group)} GET   HTTP 200   identical JSON')
        print('mode        mean       p50       p95       p99   (ms)')
        for mode in ['off', 'redis', 'on']:
            print(f'{mode:7s}', *(f'{stats[mode][k]:9.4f}' for k in ('mean_ms', 'p50_ms', 'p95_ms', 'p99_ms')))
        print('Go + Redis responses:', stats['on']['sources'])
        for ref in ('off', 'redis'):
            r = stats['vs_' + ref]
            print(f"vs {ref:5s}  mean reduction {r['mean_ms']:.2f}%  95% CI {r['ci95']}")
        print()
    path.with_name('summary.json').write_text(json.dumps(result, indent=2) + '\n')


if __name__ == '__main__':
    main()
