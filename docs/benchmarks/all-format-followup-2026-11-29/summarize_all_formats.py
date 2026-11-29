"""Validate the completed all-format matrix and summarize every configuration."""
import collections
import hashlib
import itertools
import json
from pathlib import Path
import statistics


def summarize(root):
    records = [json.loads(line) for line in (root / 'samples.jsonl').read_text().splitlines()]
    formats = ['parquet', 'csv', 'json', 'ndjson']
    engines = ['before', 'after', 'duckdb']
    cases = ['inner', 'left']
    expected = set()
    for phase, sources, iterations in [('2m', ['local'], range(4)), ('100m', ['local', 's3'], range(1))]:
        expected.update(itertools.product([phase], formats, sources, cases, engines, iterations))
    keys = [(r['phase'], r['format'], r['source'], r['case'], r['engine'], r['iteration']) for r in records]
    assert len(keys) == len(set(keys)), 'duplicate samples'
    assert set(keys) == expected, {'missing': sorted(expected - set(keys)), 'extra': sorted(set(keys) - expected)}
    for r in records:
        assert r['warmup'] == (r['phase'] == '2m' and r['iteration'] == 0)
        if r['status'] == 'FAIL':
            assert (r['phase'], r['format'], r['case'], r['engine']) == ('100m', 'csv', 'inner', 'before')
            assert 'temporary storage quota exceeded' in r['error']
            continue
        assert r['status'] == 'PASS'
        count = 2000000 if r['phase'] == '2m' else 100000000
        assert r['rows'] == count
        if r['case'] == 'inner':
            assert r['sum'] == count * 250.75
        else:
            assert r['matched'] == count // 2
        assert r['seconds'] > 0
        if r['engine'] != 'duckdb':
            assert r['go_version'] == 'go1.23.2'
            assert r['managed_peak_bytes'] == -1  # Public SQL API has no observation hook.
        else:
            assert r['reference_version'] == '2.0.0'
    verification = json.loads((root / 's3-verification.json').read_text())
    assert len(verification) == 200
    assert len({r['key'] for r in verification}) == 200
    assert collections.Counter(r['format'] for r in verification) == {fmt: 50 for fmt in formats}
    assert all(r['sha256_metadata'] == r['expected_sha256'] for r in verification)

    groups = collections.defaultdict(list)
    for r in records:
        if not r['warmup']:
            groups[(r['phase'], r['format'], r['source'], r['case'], r['engine'])].append(r)
    summary = []
    metrics = ['seconds', 'cpu_seconds', 'allocated_bytes', 'gc_cycles', 'gc_pause_ns', 'process_max_rss_bytes']
    for key, group in sorted(groups.items()):
        item = dict(zip(['phase', 'format', 'source', 'case', 'engine'], key))
        item['status'] = 'PASS' if all(r['status'] == 'PASS' for r in group) else 'FAIL'
        item['measured_samples'] = len(group)
        item['statistic'] = 'median' if key[0] == '2m' else 'single full-scale diagnostic'
        if item['status'] == 'FAIL':
            item['errors'] = [r['error'] for r in group if r['status'] == 'FAIL']
        else:
            for metric in metrics:
                if all(metric in r for r in group):
                    item[metric] = statistics.median(r[metric] for r in group)
            seconds = [r['seconds'] for r in group]
            item.update(min_seconds=min(seconds), max_seconds=max(seconds), mad_seconds=statistics.median(abs(v - item['seconds']) for v in seconds))
        summary.append(item)
    assert len(summary) == 72
    (root / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    inventory = {
        'records': len(records),
        'warmup_records': sum(r['warmup'] for r in records),
        'measured_records': sum(not r['warmup'] for r in records),
        'passed_records': sum(r['status'] == 'PASS' for r in records),
        'baseline_failures': sum(r['status'] == 'FAIL' for r in records),
        'candidate_records': sum(r['engine'] == 'after' for r in records),
        'candidate_passed': sum(r['engine'] == 'after' and r['status'] == 'PASS' for r in records),
        's3_objects_verified_by_head': len(verification),
        'sample_sha256': hashlib.sha256((root / 'samples.jsonl').read_bytes()).hexdigest(),
    }
    (root / 'validation.json').write_text(json.dumps(inventory, indent=2) + '\n')
    print(json.dumps(inventory, indent=2))


if __name__ == '__main__':
    import sys
    summarize(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent)
