import csv
import json
import math
import statistics
from pathlib import Path

p = Path('/results')
summary = []
all_rows = []
for mode in ('spark_jdbc', 'spark_oci', 'trino_jdbc', 'trino_oci'):
    file = p / f'{mode}.jsonl'
    rows = [json.loads(line) for line in file.read_text().splitlines()] if file.exists() else []
    all_rows.extend(rows)
    ok = [r for r in rows if r['run'] > 0 and r['status'] == 'PASS']
    failed = not rows or any(r['status'] != 'PASS' for r in rows)
    s = dict(mode=mode, status='FAIL' if failed else 'PASS', runs=len(ok))
    if ok:
        t = sorted(r['seconds'] for r in ok)
        avg = statistics.mean(t)
        s.update(rows=ok[0]['rows'], mean_seconds=avg, p50_seconds=statistics.median(t),
                 p95_seconds=t[math.ceil(.95 * len(t))-1], rows_per_second=ok[0]['rows']/avg)
    summary.append(s)
for jdbc, oci in ((summary[0], summary[1]), (summary[2], summary[3])):
    if jdbc['status'] == oci['status'] == 'PASS' and 'mean_seconds' in jdbc and 'mean_seconds' in oci:
        oci['speedup_vs_jdbc'] = jdbc['mean_seconds']/oci['mean_seconds']
(p/'summary.json').write_text(json.dumps({'summary': summary, 'runs': all_rows}, indent=2))
fields = list(dict.fromkeys(k for s in summary for k in s))
with (p/'summary.csv').open('w') as f:
    w = csv.DictWriter(f, fieldnames=fields); w.writeheader(); w.writerows(summary)
print(json.dumps(summary, indent=2))
raise SystemExit(any(s['status'] != 'PASS' for s in summary))
