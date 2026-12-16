import hashlib
import json
import os
import time
from pathlib import Path

COLS = ('ID', 'AMOUNT', 'PAYLOAD')
MASK = (1 << 256) - 1


def digest(rows):
    count = checksum = 0
    for row in rows:
        i, amount, payload = row
        if i is None or amount is None or payload is None:
            raise ValueError('Unexpected NULL')
        # Normalize exact NUMBER values across engines.
        from decimal import Decimal
        a = Decimal(str(amount))
        if a != a.to_integral_value():
            raise ValueError('Unexpected fractional amount')
        encoded = json.dumps([int(i), int(a), str(payload)], separators=(',', ':'), ensure_ascii=False).encode()
        checksum = (checksum + int.from_bytes(hashlib.sha256(encoded).digest(), 'big')) & MASK
        count += 1
    return {'rows': count, 'checksum': f'{checksum:064x}'}


def expected(n):
    return digest((i, (i * 37) % 1000000, f'ROW-{i:010d}-' + 'X' * 64) for i in range(1, n + 1))


def execute(modes, reader):
    n, runs = int(os.getenv('ROWS', '100000')), int(os.getenv('RUNS', '3'))
    if n < 1 or runs < 1:
        raise ValueError('ROWS and RUNS must be positive')
    reference = expected(n)
    output = Path('/results')
    output.mkdir(exist_ok=True)
    failed = False
    for run in range(runs + 1):
        for mode in (modes if run % 2 == 0 else modes[::-1]):
            start = time.monotonic()
            try:
                observed = digest(reader(mode))
                elapsed = time.monotonic() - start
                result = dict(mode=mode, run=run, seconds=elapsed, **observed,
                              status='PASS' if observed == reference else 'FAIL', expected=reference)
            except Exception as exc:
                result = dict(mode=mode, run=run, seconds=time.monotonic()-start, status='ERROR', error=str(exc))
            failed |= result['status'] != 'PASS'
            print(json.dumps(result), flush=True)
            with (output / f'{mode}.jsonl').open('a') as f:
                f.write(json.dumps(result) + '\n')
    return int(failed)
