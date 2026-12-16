import time
from trino.dbapi import connect
from common import execute

def ready():
    for _ in range(120):
        try:
            with connect(host='trino', port=8080, user='bench', request_timeout=5) as conn:
                cur = conn.cursor()
                cur.execute('SELECT 1')
                cur.fetchall()
            return
        except Exception:
            time.sleep(2)
    raise RuntimeError('Trino not ready; inspect docker compose logs trino')

def read(mode):
    catalog = 'oracle_jdbc' if mode == 'trino_jdbc' else 'oracle_native'
    with connect(host='trino', port=8080, user='bench', request_timeout=120) as conn:
        cur = conn.cursor()
        cur.execute(f'SELECT id, amount, payload FROM {catalog}.bench.bench_data')
        while batch := cur.fetchmany(1000):
            yield from batch

ready()
raise SystemExit(execute(['trino_jdbc', 'trino_oci'], read))
