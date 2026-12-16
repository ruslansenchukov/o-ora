import os
import oracledb

n = int(os.getenv('ROWS', '100000'))
if not 1 <= n <= 10000000:
    raise ValueError('ROWS must be between 1 and 10000000')
with oracledb.connect(user='BENCH', password=os.environ['BENCH_PASSWORD'], dsn='oracle:1521/FREEPDB1') as conn:
    with conn.cursor() as c:
        try:
            c.execute('DROP TABLE BENCH_DATA PURGE')
        except oracledb.DatabaseError as e:
            if e.args[0].code != 942:
                raise
        c.execute('CREATE TABLE BENCH_DATA (ID NUMBER(10,0) NOT NULL, AMOUNT NUMBER(10,0) NOT NULL, PAYLOAD VARCHAR2(100) NOT NULL)')
        c.execute("""INSERT /*+ APPEND */ INTO BENCH_DATA
            SELECT LEVEL, MOD(LEVEL * 37, 1000000), 'ROW-' || LPAD(TO_CHAR(LEVEL, 'FM9999999990'), 10, '0') || '-' || RPAD('X', 64, 'X')
            FROM DUAL CONNECT BY LEVEL <= :n""", n=n)
        conn.commit()
        c.execute('SELECT COUNT(*) FROM BENCH_DATA')
        assert c.fetchone()[0] == n
        print(f'Generated {n} rows')
