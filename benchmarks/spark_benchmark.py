import os
from pyspark.sql import SparkSession
from common import COLS, execute

spark = SparkSession.builder.appName('o-ora-benchmark').getOrCreate()
spark.sparkContext.setLogLevel('WARN')

def read(mode):
    fmt = 'jdbc' if mode == 'spark_jdbc' else 'oracle-native'
    df = (spark.read.format(fmt).option('url', 'jdbc:oracle:thin:@//oracle:1521/FREEPDB1')
          .option('dbtable', 'BENCH.BENCH_DATA').option('user', 'BENCH')
          .option('password', os.environ['BENCH_PASSWORD']).option('fetchsize', os.getenv('FETCH_SIZE', '1000'))
          .option('driver', 'oracle.jdbc.OracleDriver').load().select(*COLS))
    return df.toLocalIterator()

try:
    code = execute(['spark_jdbc', 'spark_oci'], read)
finally:
    spark.stop()
raise SystemExit(code)
