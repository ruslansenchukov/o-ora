# Four-way Oracle benchmark (local prototype)

Copy this directory to the root of o-ora. Use the existing Spark 3.5.2 and Trino 484 artifacts. Oracle Free 23 is a local ARM-compatible candidate, not an Oracle 11g compatibility test. Docker images and native library installation still need an actual Docker smoke test. Do not push until validated.

Build from repository root (Java 17):

    export JAVA_HOME=$(/usr/libexec/java_home -v 17)
    export PATH="$JAVA_HOME/bin:$PATH"
    sbt assembly ociCore/assembly

Then Java 25:

    export JAVA_HOME=$(/usr/libexec/java_home -v 25)
    export PATH="$JAVA_HOME/bin:$PATH"
    mvn install:install-file -Dfile=oci-core/target/scala-2.12/o-ora-core.jar -DgroupId=com.company -DartifactId=o-ora-core -Dversion=0.1.2-SNAPSHOT -Dpackaging=jar -DgeneratePom=true
    mvn -f trino-connector/pom.xml clean verify

Run:

    ROWS=10000 RUNS=1 bash benchmarks/run.sh
    ROWS=100000 RUNS=3 bash benchmarks/run.sh

The script replaces BENCH.BENCH_DATA in its dedicated Oracle database. Oracle data volume persists; stop via `docker compose -p oora-benchmark -f benchmarks/compose.yaml down`. Do not use `-v` unless you want to delete benchmark data.

Output: `benchmarks/results/summary.csv`, `summary.json`, individual JSONL logs. Warmup is run 0 and excluded from statistics. Full rows are streamed to Python and checked using an order-independent sum of SHA-256 row digests modulo 2^256 against an independently generated expected dataset. This is end-to-end timing including query planning, network, conversion, and checksum; not a pure driver microbenchmark. Spark local iterator and Trino HTTP are different transports. Compare OCI vs JDBC within each engine first. Trino JDBC fetch size is connector-controlled; no claim of identical fetch size across all paths. CPU/RAM caps are set but peak resource metrics are not yet collected. OCI and Oracle Free compatibility, Trino plugin loading and real scans remain unverified. No Colima changes required.
