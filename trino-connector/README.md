# Oracle native Trino connector (experimental)

Target: Trino 484 (Java 25). Read-only prototype using the same Scala OCI/JNA source files as Spark. No JDBC in this path.

## Build

From repository root, using Java 17 and sbt:

```sh
sbt ociCore/assembly
```

Switch to Java 25 and run:

```sh
mvn install:install-file -Dfile=oci-core/target/scala-2.12/o-ora-core.jar -DgroupId=com.company -DartifactId=o-ora-core -Dversion=0.1.2-SNAPSHOT -Dpackaging=jar -DgeneratePom=true
mvn -f trino-connector/pom.xml clean verify
mkdir -p trino-connector/target/plugin/oracle-native
cp oci-core/target/scala-2.12/o-ora-core.jar trino-connector/target/plugin/oracle-native/
cp trino-connector/target/o-ora-trino-0.1.2-SNAPSHOT.jar trino-connector/target/plugin/oracle-native/
```

Copy the resulting oracle-native directory to Trino's plugin directory on every coordinator and worker. Install a compatible Oracle Instant Client and configure the native library path on every node. Set credentials using environment variables and copy catalog/oracle_native.properties.example to etc/catalog/oracle_native.properties. Restart Trino.

```sql
SHOW SCHEMAS FROM oracle_native;
SHOW TABLES FROM oracle_native.hr;
SELECT * FROM oracle_native.hr.employees LIMIT 10;
SELECT count(*) FROM oracle_native.hr.employees;
```

## Scope and limitations

- One split per table scan; Trino handles filters, aggregation and limits locally. Column projection is supported.
- Uppercase Oracle table/schema/column names only; tables only (not views or synonyms). Unsupported columns are omitted; tables without supported columns fail explicitly.
- VARCHAR2, CHAR, NUMBER and DATE are exposed. NUMBER with compatible declared precision/scale uses exact BIGINT or DECIMAL; unconstrained or incompatible NUMBER is exposed as VARCHAR to avoid rounding. DATE maps to timestamp(0), without timezone; Gregorian AD dates only.
- No writes, partitioned reads, predicate pushdown, pooling, snapshot coordination, native cancellation or timeout enforcement yet. Each scan opens a connection. Restrict the Oracle account to read-only permissions.
- Existing OCI core has not been validated against all Oracle character sets, numeric formats and large data volumes. This prototype must not be used for production ETL before integration and correctness tests.
- No benchmark speedup is claimed for Trino. Compare results and row counts with the standard Trino Oracle connector before performance testing.
