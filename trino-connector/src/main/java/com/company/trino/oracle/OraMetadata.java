package com.company.trino.oracle;
import io.trino.spi.connector.*;
import io.trino.spi.TrinoException;
import io.trino.spi.type.*;
import java.util.*;
import static com.company.trino.oracle.OraPlugin.*;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;

final class OraMetadata implements ConnectorMetadata {
    private final OraClient client;
    OraMetadata(OraClient client) { this.client = client; }
    private static final String TABLES = "SELECT OWNER, TABLE_NAME FROM ALL_TABLES";
    @Override public List<String> listSchemaNames(ConnectorSession session) {
        List<String> result = new ArrayList<>();
        client.query("SELECT DISTINCT OWNER FROM ALL_TABLES WHERE OWNER = UPPER(OWNER) ORDER BY OWNER", List.of(),
            row -> result.add(OraClient.lower(row.getString(0))));
        return result;
    }
    @Override public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
        List<SchemaTableName> result = new ArrayList<>();
        String sql = TABLES + " WHERE OWNER = UPPER(OWNER) AND TABLE_NAME = UPPER(TABLE_NAME)";
        if (schema.isPresent()) sql += " AND OWNER = :1";
        client.query(sql, schema.map(s -> List.of(OraClient.upper(s))).orElse(List.of()),
            row -> result.add(new SchemaTableName(OraClient.lower(row.getString(0)), OraClient.lower(row.getString(1)))));
        return result;
    }
    @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name,
            Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion) {
        if (startVersion.isPresent() || endVersion.isPresent()) throw new TrinoException(NOT_SUPPORTED, "Versioned reads not supported");
        Table handle = new Table(OraClient.upper(name.getSchemaName()), OraClient.upper(name.getTableName()));
        List<Table> found = new ArrayList<>();
        client.query(TABLES + " WHERE OWNER = :1 AND TABLE_NAME = :2", List.of(handle.owner(), handle.name()), row -> found.add(handle));
        return found.isEmpty() ? null : handle;
    }
    @Override public SchemaTableName getTableName(ConnectorSession session, ConnectorTableHandle table) {
        Table t = (Table) table;
        return new SchemaTableName(OraClient.lower(t.owner()), OraClient.lower(t.name()));
    }
    private List<Column> columns(Table table) {
        List<Column> result = new ArrayList<>();
        client.query("SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE FROM ALL_TAB_COLUMNS WHERE OWNER = :1 AND TABLE_NAME = :2 ORDER BY COLUMN_ID",
            List.of(table.owner(), table.name()), row -> {
                String name = row.getString(0), kind = row.getString(1);
                if (!name.equals(OraClient.upper(name))) return;
                Integer p = row.getInt(2), s = row.getInt(3);
                if (Set.of("VARCHAR2", "CHAR", "NUMBER", "DATE").contains(kind))
                    result.add(new Column(name, kind, p == null ? 0 : p, s == null ? 0 : s));
            });
        if (result.isEmpty()) throw new TrinoException(NOT_SUPPORTED, "Table has no supported Oracle columns");
        return result;
    }
    static Type type(Column c) {
        if (c.kind().equals("DATE")) return TimestampType.TIMESTAMP_SECONDS;
        if (c.kind().equals("NUMBER") && c.precision() > 0 && c.precision() <= 38 && c.scale() >= 0 && c.scale() <= c.precision()) {
            if (c.scale() == 0 && c.precision() <= 18) return BigintType.BIGINT;
            return DecimalType.createDecimalType(c.precision(), c.scale());
        }
        return VarcharType.VARCHAR;
    }
    static ColumnMetadata metadata(Column c) { return new ColumnMetadata(OraClient.lower(c.name()), type(c)); }
    @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
        return new ConnectorTableMetadata(getTableName(session, table), columns((Table) table).stream().map(OraMetadata::metadata).toList());
    }
    @Override public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
        Map<String, ColumnHandle> result = new LinkedHashMap<>();
        columns((Table) table).forEach(c -> result.put(OraClient.lower(c.name()), c));
        return result;
    }
    @Override public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle table, ColumnHandle column) {
        return metadata((Column) column);
    }
    @Override public Map<SchemaTableName, List<ColumnMetadata>> listTableColumns(ConnectorSession session, SchemaTablePrefix prefix) {
        Map<SchemaTableName, List<ColumnMetadata>> result = new LinkedHashMap<>();
        for (SchemaTableName table : listTables(session, prefix.getSchema())) {
            if (!prefix.matches(table)) continue;
            try {
                result.put(table, columns(new Table(OraClient.upper(table.getSchemaName()), OraClient.upper(table.getTableName())))
                    .stream().map(OraMetadata::metadata).toList());
            } catch (TrinoException e) {
                if (!e.getErrorCode().equals(NOT_SUPPORTED.toErrorCode())) throw e;
            }
        }
        return result;
    }
}
