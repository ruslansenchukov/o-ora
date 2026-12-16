package com.company.trino.oracle;
import com.company.spark.oracle.oci.*;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.connector.*;
import io.trino.spi.type.*;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.*;
import java.util.stream.Collectors;
import static com.company.trino.oracle.OraPlugin.*;

final class OraRecordSet implements RecordSet {
    private final OraClient client;
    private final Table table;
    private final List<Column> columns;
    OraRecordSet(OraClient client, Table table, List<Column> columns) {
        this.client = client; this.table = table; this.columns = List.copyOf(columns);
    }
    @Override public List<Type> getColumnTypes() { return columns.stream().map(OraMetadata::type).toList(); }
    static String projection(Column c) {
        String name = OraClient.quote(c.name());
        return switch (c.kind()) {
            case "NUMBER" -> "TO_CHAR(" + name + ", 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,''')";
            case "DATE" -> "TO_CHAR(" + name + ", 'YYYY-MM-DD HH24:MI:SS', 'NLS_DATE_LANGUAGE=English')";
            default -> name;
        };
    }
    static String sql(Table table, List<Column> columns) {
        String projection = columns.isEmpty() ? "1" : columns.stream().map(OraRecordSet::projection).collect(Collectors.joining(", "));
        return "SELECT " + projection + " FROM " + OraClient.quote(table.owner()) + "." + OraClient.quote(table.name());
    }
    @Override public RecordCursor cursor() { return new Cursor(client, sql(table, columns), getColumnTypes()); }
    static final class Cursor implements RecordCursor {
        private final List<Type> types;
        private OciConnection connection;
        private OciStatement statement;
        private OciResultReader rows;
        private OciRow row;
        private long nanos;
        Cursor(OraClient client, String sql, List<Type> types) {
            this.types = types;
            try {
                connection = client.connect();
                statement = connection.prepareStatement(sql);
                rows = statement.executeQuery();
            } catch (RuntimeException | Error e) { close(); throw e; }
        }
        @Override public long getCompletedBytes() { return 0; }
        @Override public long getReadTimeNanos() { return nanos; }
        @Override public Type getType(int field) { return types.get(field); }
        @Override public boolean advanceNextPosition() {
            if (rows == null) return false;
            long start = System.nanoTime();
            try {
                if (!rows.hasNext()) { close(); return false; }
                row = rows.next();
                return true;
            } catch (RuntimeException | Error e) { close(); throw e; }
            finally { nanos += System.nanoTime() - start; }
        }
        private String value(int field) { return row.getString(field); }
        private BigDecimal decimal(int field) { return new BigDecimal(value(field)).setScale(((DecimalType) getType(field)).getScale()); }
        @Override public boolean isNull(int field) { return row.get(field) == null; }
        @Override public boolean getBoolean(int field) { throw new UnsupportedOperationException(); }
        @Override public long getLong(int field) {
            Type type = getType(field);
            if (type instanceof DecimalType) return decimal(field).unscaledValue().longValueExact();
            if (type instanceof TimestampType) return Math.multiplyExact(LocalDateTime.parse(value(field).replace(' ', 'T')).toEpochSecond(ZoneOffset.UTC), 1000000L);
            return new BigDecimal(value(field)).longValueExact();
        }
        @Override public double getDouble(int field) { throw new UnsupportedOperationException(); }
        @Override public Slice getSlice(int field) { return Slices.utf8Slice(value(field)); }
        @Override public Object getObject(int field) { return Int128.valueOf(decimal(field).unscaledValue()); }
        @Override public void close() {
            closeQuietly(rows); rows = null;
            closeQuietly(statement); statement = null;
            closeQuietly(connection); connection = null;
            row = null;
        }
        private static void closeQuietly(AutoCloseable c) {
            if (c != null) try { c.close(); } catch (Exception ignored) {}
        }
    }
}
