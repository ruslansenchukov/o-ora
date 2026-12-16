package com.company.trino.oracle;
import io.trino.spi.Plugin;
import io.trino.spi.connector.*;
import io.trino.spi.transaction.IsolationLevel;
import java.util.*;

public final class OraPlugin implements Plugin {
    @Override public Iterable<ConnectorFactory> getConnectorFactories() { return List.of(new Factory()); }
    public static final class Factory implements ConnectorFactory {
        @Override public String getName() { return "oracle-native"; }
        @Override public Connector create(String catalogName, Map<String, String> config, ConnectorContext context) {
            return new NativeConnector(new OraClient(config));
        }
    }
    public enum Transaction implements ConnectorTransactionHandle { INSTANCE }
    public record Table(String owner, String name) implements ConnectorTableHandle {}
    public record Column(String name, String kind, int precision, int scale) implements ColumnHandle {}
    public record Split(int index) implements ConnectorSplit {
        @Override public long getRetainedSizeInBytes() { return 32; }
    }
    static final class NativeConnector implements Connector {
        private final OraClient client;
        NativeConnector(OraClient client) { this.client = client; }
        @Override public ConnectorTransactionHandle beginTransaction(IsolationLevel isolation, boolean readOnly, boolean autoCommit) {
            IsolationLevel.checkConnectorSupports(IsolationLevel.READ_COMMITTED, isolation);
            return Transaction.INSTANCE;
        }
        @Override
        public void shutdown() {}

        @Override public ConnectorMetadata getMetadata(ConnectorSession session, ConnectorTransactionHandle transaction) {
            return new OraMetadata(client);
        }
        @Override public ConnectorSplitManager getSplitManager() {
            return (transaction, session, table, dynamicFilterColumns, constraint) -> new FixedSplitSource(new Split(0));
        }
        @Override public ConnectorRecordSetProvider getRecordSetProvider() {
            return new ConnectorRecordSetProvider() {
                @Override public RecordSet getRecordSet(ConnectorTransactionHandle transaction, ConnectorSession session,
                        ConnectorSplit split, ConnectorTableHandle table, List<? extends ColumnHandle> columns) {
                    return new OraRecordSet(client, (Table) table, columns.stream().map(Column.class::cast).toList());
                }
            };
        }
    }
}
