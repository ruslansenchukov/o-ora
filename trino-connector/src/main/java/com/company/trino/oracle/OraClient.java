package com.company.trino.oracle;
import com.company.spark.oracle.oci.*;
import io.trino.spi.TrinoException;
import java.util.*;
import java.util.function.Consumer;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;

final class OraClient {
    private final String connectString, user, password;
    private final int fetchSize;
    OraClient(Map<String, String> config) {
        Set<String> unknown = new HashSet<>(config.keySet());
        unknown.removeAll(Set.of("oracle.connect-string", "oracle.user", "oracle.password", "oracle.fetch-size"));
        if (!unknown.isEmpty()) throw new IllegalArgumentException("Unknown Oracle native configuration: " + unknown);
        connectString = required(config, "oracle.connect-string");
        user = required(config, "oracle.user");
        password = required(config, "oracle.password");
        fetchSize = Integer.parseInt(config.getOrDefault("oracle.fetch-size", "1000"));
        if (fetchSize < 1 || fetchSize > 10000) throw new IllegalArgumentException("oracle.fetch-size must be 1..10000");
    }
    private static String required(Map<String, String> config, String key) {
        String value = config.get(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + key);
        return value;
    }
    OciConnection connect() { return OciConnection$.MODULE$.connect(connectString, user, password, fetchSize); }
    void query(String sql, List<String> params, Consumer<OciRow> consumer) {
        try (OciConnection connection = connect(); OciStatement statement = connection.prepareStatement(sql)) {
            for (int i = 0; i < params.size(); i++) statement.bindString(i + 1, params.get(i));
            try (OciResultReader rows = statement.executeQuery()) {
                while (rows.hasNext()) consumer.accept(rows.next());
            }
        } catch (RuntimeException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Oracle native metadata query failed", e);
        }
    }
    static String quote(String identifier) { return "\"" + identifier.replace("\"", "\"\"") + "\""; }
    static String lower(String name) { return name.toLowerCase(Locale.ROOT); }
    static String upper(String name) { return name.toUpperCase(Locale.ROOT); }
}
