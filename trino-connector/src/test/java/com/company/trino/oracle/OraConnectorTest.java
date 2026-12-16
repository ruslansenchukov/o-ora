package com.company.trino.oracle;
import org.junit.jupiter.api.Test;
import io.trino.spi.type.*;
import java.util.*;
import static com.company.trino.oracle.OraPlugin.*;
import static org.junit.jupiter.api.Assertions.*;

class OraConnectorTest {
    @Test void mapsExactNumbersAndDates() {
        assertEquals(BigintType.BIGINT, OraMetadata.type(new Column("ID", "NUMBER", 18, 0)));
        assertEquals(DecimalType.createDecimalType(38, 9), OraMetadata.type(new Column("N", "NUMBER", 38, 9)));
        assertEquals(VarcharType.VARCHAR, OraMetadata.type(new Column("N", "NUMBER", 0, 0)));
        assertEquals(TimestampType.TIMESTAMP_SECONDS, OraMetadata.type(new Column("D", "DATE", 0, 0)));
    }
    @Test void quotesIdentifiersAndSupportsCount() {
        assertEquals("SELECT 1 FROM \"HR\".\"T\"", OraRecordSet.sql(new Table("HR", "T"), List.of()));
        assertEquals("\"A\"\"B\"", OraClient.quote("A\"B"));
        assertTrue(OraRecordSet.projection(new Column("N", "NUMBER", 10, 2)).contains("NLS_NUMERIC_CHARACTERS"));
    }
    @Test void validatesConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new OraClient(Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new OraClient(Map.of("oracle.connect-string", "x", "oracle.user", "u", "oracle.password", "p", "oracle.fetch-size", "0")));
        assertEquals("oracle_native", new OraPlugin.Factory().getName());
    }
}
