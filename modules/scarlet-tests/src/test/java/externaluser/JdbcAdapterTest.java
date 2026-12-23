package externaluser;

import com.ewoodbury.scarlet.core.ScarletUnsupportedFailure;
import com.ewoodbury.scarlet.javaapi.Row;
import com.ewoodbury.scarlet.javaapi.ScarletEngine;
import com.ewoodbury.scarlet.javaapi.Table;
import com.ewoodbury.scarlet.javaapi.TableSource;
import com.ewoodbury.scarlet.javaapi.io.Jdbc;
import com.ewoodbury.scarlet.javaapi.sql.Engine;

import java.math.BigDecimal;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;

import externaluser.JdbcTestSupport.Column;
import externaluser.JdbcTestSupport.Stub;

import static externaluser.JdbcTestSupport.columns;
import static externaluser.JdbcTestSupport.rows;

/** Java consumer tests for the JDBC ResultSet table source adapter. */
public final class JdbcAdapterTest {

    private JdbcAdapterTest() {
    }

    /** Every supported JDBC type round-trips, SQL NULL becomes a null cell, and the source closes. */
    public static void fullTypeRoundTripAndNulls() {
        UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        UUID otherUuid = UUID.fromString("ffeeddcc-bbaa-9988-7766-554433221100");
        LocalDateTime local = LocalDateTime.of(2024, 2, 29, 12, 34, 56, 123_456_000);
        LocalDate day = LocalDate.of(2024, 2, 29);
        LocalTime clock = LocalTime.of(12, 34, 56);
        OffsetDateTime zoned =
                OffsetDateTime.of(2024, 2, 29, 12, 34, 56, 123_456_000, ZoneOffset.ofHours(2));
        Column[] columns = columns(
                new Column("flag", Types.BOOLEAN, "BOOLEAN"),
                new Column("tiny", Types.TINYINT, "TINYINT"),
                new Column("small", Types.SMALLINT, "SMALLINT"),
                new Column("i", Types.INTEGER, "INTEGER"),
                new Column("big", Types.BIGINT, "BIGINT"),
                new Column("real", Types.REAL, "REAL"),
                new Column("flt", Types.FLOAT, "FLOAT"),
                new Column("dbl", Types.DOUBLE, "DOUBLE"),
                new Column("varchar", Types.VARCHAR, "VARCHAR"),
                new Column("char", Types.CHAR, "CHAR"),
                new Column("longvarchar", Types.LONGVARCHAR, "LONGVARCHAR"),
                new Column("nvarchar", Types.NVARCHAR, "NVARCHAR"),
                new Column("nchar", Types.NCHAR, "NCHAR"),
                new Column("amount", Types.DECIMAL, "DECIMAL", 10, 2),
                new Column("day", Types.DATE, "DATE"),
                new Column("clock", Types.TIME, "TIME"),
                new Column("ts", Types.TIMESTAMP, "TIMESTAMP"),
                new Column("tsz", Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMP_WITH_TIMEZONE"),
                new Column("bin", Types.VARBINARY, "VARBINARY"),
                new Column("uuid", Types.OTHER, "UUID"),
                new Column("uuidObj", Types.OTHER, "OTHER"));
        Object[] values = new Object[] {
                Boolean.TRUE,
                Integer.valueOf(7),
                Integer.valueOf(32000),
                Integer.valueOf(123456),
                Long.valueOf(9_000_000_000L),
                Float.valueOf(1.5f),
                Float.valueOf(2.25f),
                Double.valueOf(3.125d),
                "hello",
                "C",
                "long",
                "nv",
                "N",
                new BigDecimal("123.45"),
                day,
                clock,
                java.sql.Timestamp.valueOf(local),
                zoned,
                new byte[] {1, 2, 3},
                uuid,
                otherUuid
        };
        Stub stub = new Stub(columns, rows(values, new Object[columns.length]));
        ScarletEngine engine = ScarletEngine.create();
        try {
            Table table = Table.from(Jdbc.source(stub.resultSet()));
            checkEquals(21, table.columnCount(), "column count");
            checkEquals("uuidObj", table.columnNames()[20], "last column name");
            Row[] found = engine.collect(table);
            checkEquals(2, found.length, "row count");
            Row first = found[0];
            Object[] boxed = first.values();
            checkEquals(Boolean.TRUE, boxed[0], "bool");
            checkEquals(Integer.valueOf(7), boxed[1], "tinyint");
            checkEquals(Integer.valueOf(32000), boxed[2], "smallint");
            checkEquals(Integer.valueOf(123456), boxed[3], "integer");
            checkEquals(Long.valueOf(9_000_000_000L), boxed[4], "bigint");
            checkEquals(Float.valueOf(1.5f), boxed[5], "real");
            checkEquals(Float.valueOf(2.25f), boxed[6], "float");
            checkEquals(Double.valueOf(3.125d), boxed[7], "double");
            checkEquals("hello", boxed[8], "varchar");
            checkEquals("C", boxed[9], "char");
            checkEquals("long", boxed[10], "longvarchar");
            checkEquals("nv", boxed[11], "nvarchar");
            checkEquals("N", boxed[12], "nchar");
            checkEquals(new BigDecimal("123.45"), first.decimal(13), "decimal");
            checkEquals(day, first.localDate(14), "date");
            checkEquals(clock, first.localTime(15), "time");
            checkEquals(local.toInstant(ZoneOffset.UTC), first.instant(16), "timestamp");
            checkEquals(zoned.toInstant(), first.instant(17), "timestamp with timezone");
            check(java.util.Arrays.equals(new byte[] {1, 2, 3}, first.bytes(18)), "binary");
            checkEquals(uuid, first.uuid(19), "uuid by type name");
            checkEquals(otherUuid, first.uuid(20), "uuid by getObject");
            Row second = found[1];
            for (int ordinal = 0; ordinal < columns.length; ordinal++) {
                check(second.isNull(ordinal), "null cell " + ordinal);
                checkEquals(null, second.values()[ordinal], "boxed null " + ordinal);
            }
            checkEquals(1, stub.closes, "result set closed once");
        } finally {
            engine.close();
        }
    }

    /** SQL projects only the named column and stops pulling at the limit. */
    public static void projectionAndLimit() {
        Stub stub = new Stub(
                columns(
                        new Column("id", Types.INTEGER, "INTEGER"),
                        new Column("name", Types.VARCHAR, "VARCHAR"),
                        new Column("extra", Types.INTEGER, "INTEGER")),
                rows(
                        new Object[] {Integer.valueOf(0), "n0", Integer.valueOf(100)},
                        new Object[] {Integer.valueOf(1), "n1", Integer.valueOf(101)},
                        new Object[] {Integer.valueOf(2), "n2", Integer.valueOf(102)},
                        new Object[] {Integer.valueOf(3), "n3", Integer.valueOf(103)},
                        new Object[] {Integer.valueOf(4), "n4", Integer.valueOf(104)}));
        Map<String, Table> tables = new HashMap<>();
        tables.put("t", Table.from(Jdbc.source(stub.resultSet())));
        Engine engine = Engine.create();
        try {
            Row[] selected = engine.sql("select name from t limit 3", tables).rows();
            checkEquals(3, selected.length, "limited rows");
            checkEquals("n0", selected[0].values()[0], "first name");
            checkEquals("n2", selected[2].values()[0], "third name");
            checkEquals(0, stub.columnReads[0], "id not read");
            checkEquals(0, stub.columnReads[2], "extra not read");
            checkEquals(3, stub.columnReads[1], "name read once per row");
            checkEquals(3, stub.nextCalls, "did not read past limit");
            checkEquals(1, stub.closes, "result set closed once");
        } finally {
            engine.close();
        }
    }

    /** A direct TableSource read honors projection and limit and closes the result set. */
    public static void directReadProjectionAndLimit() throws Exception {
        Stub stub = new Stub(
                columns(
                        new Column("id", Types.INTEGER, "INTEGER"),
                        new Column("name", Types.VARCHAR, "VARCHAR")),
                rows(
                        new Object[] {Integer.valueOf(0), "n0"},
                        new Object[] {Integer.valueOf(1), "n1"},
                        new Object[] {Integer.valueOf(2), "n2"},
                        new Object[] {Integer.valueOf(3), "n3"},
                        new Object[] {Integer.valueOf(4), "n4"}));
        TableSource source = Jdbc.source(stub.resultSet());
        Iterator<Object[]> found = source.read(new String[] {"name"}, Long.valueOf(4));
        int count = 0;
        while (found.hasNext()) {
            Object[] row = found.next();
            checkEquals(1, row.length, "projected width");
            checkEquals("n" + count, row[0], "projected value");
            count++;
        }
        checkEquals(4, count, "rows read");
        checkEquals(0, stub.columnReads[0], "unprojected id not read");
        checkEquals(4, stub.columnReads[1], "name read once per row");
        checkEquals(4, stub.nextCalls, "did not read past limit");
        checkEquals(1, stub.closes, "result set closed once");

        Stub early = new Stub(
                columns(
                        new Column("id", Types.INTEGER, "INTEGER"),
                        new Column("name", Types.VARCHAR, "VARCHAR")),
                rows(
                        new Object[] {Integer.valueOf(0), "n0"},
                        new Object[] {Integer.valueOf(1), "n1"},
                        new Object[] {Integer.valueOf(2), "n2"}));
        Iterator<Object[]> partial = Jdbc.source(early.resultSet()).read(null, Long.valueOf(2));
        checkEquals("n0", partial.next()[1], "first early row");
        ((AutoCloseable) partial).close();
        checkEquals(2, early.nextCalls, "stopped before reading the rest");
        checkEquals(1, early.closes, "early stop closed the result set");
    }

    /** Completion, early stop, and a read failure each close the result set once. */
    public static void closesOnCompletionEarlyStopAndError() {
        Stub finished = new Stub(
                columns(new Column("id", Types.INTEGER, "INTEGER")),
                rows(
                        new Object[] {Integer.valueOf(0)},
                        new Object[] {Integer.valueOf(1)},
                        new Object[] {Integer.valueOf(2)}));
        ScarletEngine engine = ScarletEngine.create();
        Engine sqlEngine = Engine.create();
        try {
            Row[] found = engine.collect(Table.from(Jdbc.source(finished.resultSet())));
            checkEquals(3, found.length, "completed rows");
            checkEquals(1, finished.closes, "completion closed once");

            Stub early = new Stub(
                    columns(new Column("id", Types.INTEGER, "INTEGER")),
                    rows(
                            new Object[] {Integer.valueOf(0)},
                            new Object[] {Integer.valueOf(1)},
                            new Object[] {Integer.valueOf(2)},
                            new Object[] {Integer.valueOf(3)}));
            Map<String, Table> tables = new HashMap<>();
            tables.put("t", Table.from(Jdbc.source(early.resultSet())));
            Row[] stopped = sqlEngine.sql("select id from t limit 2", tables).rows();
            checkEquals(2, stopped.length, "early rows");
            checkEquals(2, early.nextCalls, "early stop did not read past limit");
            checkEquals(1, early.closes, "early stop closed once");

            Stub broken = new Stub(
                    columns(new Column("id", Types.INTEGER, "INTEGER")),
                    rows(
                            new Object[] {Integer.valueOf(0)},
                            new Object[] {Integer.valueOf(1)}));
            broken.failAtNext = 1;
            boolean failed = false;
            try {
                engine.collect(Table.from(Jdbc.source(broken.resultSet())));
            } catch (Exception error) {
                failed = mentions(error, "boom");
            }
            check(failed, "a read failure reaches the caller");
            checkEquals(1, broken.closes, "failure closed once");
        } finally {
            engine.close();
            sqlEngine.close();
        }
    }

    /** An unmapped SQL type is refused with the column and type, and the result set closes. */
    public static void unsupportedTypeRefused() {
        Stub stub = new Stub(
                columns(new Column("payload", Types.BLOB, "BLOB")),
                rows(new Object[] {new byte[] {1}}));
        boolean refused = false;
        try {
            Jdbc.source(stub.resultSet());
        } catch (ScarletUnsupportedFailure error) {
            refused = error.getMessage().contains("payload") && error.getMessage().contains("BLOB");
        }
        check(refused, "BLOB refused naming column and SQL type");
        checkEquals(1, stub.closes, "schema refusal closed the result set");
    }

    /** Temporal values do not shift when the JVM default timezone is not UTC. */
    public static void timezoneIndependentTemporal() {
        TimeZone previous = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
        try {
            Instant instant = Instant.parse("2024-06-01T12:00:00Z");
            LocalDateTime civil = LocalDateTime.of(2024, 6, 1, 12, 0, 0);
            OffsetDateTime zoned =
                    OffsetDateTime.of(2024, 6, 1, 12, 0, 0, 0, ZoneOffset.ofHours(2));
            LocalDate day = LocalDate.of(2024, 6, 1);
            LocalTime time = LocalTime.of(12, 34, 56);
            Stub stub = new Stub(
                    columns(
                            new Column("tsCivil", Types.TIMESTAMP, "TIMESTAMP"),
                            new Column("tsLocal", Types.TIMESTAMP, "TIMESTAMP"),
                            new Column("tszInstant", Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMP_WITH_TIMEZONE"),
                            new Column("tszOffset", Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMP_WITH_TIMEZONE"),
                            new Column("dayValueOf", Types.DATE, "DATE"),
                            new Column("dayLocal", Types.DATE, "DATE"),
                            new Column("timeValueOf", Types.TIME, "TIME"),
                            new Column("timeLocal", Types.TIME, "TIME")),
                    rows(new Object[] {
                        java.sql.Timestamp.valueOf(civil),
                        civil,
                        java.sql.Timestamp.from(instant),
                        zoned,
                        java.sql.Date.valueOf(day),
                        day,
                        java.sql.Time.valueOf(time),
                        time
                    }));
            ScarletEngine engine = ScarletEngine.create();
            try {
                Row row = engine.collect(Table.from(Jdbc.source(stub.resultSet())))[0];
                checkEquals(civil.toInstant(ZoneOffset.UTC), row.instant(0), "civil valueOf timestamp");
                checkEquals(civil.toInstant(ZoneOffset.UTC), row.instant(1), "civil local timestamp");
                checkEquals(instant, row.instant(2), "utc instant timestamp");
                checkEquals(zoned.toInstant(), row.instant(3), "offset timestamp");
                checkEquals(day, row.localDate(4), "valueOf date");
                checkEquals(day, row.localDate(5), "local date");
                checkEquals(time, row.localTime(6), "valueOf time");
                checkEquals(time, row.localTime(7), "local time");
                checkEquals(1, stub.closes, "closed once");
            } finally {
                engine.close();
            }
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    private static boolean mentions(Throwable error, String text) {
        Throwable current = error;
        while (current != null) {
            if (current.getMessage() != null && current.getMessage().contains(text)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void checkEquals(Object expected, Object found, String message) {
        if (expected == null ? found != null : !expected.equals(found)) {
            throw new AssertionError(message + ": expected " + expected + " but found " + found);
        }
    }
}
