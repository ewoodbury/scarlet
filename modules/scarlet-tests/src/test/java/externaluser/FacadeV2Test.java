package externaluser;

import com.ewoodbury.scarlet.core.ScarletUserFailure;
import com.ewoodbury.scarlet.javaapi.ColumnView;
import com.ewoodbury.scarlet.javaapi.Columns;
import com.ewoodbury.scarlet.javaapi.Cursor;
import com.ewoodbury.scarlet.javaapi.ExecutionMetrics;
import com.ewoodbury.scarlet.javaapi.Measured;
import com.ewoodbury.scarlet.javaapi.MetricsListener;
import com.ewoodbury.scarlet.javaapi.MetricsListeners;
import com.ewoodbury.scarlet.javaapi.Row;
import com.ewoodbury.scarlet.javaapi.ScarletEngine;
import com.ewoodbury.scarlet.javaapi.Table;
import com.ewoodbury.scarlet.javaapi.TableSource;
import com.ewoodbury.scarlet.javaapi.io.Io;
import com.ewoodbury.scarlet.javaapi.parquet.Compression;
import com.ewoodbury.scarlet.javaapi.parquet.Parquet;
import com.ewoodbury.scarlet.javaapi.sql.QueryResult;
import com.ewoodbury.scarlet.javaapi.sql.Sql;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * Java consumer tests for the facade v2 surface, from outside every scarlet package. The Scala
 * suite {@code externaluser.TestExternalUserFacadeV2} invokes every method.
 */
public final class FacadeV2Test {

    private FacadeV2Test() {
    }

    /** CSV and NDJSON round-trip through the Java facade, including a null and a custom delimiter. */
    public static void textRoundTrip() throws Exception {
        Table people = Table.builder()
                .int32("id", new int[] {1, 2})
                .nullableUtf8("name", new String[] {"ada", "ignored"}, new boolean[] {true, false})
                .build();
        Columns columns = Columns.builder().int32("id").utf8("name").build();
        Path directory = Files.createTempDirectory("scarlet-facade");
        try {
            Path csv = directory.resolve("people.csv");
            Io.writeCsv(people, csv);
            Row[] fromCsv = collect(Io.readCsv(csv, columns));
            checkEquals(2, fromCsv.length, "csv rows");
            checkEquals(Integer.valueOf(1), fromCsv[0].values()[0], "csv id");
            checkEquals("ada", fromCsv[0].values()[1], "csv name");
            checkEquals(null, fromCsv[1].values()[1], "csv null name");

            Path semi = directory.resolve("people-semi.csv");
            Io.writeCsv(people, semi, ';');
            String text = Files.readString(semi);
            check(text.contains(";"), "semicolon delimiter was written");
            Row[] fromSemi = collect(Io.readCsv(semi, columns, ';'));
            checkEquals("ada", fromSemi[0].values()[1], "semicolon name");

            Path ndjson = directory.resolve("people.ndjson");
            Io.writeNdjson(people, ndjson);
            Row[] fromNdjson = collect(Io.readNdjson(ndjson, columns));
            checkEquals(null, fromNdjson[1].values()[1], "ndjson null name");
            checkEquals(Integer.valueOf(2), fromNdjson[1].values()[0], "ndjson id");
        } finally {
            delete(directory);
        }
    }

    /** An uncompressed file and a Snappy file round-trip, including a null. */
    public static void parquetRoundTrip() throws Exception {
        Table people = Table.builder()
                .int32("id", new int[] {1, 2})
                .nullableUtf8("name", new String[] {"ada", "ignored"}, new boolean[] {true, false})
                .build();
        Columns columns = Columns.builder().int32("id").utf8("name").build();
        Path directory = Files.createTempDirectory("scarlet-parquet-facade");
        try {
            Path plain = directory.resolve("people.parquet");
            Parquet.write(people, plain);
            Row[] fromPlain = collect(Parquet.read(plain, columns));
            checkEquals("ada", fromPlain[0].values()[1], "plain parquet name");
            checkEquals(null, fromPlain[1].values()[1], "plain parquet null");

            Path snappy = directory.resolve("people.snappy.parquet");
            Parquet.write(people, snappy, Compression.Snappy);
            Row[] fromSnappy = collect(Parquet.read(snappy, columns));
            checkEquals(Integer.valueOf(2), fromSnappy[1].values()[0], "snappy parquet id");
            checkEquals(null, fromSnappy[1].values()[1], "snappy parquet null");
        } finally {
            delete(directory);
        }
    }

    /** A Java TableSource is a real table: SQL and collect see its rows, and a null stays null. */
    public static void tableSource() {
        Table people = Table.from(new Names());
        ScarletEngine engine = ScarletEngine.create();
        try {
            Row[] rows = engine.collect(people);
            checkEquals(2, rows.length, "source rows");
            checkEquals("ada", rows[0].values()[1], "source name");
            checkEquals(null, rows[1].values()[1], "source null name");

            Map<String, Table> tables = new HashMap<>();
            tables.put("people", people);
            QueryResult result = Sql.run("select name from people where id = 1", tables);
            Row[] selected = result.rows();
            checkEquals(1, selected.length, "sql source rows");
            checkEquals("ada", selected[0].values()[0], "sql source name");
        } finally {
            engine.close();
        }
    }

    /** Typed accessors agree with the cells the builder stored, and a null accessor returns null. */
    public static void typedAccessors() {
        UUID id = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        byte[] bytes = new byte[] {1, 2, 3};
        Table events = Table.builder()
                .decimal("amount", 4, 2, new long[] {150L})
                .date("day", new int[] {0})
                .timestamp("ts", new long[] {1_500_000L})
                .time("clock", new long[] {3_600_000_000L})
                .uuid("id", new long[] {id.getMostSignificantBits()}, new long[] {id.getLeastSignificantBits()})
                .binary("blob", new byte[][] {bytes})
                .nullableInt32("missing", new int[] {1}, new boolean[] {false})
                .build();
        Row row = collect(events)[0];
        checkEquals(new BigDecimal("1.50"), row.decimal(0), "decimal");
        checkEquals(LocalDate.of(1970, 1, 1), row.localDate(1), "date");
        checkEquals(
                LocalDateTime.ofInstant(Instant.ofEpochSecond(1, 500_000_000), ZoneOffset.UTC),
                row.localDateTime(2),
                "timestamp");
        checkEquals(Instant.ofEpochSecond(1, 500_000_000), row.instant(2), "instant");
        checkEquals(LocalTime.ofSecondOfDay(3600), row.localTime(3), "time");
        checkEquals(id, row.uuid(4), "uuid");
        check(Arrays.equals(bytes, row.bytes(5)), "binary bytes");
        check(row.isNull(6), "null cell");
        checkEquals(null, row.decimal(6) == null ? null : row.decimal(6), "null stays off decimal");
        boolean refused = false;
        try {
            row.localDate(0);
        } catch (IllegalArgumentException error) {
            refused = error.getMessage().contains("not a date");
        }
        check(refused, "a decimal is not a date");
    }

    /** A row stream yields the SQL rows and closes, and a scalar has no stream. */
    public static void rowStream() {
        Table people = Table.builder().int32("id", new int[] {1, 2}).build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("people", people);
        QueryResult rows = Sql.run("select id from people", tables);
        try (Stream<Row> stream = rows.stream()) {
            Integer[] ids = stream.map(row -> (Integer) row.values()[0]).toArray(Integer[]::new);
            checkEquals(2, ids.length, "stream rows");
            checkEquals(Integer.valueOf(1), ids[0], "first stream id");
            checkEquals(Integer.valueOf(2), ids[1], "second stream id");
        }
        QueryResult count = Sql.run("select count(*) from people", tables);
        boolean refused = false;
        try {
            count.stream();
        } catch (IllegalStateException error) {
            refused = error.getMessage().contains("scalar");
        }
        check(refused, "a scalar has no row stream");
    }

    /**
     * Projection and limit are forwarded, and the limit is enforced while pulling even when the
     * source ignores it. A limit past one batch still stops before the rest of the source.
     */
    public static void projectionAndLimit() {
        Probe limited = new Probe(10_000);
        Map<String, Table> tables = new HashMap<>();
        tables.put("people", Table.from(limited));
        Row[] rows = Sql.run("select name from people limit 3", tables).rows();
        checkEquals(3, rows.length, "limited rows");
        checkEquals("n0", rows[0].values()[0], "first limited name");
        checkEquals("n2", rows[2].values()[0], "third limited name");
        checkEquals(1, limited.reads, "one limited scan");
        check(limited.projection != null, "projection forwarded");
        checkEquals(1, limited.projection.length, "one projected column");
        checkEquals("name", limited.projection[0], "projected name");
        checkEquals(Long.valueOf(3L), limited.limit, "limit forwarded");
        checkEquals(3, limited.pulls, "did not read past the limit");

        Probe across = new Probe(10_000);
        tables = new HashMap<>();
        tables.put("people", Table.from(across));
        Row[] more = Sql.run("select name from people limit 4097", tables).rows();
        checkEquals(4097, more.length, "rows across a batch");
        checkEquals("n4096", more[4096].values()[0], "name past the first batch");
        checkEquals(4097, across.pulls, "stopped one row past a full batch");
        checkEquals(Long.valueOf(4097L), across.limit, "batch-boundary limit forwarded");
    }

    /** An AutoCloseable iterator is closed when the scan finishes, stops early, or fails. */
    public static void closesIterator() {
        Probe finished = new Probe(4101);
        Row[] rows = collect(Table.from(finished));
        checkEquals(4101, rows.length, "rows across batches");
        checkEquals(Integer.valueOf(4100), rows[4100].values()[0], "last id");
        checkEquals("n4100", rows[4100].values()[1], "last name");
        checkEquals(4101, finished.pulls, "finished scan pulled every row");
        checkEquals(1, finished.closes, "finished scan closed the iterator");

        Probe early = new Probe(10_000);
        Map<String, Table> tables = new HashMap<>();
        tables.put("people", Table.from(early));
        Row[] stopped = Sql.run("select name from people limit 2", tables).rows();
        checkEquals(2, stopped.length, "early rows");
        checkEquals(2, early.pulls, "early scan stopped pulling");
        checkEquals(1, early.closes, "early scan closed the iterator");

        Probe broken = new Probe(10);
        broken.failAt = 1;
        tables = new HashMap<>();
        tables.put("people", Table.from(broken));
        boolean failed = false;
        try {
            Sql.run("select name from people", tables).rows();
        } catch (RuntimeException error) {
            failed = mentionsBoom(error);
        }
        check(failed, "a failing source fails the scan");
        checkEquals(1, broken.closes, "a failing scan closed the iterator");
    }

    /** stream().limit(1) yields one row and closes the source iterator with the stream. */
    public static void streamClosesEarly() {
        Probe source = new Probe(8);
        Map<String, Table> tables = new HashMap<>();
        tables.put("people", Table.from(source));
        QueryResult result = Sql.run("select name from people", tables);
        try (Stream<Row> rows = result.stream().limit(1)) {
            Row row = rows.findFirst().orElseThrow();
            checkEquals("n0", row.values()[0], "first streamed name");
        }
        checkEquals(1, source.closes, "closing the stream closed the iterator");
        try (Stream<Row> again = result.stream().limit(1)) {
            checkEquals(1L, again.count(), "a second early stream still yields one row");
        }
    }

    /** Measured actions return the value and a query id, and a listener observes the run. */
    public static void measuredAndListener() {
        Table people = Table.builder().int32("id", new int[] {1, 2, 3}).build();
        Counting listener = new Counting();
        MetricsListeners.register(listener);
        ScarletEngine engine = ScarletEngine.create();
        try {
            Measured<Long> counted = engine.countMeasured(people);
            checkEquals(Long.valueOf(3L), counted.result(), "measured count");
            check(counted.metrics().queryId().length() > 0, "count query id");
            checkEquals(null, counted.metrics().outputRows(), "a count has no output rows");

            Measured<Row[]> collected = engine.collectMeasured(people);
            checkEquals(3, collected.result().length, "measured rows");
            checkEquals(Long.valueOf(3L), collected.metrics().outputRows(), "collect output rows");
            check(listener.ends >= 2, "listener saw the measured runs");
            check(listener.queryId.length() > 0, "listener query id");
        } finally {
            engine.close();
            MetricsListeners.unregister(listener);
        }
    }

    private static Row[] collect(Table table) {
        ScarletEngine engine = ScarletEngine.create();
        try {
            return engine.collect(table);
        } finally {
            engine.close();
        }
    }

    /** A decimal sum past 18 digits reads exactly from a row, a cursor, and a boxed row. */
    public static void longDecimalSums() {
        BigDecimal most = new BigDecimal("9999999999999999.99");
        BigDecimal total = most.multiply(new BigDecimal(3));
        Map<String, Table> tables = new HashMap<>();
        tables.put("t", Table.builder().decimal("d", 18, 2, new BigDecimal[] {most, most, most}).build());
        String sql = "select sum(d) as v from t";
        Row row = Sql.run(sql, tables).rows()[0];
        checkEquals(total, row.decimal(0), "row decimal");
        checkEquals(total.unscaledValue(), row.values()[0], "boxed unscaled value");
        try (Cursor cursor = Sql.run(sql, tables).openCursor()) {
            check(cursor.hasNext(), "one batch");
            ColumnView sum = cursor.next().column("v");
            checkEquals(total, sum.decimals()[0], "view decimals");
            refusedArgument(() -> sum.decimalUnscaled(), "more than 18 digits");
        }
        refusedArgument(() -> Columns.builder().decimal("d", 19, 2), "decimal precision 19");
    }

    /**
     * Java array builders and columnar views stay unboxed: dates, times, decimals, bytes, and
     * UUIDs round-trip, copies stay private, and a kind or scale mismatch is a user failure.
     */
    public static void typedColumnArrays() {
        UUID id = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        byte[] bytes = new byte[] {1, 2, 3};
        byte[][] blobs = new byte[][] {bytes, new byte[0]};
        Table events = Table.builder()
                .decimal("amount", 4, 2, new BigDecimal[] {new BigDecimal("1.50"), new BigDecimal("0.00")})
                .nullableDecimal(
                        "missingAmount",
                        4,
                        2,
                        new BigDecimal[] {new BigDecimal("1.50"), new BigDecimal("0.00")},
                        new boolean[] {true, false})
                .date("day", new LocalDate[] {LocalDate.of(1970, 1, 1), LocalDate.of(1970, 1, 2)})
                .nullableDate(
                        "missingDay",
                        new LocalDate[] {LocalDate.of(1970, 1, 1), LocalDate.of(1970, 1, 2)},
                        new boolean[] {false, true})
                .timestamp("ts", new Instant[] {Instant.ofEpochSecond(1, 500_000_000), Instant.EPOCH})
                .time("clock", new LocalTime[] {LocalTime.ofSecondOfDay(3600), LocalTime.MIDNIGHT})
                .uuid("id", new UUID[] {id, new UUID(0L, 0L)})
                .nullableUuid("missingId", new UUID[] {id, new UUID(0L, 0L)}, new boolean[] {true, false})
                .binary("blob", blobs)
                .nullableBinary("missingBlob", new byte[][] {bytes, bytes}, new boolean[] {false, true})
                .build();
        bytes[0] = 9;
        ScarletEngine engine = ScarletEngine.create();
        try {
            try (Cursor cursor = engine.openCursor(events)) {
                check(cursor.hasNext(), "one batch");
                var batch = cursor.next();
                checkEquals(2, batch.rowCount(), "rows");
                ColumnView amount = batch.column("amount");
                check(Arrays.equals(new long[] {150L, 0L}, amount.decimalUnscaled()), "decimal unscaled");
                ColumnView day = batch.column("day");
                check(Arrays.equals(new int[] {0, 1}, day.dateDays()), "date days");
                ColumnView ts = batch.column("ts");
                check(Arrays.equals(new long[] {1_500_000L, 0L}, ts.timestampMicros()), "timestamp micros");
                ColumnView clock = batch.column("clock");
                check(Arrays.equals(new long[] {3_600_000_000L, 0L}, clock.timeMicros()), "time micros");
                ColumnView ids = batch.column("id");
                check(Arrays.equals(new long[] {id.getMostSignificantBits(), 0L}, ids.uuidMsbs()), "uuid msb");
                check(Arrays.equals(
                        new long[] {id.getLeastSignificantBits(), 0L}, ids.uuidLsbs()), "uuid lsb");
                ColumnView blob = batch.column("blob");
                byte[][] stored = blob.binaryValues();
                check(Arrays.equals(new byte[] {1, 2, 3}, stored[0]), "binary copy ignores later mutation");
                checkEquals(0, stored[1].length, "empty binary");
                stored[0][0] = 7;
                check(Arrays.equals(new byte[] {1, 2, 3}, blob.binaryValues()[0]), "binary accessor copies");
                check(!batch.column("missingAmount").present()[1], "null decimal");
                check(!batch.column("missingDay").present()[0], "null date");
                check(!batch.column("missingId").present()[1], "null uuid");
                check(!batch.column("missingBlob").present()[0], "null binary");
                refused(() -> amount.dateDays(), "expected Date");
                refused(() -> day.decimalUnscaled(), "expected Decimal");
                refused(() -> ts.timeMicros(), "expected Time");
                refused(() -> clock.timestampMicros(), "expected Timestamp");
                refused(() -> ids.binaryValues(), "expected Binary");
                refused(() -> blob.uuidMsbs(), "expected Uuid");
                refused(() -> blob.uuidLsbs(), "expected Uuid");
            }
            Table empty = Table.builder().date("day", new LocalDate[0]).build();
            checkEquals(0, engine.collect(empty).length, "empty date rows");
        } finally {
            engine.close();
        }

        refusedBuilder(() -> Table.builder()
                .decimal("amount", 4, 2, new BigDecimal[] {new BigDecimal("1.5")})
                .build(), "scale");
        refusedBuilder(() -> Table.builder()
                .decimal("amount", 2, 0, new BigDecimal[] {new BigDecimal("123")})
                .build(), "precision");
        refusedBuilder(() -> Table.builder().uuid("id", new UUID[] {null}).build(), "null");
        refusedBuilder(() -> Table.builder().binary("blob", new byte[][] {null}).build(), "null");
        refusedBuilder(() -> Table.builder()
                .timestamp("ts", new Instant[] {Instant.ofEpochSecond(1, 1)})
                .build(), "microseconds");
    }

    private static void refused(Runnable action, String expected) {
        boolean thrown = false;
        try {
            action.run();
        } catch (ScarletUserFailure error) {
            thrown = String.valueOf(error.getMessage()).contains(expected);
        }
        check(thrown, "kind mismatch mentions " + expected);
    }

    private static void refusedArgument(Runnable action, String expected) {
        boolean thrown = false;
        try {
            action.run();
        } catch (IllegalArgumentException error) {
            thrown = String.valueOf(error.getMessage()).contains(expected);
        }
        check(thrown, "refusal mentions " + expected);
    }

    private static void refusedBuilder(Runnable action, String expected) {
        boolean thrown = false;
        try {
            action.run();
        } catch (ScarletUserFailure error) {
            thrown = String.valueOf(error.getMessage()).contains(expected);
        }
        check(thrown, "builder refusal mentions " + expected);
    }

    private static void delete(Path directory) throws Exception {
        try (var files = Files.walk(directory)) {
            files.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (Exception error) {
                    throw new RuntimeException(error);
                }
            });
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static boolean mentionsBoom(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (String.valueOf(current.getMessage()).contains("boom")) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static void checkEquals(Object expected, Object found, String message) {
        if (expected == null ? found != null : !expected.equals(found)) {
            throw new AssertionError(message + ": expected " + expected + " but found " + found);
        }
    }

    /** Two rows, honoring a projection by name. */
    private static final class Names extends TableSource {

        @Override
        public Columns columns() {
            return Columns.builder().int32("id").utf8("name").build();
        }

        @Override
        public Long estimatedRows() {
            return Long.valueOf(2L);
        }

        @Override
        public Iterator<Object[]> read(String[] projection, Long limit) {
            Object[][] all = new Object[][] {
                    new Object[] {Integer.valueOf(1), "ada"},
                    new Object[] {Integer.valueOf(2), null}
            };
            String[] names = projection == null ? new String[] {"id", "name"} : projection;
            Object[][] projected = new Object[all.length][];
            for (int row = 0; row < all.length; row++) {
                Object[] cells = new Object[names.length];
                for (int column = 0; column < names.length; column++) {
                    cells[column] = "name".equals(names[column]) ? all[row][1] : all[row][0];
                }
                projected[row] = cells;
            }
            return Arrays.asList(projected).iterator();
        }
    }

    /**
     * Rows {@code n0}..{@code n(rows-1)}. Ignores the limit hint. Counts pulls and closes when the
     * iterator is {@code AutoCloseable}.
     */
    private static final class Probe extends TableSource {

        private final int rows;
        private int reads;
        private int pulls;
        private int closes;
        private int failAt = -1;
        private String[] projection;
        private Long limit;

        private Probe(int rows) {
            this.rows = rows;
        }

        @Override
        public Columns columns() {
            return Columns.builder().int32("id").utf8("name").build();
        }

        @Override
        public Iterator<Object[]> read(String[] projection, Long limit) {
            reads += 1;
            this.projection = projection == null ? null : projection.clone();
            this.limit = limit;
            return new Gate();
        }

        /** Yields every row, then records one close. */
        private final class Gate implements Iterator<Object[]>, AutoCloseable {

            private int index;

            @Override
            public boolean hasNext() {
                return index < rows;
            }

            @Override
            public Object[] next() {
                if (index >= rows) {
                    throw new NoSuchElementException("probe is exhausted");
                }
                if (failAt >= 0 && index == failAt) {
                    throw new IllegalStateException("boom");
                }
                int id = index;
                index += 1;
                pulls += 1;
                String[] names = projection == null ? new String[] {"id", "name"} : projection;
                Object[] cells = new Object[names.length];
                for (int column = 0; column < names.length; column++) {
                    cells[column] = "name".equals(names[column]) ? "n" + id : Integer.valueOf(id);
                }
                return cells;
            }

            @Override
            public void close() {
                closes += 1;
            }
        }
    }

    /** Counts start and end events. */
    private static final class Counting extends MetricsListener {

        private int ends;
        private String queryId = "";

        @Override
        public void onQueryEnd(String queryId, ExecutionMetrics metrics) {
            ends += 1;
            this.queryId = queryId;
        }
    }
}
