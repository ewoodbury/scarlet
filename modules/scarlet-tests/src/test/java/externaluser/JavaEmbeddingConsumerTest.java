package externaluser;

import com.ewoodbury.scarlet.core.MemoryLimitExceededException;
import com.ewoodbury.scarlet.core.ScarletException;
import com.ewoodbury.scarlet.core.ScarletResourceException;
import com.ewoodbury.scarlet.core.ScarletUnsupportedException;
import com.ewoodbury.scarlet.core.ScarletUserException;
import com.ewoodbury.scarlet.javaapi.Batch;
import com.ewoodbury.scarlet.javaapi.Cancellation;
import com.ewoodbury.scarlet.javaapi.ColumnView;
import com.ewoodbury.scarlet.javaapi.Cursor;
import com.ewoodbury.scarlet.javaapi.ScarletEngine;
import com.ewoodbury.scarlet.javaapi.QueryOptions;
import com.ewoodbury.scarlet.javaapi.Row;
import com.ewoodbury.scarlet.javaapi.Table;
import com.ewoodbury.scarlet.javaapi.sql.Engine;
import com.ewoodbury.scarlet.javaapi.sql.QueryResult;
import com.ewoodbury.scarlet.javaapi.sql.Sql;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;

/**
 * Real Java consumer tests for the embedding facade from outside every scarlet package: only
 * `java.*` types plus the public Java API, with plain assertions (an `AssertionError` on any
 * mismatch). The ScalaTest suite `externaluser.TestExternalUserJavaEmbedding` invokes every method
 * so `sbt test` runs them. The Java file holds the assertions, mirroring
 * `com.ewoodbury.scarlet.javaapi.JavaApiInteropTest`, but the consumer view tested here is the
 * `externaluser` one: boxed types, `java.util.Map` tables, and `instanceof` checks on the
 * classified failure traits.
 */
public final class JavaEmbeddingConsumerTest {

    private JavaEmbeddingConsumerTest() {
    }

    /**
     * Nullable builder columns read back as Java `null` through `collect` and SQL rows, and as
     * `false` presence bits through `openCursor`; decimal columns carry their unscaled `Long`s.
     */
    public static void nullsRoundTrip() {
        Table people = Table.builder()
                .nullableInt32("id", new int[] {1, 2, 3}, new boolean[] {true, true, false})
                .nullableUtf8("note", new String[] {"x", "y", "z"},
                        new boolean[] {true, false, true})
                .nullableDecimal("amount", 10, 2, new long[] {12345L, 67L, 89L},
                        new boolean[] {true, false, true})
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("people", people);

        ScarletEngine engine = ScarletEngine.create();
        try {
            Row[] rows = engine.collect(people);
            checkEquals(3, rows.length, "collected row count");
            checkEquals(Integer.valueOf(1), rows[0].values()[0], "first id");
            checkEquals("x", rows[0].values()[1], "first note");
            checkEquals(Long.valueOf(12345L), rows[0].values()[2], "first unscaled decimal");
            checkEquals(Integer.valueOf(2), rows[1].values()[0], "second id");
            checkEquals(null, rows[1].values()[1], "a null note boxes as Java null");
            checkEquals(null, rows[1].values()[2], "a null decimal boxes as Java null");
            checkEquals(null, rows[2].values()[0], "a null id boxes as Java null");
            checkEquals("z", rows[2].values()[1], "third note");

            Cursor cursor = engine.openCursor(people);
            try {
                int seen = 0;
                while (cursor.hasNext()) {
                    Batch batch = cursor.next();
                    ColumnView id = batch.column("id");
                    checkEquals("Int32", id.kind(), "id kind");
                    boolean[] idPresent = id.present();
                    check(idPresent[0] && idPresent[1] && !idPresent[2], "id presence bits");
                    ColumnView note = batch.column("note");
                    boolean[] notePresent = note.present();
                    check(notePresent[0] && !notePresent[1] && notePresent[2], "note presence bits");
                    ColumnView amount = batch.column("amount");
                    checkEquals("Decimal(10, 2)", amount.kind(), "decimal kind");
                    long[] unscaled = amount.longValues();
                    checkEquals(12345L, unscaled[0], "first unscaled decimal through the cursor");
                    checkEquals(89L, unscaled[2], "third unscaled decimal through the cursor");
                    seen += batch.rowCount();
                }
                checkEquals(3, seen, "rows seen through the cursor");
            } finally {
                cursor.close();
            }

            try (Engine sqlEngine = Engine.create()) {
                QueryResult result = sqlEngine.sql("select id, note, amount from people",
                        tables);
                check(!result.isScalar(), "a projection is rows");
                Row[] sqlRows = result.rows();
                checkEquals(3, sqlRows.length, "SQL row count");
                checkEquals(null, sqlRows[1].values()[1], "SQL null note");
                checkEquals(null, sqlRows[2].values()[0], "SQL null id");
                checkEquals(Long.valueOf(89L), sqlRows[2].values()[2], "SQL unscaled decimal");
            }
        } finally {
            engine.close();
        }
    }

    /**
     * Float32 (including values not exactly representable), decimal unscaled longs, and DATE and
     * TIMESTAMP results round-trip: the builder has no temporal column, so temporal values come
     * from SQL casts over Utf8 columns, boxed as `Integer` days and `Long` microseconds.
     */
    public static void valueRoundTrips() {
        Table values = Table.builder()
                .float32("ratio", new float[] {0.1f, 16777217f, -2.5f})
                .decimal("price", 10, 2, new long[] {123456L, -7L, 500000L})
                .build();
        Table dates = Table.builder()
                .nullableUtf8("day",
                        new String[] {"1970-01-02", "1969-12-30", "2020-01-02", ""},
                        new boolean[] {true, true, true, false})
                .nullableUtf8("moment",
                        new String[] {"1970-01-02 05:06:07", "1969-12-31T23:59:59.5",
                                "2020-06-07T08:09:10", ""},
                        new boolean[] {true, true, true, false})
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("values", values);
        tables.put("dates", dates);

        ScarletEngine engine = ScarletEngine.create();
        try {
            Row[] rows = engine.collect(values);
            checkEquals(3, rows.length, "collected row count");
            checkEquals(Float.valueOf(0.1f), rows[0].values()[0],
                    "0.1f (not exactly representable in decimal) boxes as Float");
            checkEquals(Float.valueOf(16777217f), rows[1].values()[0],
                    "2^24+1 rounds to 2^24 in Float and boxes unchanged");
            checkEquals(Float.valueOf(-2.5f), rows[2].values()[0], "negative float32");
            checkEquals(Long.valueOf(123456L), rows[0].values()[1], "first unscaled decimal");
            checkEquals(Long.valueOf(-7L), rows[1].values()[1], "negative unscaled decimal");

            Cursor cursor = engine.openCursor(values);
            try {
                int seen = 0;
                while (cursor.hasNext()) {
                    Batch batch = cursor.next();
                    ColumnView ratio = batch.column("ratio");
                    checkEquals("Float32", ratio.kind(), "float32 kind");
                    float[] ratios = ratio.floatValues();
                    check(ratios[0] == 0.1f && ratios[1] == 16777217f && ratios[2] == -2.5f,
                            "float32 values through the cursor");
                    ColumnView price = batch.column("price");
                    checkEquals("Decimal(10, 2)", price.kind(), "decimal kind");
                    checkEquals(500000L, price.longValues()[2], "decimal through the cursor");
                    seen += batch.rowCount();
                }
                checkEquals(3, seen, "rows seen through the cursor");
            } finally {
                cursor.close();
            }

            try (Engine sqlEngine = Engine.create()) {
                QueryResult dayResult = sqlEngine.sql(
                        "select cast(day as date) as d from dates", tables);
                Row[] dayRows = dayResult.rows();
                checkEquals(4, dayRows.length, "cast row count");
                checkEquals(Integer.valueOf(1), dayRows[0].values()[0],
                        "date boxes as Integer days");
                checkEquals(Integer.valueOf(-2), dayRows[1].values()[0],
                        "a 1969 date is negative");
                checkEquals(Integer.valueOf(18263), dayRows[2].values()[0],
                        "2020-01-02 in days");
                checkEquals(null, dayRows[3].values()[0], "a null date string casts to null");

                QueryResult tsResult = sqlEngine.sql(
                        "select cast(moment as timestamp) as ts from dates", tables);
                Row[] tsRows = tsResult.rows();
                checkEquals(Long.valueOf(104_767_000_000L), tsRows[0].values()[0],
                        "timestamp boxes as Long microseconds");
                checkEquals(Long.valueOf(-500_000L), tsRows[1].values()[0],
                        "a 1969 timestamp is negative");
                checkEquals(Long.valueOf(1_591_517_350_000_000L), tsRows[2].values()[0],
                        "2020-06-07T08:09:10 in microseconds");
                checkEquals(null, tsRows[3].values()[0], "a null timestamp string casts to null");

                Cursor castCursor = dayResult.openCursor();
                try {
                    int seen = 0;
                    while (castCursor.hasNext()) {
                        Batch batch = castCursor.next();
                        ColumnView day = batch.column("d");
                        checkEquals("Date", day.kind(), "cast column kind is Date");
                        seen += batch.rowCount();
                    }
                    checkEquals(4, seen, "cast rows seen through the cursor");
                } finally {
                    castCursor.close();
                }
            }
        } finally {
            engine.close();
        }
    }

    /**
     * The documented error contract from a Java caller: bad SQL, an unknown table or column, an
     * unsupported statement, and a memory limit all surface as `IllegalArgumentException` and as
     * the classified traits via `instanceof`, with the documented messages.
     */
    public static void errorContract() {
        Table orders = Table.builder()
                .utf8("customer", new String[] {"a", "b", "a", "b", "a"})
                .int64("amount", new long[] {10L, 20L, 30L, 40L, 50L})
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("orders", orders);

        Engine engine = Engine.create();
        try {
            try {
                engine.sql( "", tables);
                throw new AssertionError("expected an empty-statement failure");
            } catch (IllegalArgumentException failed) {
                check(failed instanceof ScarletException, "an empty statement is a ScarletException");
                check(failed instanceof ScarletUserException,
                        "an empty statement is a ScarletUserException");
                checkEquals("requirement failed: sql must not be empty", failed.getMessage(),
                        "empty-statement message");
            }
            try {
                engine.sql( "select id from missing", tables);
                throw new AssertionError("expected an unknown-table failure");
            } catch (IllegalArgumentException failed) {
                check(failed instanceof ScarletUserException,
                        "an unknown table is a ScarletUserException");
                checkEquals("table missing is not registered", failed.getMessage(),
                        "unknown-table message");
            }
            try {
                engine.sql( "select missing from orders", tables);
                throw new AssertionError("expected an unknown-column failure");
            } catch (IllegalArgumentException failed) {
                check(failed instanceof ScarletUserException,
                        "an unknown column is a ScarletUserException");
                checkEquals("column missing is not in the table", failed.getMessage(),
                        "unknown-column message");
            }
            try {
                engine.sql( "delete from orders", tables);
                throw new AssertionError("expected an unsupported-statement failure");
            } catch (IllegalArgumentException failed) {
                check(failed instanceof ScarletUnsupportedException,
                        "an unsupported statement is a ScarletUnsupportedException");
                checkEquals("DELETE is not supported", failed.getMessage(),
                        "unsupported-statement message");
            }
            QueryOptions tight = QueryOptions.builder()
                    .memoryLimitBytes(1L)
                    .build();
            try {
                engine.sql(
                        "select customer, sum(amount) as total from orders group by customer",
                        tables, tight).rows();
                throw new AssertionError("expected a memory-limit failure");
            } catch (MemoryLimitExceededException failed) {
                check(failed instanceof ScarletResourceException,
                        "a memory limit is a ScarletResourceException");
                check(failed instanceof IllegalArgumentException,
                        "a memory limit stays an IllegalArgumentException");
                checkEquals(1L, failed.limitBytes(), "the limit is reported");
                check(failed.observedBytes() > 1L, "the observed bytes are reported");
                check(failed.getMessage().contains("limit is 1 bytes"),
                        "the memory-limit message names the limit");
            }
        } finally {
            engine.close();
        }
    }

    /**
     * A pre-cancelled `Cancellation` fails with `CancellationException`; a one-nanosecond
     * timeout on a query that cannot finish that fast fails with `TimeoutException` and fires the
     * handle's token; the engine stays usable after both.
     */
    public static void cancellationAndTimeout() {
        Table orders = Table.builder()
                .int64("amount", new long[] {10L, 20L, 30L})
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("orders", orders);

        ScarletEngine engine = ScarletEngine.create();
        Engine sqlEngine = Engine.create();
        try {
            Cancellation handle = Cancellation.create();
            check(!handle.isCancelled(), "a fresh handle is not cancelled");
            handle.cancel();
            check(handle.isCancelled(), "a cancelled handle reports cancelled");
            QueryOptions cancelled = QueryOptions.builder()
                    .cancellation(handle)
                    .build();
            try {
                sqlEngine.sql("select sum(amount) as total from orders", tables, cancelled);
                throw new AssertionError("expected CancellationException for a cancelled query");
            } catch (CancellationException expected) {
                // the documented cooperative-cancellation failure
            }

            // A 1-ns timeout fires on the shared watchdog within microseconds; the 65,536-row
            // group-by runs for milliseconds, so every path through it passes a checkpoint after
            // the fire. The handle's token firing is the oracle, not the clock.
            int bigRows = 1 << 16;
            int[] big = new int[bigRows];
            for (int i = 0; i < bigRows; i++) {
                big[i] = i % 97;
            }
            Table bigTable = Table.builder().int32("n", big).build();
            Map<String, Table> bigTables = new HashMap<>();
            bigTables.put("big", bigTable);
            Cancellation timeoutHandle = Cancellation.create();
            QueryOptions tinyTimeout = QueryOptions.builder()
                    .timeout(Duration.ofNanos(1L))
                    .cancellation(timeoutHandle)
                    .build();
            try {
                runRows(sqlEngine, "select n, count(*) as c from big group by n", bigTables,
                        tinyTimeout);
                throw new AssertionError("expected TimeoutException for an elapsed timeout");
            } catch (TimeoutException expected) {
                check(expected.getMessage().contains("query timed out"),
                        "the timeout message is the documented one");
            }
            check(timeoutHandle.isCancelled(), "the timeout fired the query's token");

            // The engine stays usable after a cancellation and a timeout.
            checkEquals(3L, engine.count(orders), "the engine works after the failures");
            QueryResult total = sqlEngine.sql(
                    "select sum(amount) as total from orders", tables);
            check(total.isScalar(), "sum is a scalar");
            checkEquals(60L, total.scalarValue(), "the sum after the failures");
        } finally {
            engine.close();
            sqlEngine.close();
        }
    }

    /**
     * `ScarletEngine.close()` and `Cursor.close()` are idempotent; actions and SQL row results
     * bound to a closed engine throw `IllegalStateException`; a borrowed `ExecutorService`
     * outlives the engine.
     */
    public static void closeAndLifecycle() {
        Table table = Table.builder()
                .int32("id", new int[] {1, 2, 3})
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("t", table);

        ScarletEngine engine = ScarletEngine.create();
        Engine sqlEngine = Engine.create();
        check(!engine.isClosed(), "a fresh engine is open");
        QueryResult pendingSql = sqlEngine.sql("select id from t", tables);
        engine.close();
        sqlEngine.close();
        engine.close();
        check(engine.isClosed(), "close is idempotent and marks the engine closed");
        try {
            engine.count(table);
            throw new AssertionError("expected IllegalStateException for an action after close");
        } catch (IllegalStateException expected) {
            // the documented failure after close
        }
        try {
            engine.collect(table);
            throw new AssertionError("expected IllegalStateException for collect after close");
        } catch (IllegalStateException expected) {
            // the documented failure after close
        }
        try {
            engine.openCursor(table);
            throw new AssertionError("expected IllegalStateException for a cursor after close");
        } catch (IllegalStateException expected) {
            // the documented failure after close
        }
        try {
            pendingSql.rows();
            throw new AssertionError("expected IllegalStateException for SQL rows after close");
        } catch (IllegalStateException expected) {
            // row results stay bound to their engine
        }
        try {
            pendingSql.openCursor();
            throw new AssertionError("expected IllegalStateException for a SQL cursor after close");
        } catch (IllegalStateException expected) {
            // cursor results stay bound to their engine
        }

        ScarletEngine open = ScarletEngine.create();
        try {
            Cursor cursor = open.openCursor(table);
            cursor.close();
            cursor.close();
            check(!cursor.hasNext(), "a closed cursor has no next batch");
            try {
                cursor.next();
                throw new AssertionError("expected NoSuchElementException after close");
            } catch (NoSuchElementException expected) {
                // the documented behaviour after close
            }
        } finally {
            open.close();
        }

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            ScarletEngine borrowed = ScarletEngine.create(pool);
            check(!borrowed.isClosed(), "a borrowed-pool engine is open");
            borrowed.close();
            check(!pool.isShutdown(), "a borrowed pool keeps running after close");
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * One engine and one table serve many sequential queries — SQL scalar, SQL rows, a cursor,
     * count, and collect — with stable results, and the table stays reusable after earlier
     * results are consumed.
     */
    public static void multiQueryReuse() {
        Table orders = Table.builder()
                .utf8("customer", new String[] {"a", "b", "a", "b", "a"})
                .int64("amount", new long[] {10L, 20L, 30L, 40L, 50L})
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("orders", orders);

        ScarletEngine engine = ScarletEngine.create();
        Engine sqlEngine = Engine.create();
        try {
            QueryResult first = sqlEngine.sql(
                    "select sum(amount) as total from orders", tables);
            check(first.isScalar(), "sum is a scalar");
            checkEquals(150L, first.scalarValue(), "first sum");

            QueryResult rowsA = sqlEngine.sql(
                    "select customer, amount from orders", tables);
            Row[] before = rowsA.rows();
            checkEquals(5, before.length, "row count before the cursor");

            QueryResult filtered = sqlEngine.sql(
                    "select customer from orders where amount > 20", tables);
            Cursor cursor = filtered.openCursor();
            try {
                int seen = 0;
                while (cursor.hasNext()) {
                    seen += cursor.next().rowCount();
                }
                checkEquals(3, seen, "rows through the cursor");
            } finally {
                cursor.close();
            }

            checkEquals(5L, engine.count(orders), "count after the cursor was consumed");
            checkEquals(5, engine.collect(orders).length, "the table is reusable after results");

            QueryResult rowsB = sqlEngine.sql(
                    "select customer, amount from orders", tables);
            Row[] after = rowsB.rows();
            checkEquals(before.length, after.length, "stable row count");
            for (int i = 0; i < before.length; i++) {
                check(java.util.Arrays.deepEquals(before[i].values(), after[i].values()),
                        "stable row " + i + " cells");
            }

            QueryResult again = sqlEngine.sql(
                    "select sum(amount) as total from orders", tables);
            check(again.isScalar(), "sum is a scalar again");
            checkEquals(150L, again.scalarValue(), "the same sum after every reuse");
        } finally {
            engine.close();
            sqlEngine.close();
        }
    }

    /**
     * `Engine.sql` and `Engine.explain` are the Java SQL entry. The engine closes with the
     * try-with-resources, and the grouped total matches `Sql.run`.
     */
    public static void engineSqlAndExplain() {
        Table orders = Table.builder()
                .utf8("customer", new String[] {"ada", "ada", "grace"})
                .int64("amount", new long[] {40L, 15L, 20L})
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("orders", orders);
        try (Engine engine = Engine.create()) {
            QueryResult grouped = engine.sql(
                    "select customer, sum(amount) as total from orders group by customer order by customer",
                    tables);
            check(!grouped.isScalar(), "group result is rows");
            Row[] rows = grouped.rows();
            checkEquals(2, rows.length, "group count");
            checkEquals("ada", rows[0].values()[0], "first customer");
            checkEquals(Long.valueOf(55L), rows[0].values()[1], "ada total");
            checkEquals("grace", rows[1].values()[0], "second customer");
            checkEquals(Long.valueOf(20L), rows[1].values()[1], "grace total");
            QueryResult bound = engine.sql(
                    "select customer, amount from orders where amount >= ? "
                            + "order by customer, amount",
                    tables,
                    java.util.Arrays.asList(20L),
                    QueryOptions.builder().maxResultRows(10L).build());
            check(!bound.isScalar(), "bound result is rows");
            Row[] boundRows = bound.rows();
            checkEquals(2, boundRows.length, "bound row count");
            checkEquals("ada", boundRows[0].values()[0], "bound first customer");
            checkEquals(Long.valueOf(40L), boundRows[0].values()[1], "bound first amount");
            checkEquals("grace", boundRows[1].values()[0], "bound second customer");
            checkEquals(Long.valueOf(20L), boundRows[1].values()[1], "bound second amount");
            String plan = engine.explain("select customer from orders", tables);
            check(!plan.isEmpty(), "explain returns the plan description");
        }
    }

    /**
     * Runs a SQL row result to completion. The facade's query timeout surfaces as the checked
     * {@link TimeoutException} at runtime, which a call site can only catch through a method
     * that declares it.
     */
    private static void runRows(
            Engine engine,
            String sql,
            Map<String, Table> tables,
            QueryOptions options)
            throws TimeoutException {
        engine.sql(sql, tables, options).rows();
    }

    private static void check(boolean condition, String what) {
        if (!condition) {
            throw new AssertionError(what);
        }
    }

    private static void checkEquals(Object expected, Object actual, String what) {
        if (!java.util.Objects.equals(expected, actual)) {
            throw new AssertionError(what + ": expected " + expected + ", got " + actual);
        }
    }
}
