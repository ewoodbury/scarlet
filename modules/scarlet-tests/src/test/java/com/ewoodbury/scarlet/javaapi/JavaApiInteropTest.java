package com.ewoodbury.scarlet.javaapi;

import com.ewoodbury.scarlet.javaapi.sql.QueryResult;
import com.ewoodbury.scarlet.javaapi.sql.Sql;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Real Java tests for the embedding facade: only `java.*` types plus the facade, with plain
 * assertions (an `AssertionError` on any mismatch). No test framework; the ScalaTest suite
 * `com.ewoodbury.scarlet.javaapi.JavaApiInteropSuite` invokes every method so `sbt test` runs
 * them.
 */
public final class JavaApiInteropTest {

    private JavaApiInteropTest() {
    }

    /** Builds a table from primitive arrays, then counts and collects it through an engine. */
    public static void buildTableFromArrays() {
        Table table = Table.builder()
                .int32("id", new int[] {1, 2, 3, 4})
                .utf8("name", new String[] {"a", "b", "c", "d"})
                .float64("score", new double[] {1.5, 2.5, 3.5, 4.5})
                .build(2);
        checkEquals(3, table.columnCount(), "column count");
        checkEquals("[id, name, score]", java.util.Arrays.toString(table.columnNames()), "column names");

        ScarletEngine engine = ScarletEngine.create();
        try {
            checkEquals(4L, engine.count(table), "count");
            Row[] rows = engine.collect(table);
            checkEquals(4, rows.length, "collected rows");
            Row first = rows[0];
            checkEquals(3, first.columnCount(), "row column count");
            checkEquals(Integer.valueOf(1), first.values()[0], "first row id");
            checkEquals("a", first.values()[1], "first row name");
            checkEquals(Double.valueOf(1.5), first.values()[2], "first row score");
            Row[] sorted = rows.clone();
            java.util.Arrays.sort(sorted, (left, right) ->
                    Integer.compare((Integer) left.values()[0], (Integer) right.values()[0]));
            checkEquals(Integer.valueOf(4), sorted[3].values()[0], "sorted last id");
        } finally {
            engine.close();
        }
    }

    /** Runs a SQL filter and a GROUP BY aggregate with a scalar `count(*)`, plus explain. */
    public static void sqlFilterAndGroup() {
        Table orders = Table.builder()
                .utf8("customer", new String[] {"a", "b", "a", "b", "a"})
                .int64("amount", new long[] {10L, 20L, 30L, 40L, 50L})
                .build(2);
        Map<String, Table> tables = new HashMap<>();
        tables.put("orders", orders);

        ScarletEngine engine = ScarletEngine.create(2);
        try {
            QueryResult filtered = Sql.run(engine,
                    "select customer, amount from orders where amount > 20 order by customer, amount",
                    tables);
            check(!filtered.isScalar(), "filter result is rows");
            Row[] rows = filtered.rows();
            checkEquals(3, rows.length, "filtered row count");
            checkEquals("a", rows[0].values()[0], "first filtered customer");
            checkEquals(Long.valueOf(30L), rows[0].values()[1], "first filtered amount");
            checkEquals("b", rows[2].values()[0], "last filtered customer");
            checkEquals(Long.valueOf(40L), rows[2].values()[1], "last filtered amount");

            QueryResult grouped = Sql.run(engine,
                    "select customer, sum(amount) as total from orders group by customer order by customer",
                    tables);
            Cursor cursor = grouped.openCursor();
            try {
                int groups = 0;
                while (cursor.hasNext()) {
                    JavaBatch batch = cursor.next();
                    JavaColumn customer = batch.column("customer");
                    JavaColumn total = batch.column("total");
                    checkEquals("Utf8", customer.kind(), "group key kind");
                    checkEquals("Int64", total.kind(), "group sum kind");
                    checkEquals(batch.rowCount(), customer.stringValues().length, "group key width");
                    groups += batch.rowCount();
                }
                checkEquals(2, groups, "group count");
            } finally {
                cursor.close();
            }

            QueryResult counted = Sql.run(engine, "select count(*) as n from orders", tables);
            check(counted.isScalar(), "count(*) is a scalar");
            checkEquals(5L, counted.scalarValue(), "count(*) value");

            String plan = Sql.explain(engine,
                    "select customer from orders where amount > 20", tables);
            check(!plan.isEmpty(), "explain returns the plan description");
        } finally {
            engine.close();
        }
    }

    /** Reads columnar batches through a cursor, including a null cell's presence bit. */
    public static void cursorReadsBatches() {
        Table people = Table.builder()
                .nullableInt32("id", new int[] {1, 2, 3}, new boolean[] {true, true, false})
                .utf8("note", new String[] {"x", "y", "z"})
                .build(1);
        Map<String, Table> tables = new HashMap<>();
        tables.put("people", people);

        ScarletEngine engine = ScarletEngine.create(2);
        try {
            QueryResult result = Sql.run(engine, "select id, note from people", tables);
            Cursor cursor = result.openCursor();
            try {
                int seen = 0;
                boolean sawNull = false;
                while (cursor.hasNext()) {
                    JavaBatch batch = cursor.next();
                    JavaColumn id = batch.column("id");
                    checkEquals("Int32", id.kind(), "id kind");
                    checkEquals("id", id.name(), "id name");
                    int[] ids = id.intValues();
                    boolean[] present = id.present();
                    check(present[0] && present[1] && !present[2], "id presence bits");
                    check(ids[0] == 1 && ids[1] == 2, "id values");
                    JavaColumn note = batch.column(1);
                    checkEquals("note", note.name(), "note name by ordinal");
                    checkEquals("x", note.stringValues()[0], "note value");
                    for (int row = 0; row < present.length; row++) {
                        if (!present[row]) {
                            sawNull = true;
                        }
                    }
                    seen += batch.rowCount();
                }
                checkEquals(3, seen, "rows seen through the cursor");
                check(sawNull, "the null row was seen");
            } finally {
                cursor.close();
            }
            check(!cursor.hasNext(), "a closed cursor has no next batch");
            try {
                cursor.next();
                throw new AssertionError("expected NoSuchElementException after close");
            } catch (NoSuchElementException expected) {
                // the documented behaviour after close
            }
            cursor.close();
        } finally {
            engine.close();
        }
    }

    /** Applies a generous timeout with a memory limit, and cancels a query before it runs. */
    public static void timeoutAndCancellationOptions() {
        Table orders = Table.builder()
                .int64("amount", new long[] {10L, 20L, 30L})
                .build(1);
        Map<String, Table> tables = new HashMap<>();
        tables.put("orders", orders);

        ScarletEngine engine = ScarletEngine.create(2);
        try {
            QueryOptions generous = QueryOptions.builder()
                    .timeout(Duration.ofMinutes(1))
                    .memoryLimitBytes(64L * 1024L * 1024L)
                    .build();
            QueryResult result = Sql.run(engine, "select sum(amount) as total from orders",
                    tables, generous);
            check(result.isScalar(), "sum is a scalar");
            checkEquals(60L, result.scalarValue(), "sum value under options");

            Cancellation cancel = Cancellation.create();
            check(!cancel.isCancelled(), "a fresh handle is not cancelled");
            cancel.cancel();
            check(cancel.isCancelled(), "a cancelled handle reports cancelled");
            QueryOptions cancelled = QueryOptions.builder()
                    .cancellation(cancel)
                    .build();
            try {
                Sql.run(engine, "select sum(amount) as total from orders", tables, cancelled);
                throw new AssertionError("expected CancellationException for a cancelled query");
            } catch (CancellationException expected) {
                // the documented cooperative-cancellation failure
            }
        } finally {
            engine.close();
        }
    }

    /** Closes the engine idempotently, fails actions after close, and keeps a borrowed pool running. */
    public static void engineCloseSemantics() {
        Table table = Table.builder()
                .int32("id", new int[] {1, 2, 3})
                .build(1);

        Map<String, Table> tables = new HashMap<>();
        tables.put("t", table);
        ScarletEngine engine = ScarletEngine.create(2);
        check(!engine.isClosed(), "a fresh engine is open");
        QueryResult pendingSql = Sql.run(engine, "select id from t", tables);
        engine.close();
        engine.close();
        check(engine.isClosed(), "close is idempotent and marks the engine closed");
        try {
            engine.count(table);
            throw new AssertionError("expected IllegalStateException for an action after close");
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
            throw new AssertionError("expected IllegalStateException for SQL rows after engine close");
        } catch (IllegalStateException expected) {
            // row results from Sql.run(engine, ...) stay bound to that engine
        }
        try {
            pendingSql.openCursor();
            throw new AssertionError("expected IllegalStateException for SQL cursor after engine close");
        } catch (IllegalStateException expected) {
            // cursor results from Sql.run(engine, ...) stay bound to that engine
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