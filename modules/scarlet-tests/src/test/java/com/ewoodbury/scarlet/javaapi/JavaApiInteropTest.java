package com.ewoodbury.scarlet.javaapi;

import com.ewoodbury.scarlet.core.ScarletUserFailure;
import com.ewoodbury.scarlet.javaapi.sql.Engine;
import com.ewoodbury.scarlet.javaapi.sql.PreparedQuery;
import com.ewoodbury.scarlet.javaapi.sql.QueryResult;
import com.ewoodbury.scarlet.javaapi.sql.Sql;
import com.ewoodbury.scarlet.javaapi.sql.SqlFunctions;

import java.nio.file.Files;
import java.nio.file.Path;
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
                .build();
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
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("orders", orders);

        Engine engine = Engine.create();
        try {
            QueryResult filtered = engine.sql(
                    "select customer, amount from orders where amount > 20 order by customer, amount",
                    tables);
            check(!filtered.isScalar(), "filter result is rows");
            Row[] rows = filtered.rows();
            checkEquals(3, rows.length, "filtered row count");
            checkEquals("a", rows[0].values()[0], "first filtered customer");
            checkEquals(Long.valueOf(30L), rows[0].values()[1], "first filtered amount");
            checkEquals("b", rows[2].values()[0], "last filtered customer");
            checkEquals(Long.valueOf(40L), rows[2].values()[1], "last filtered amount");

            QueryResult grouped = engine.sql(
                    "select customer, sum(amount) as total from orders group by customer order by customer",
                    tables);
            Cursor cursor = grouped.openCursor();
            try {
                int groups = 0;
                while (cursor.hasNext()) {
                    Batch batch = cursor.next();
                    ColumnView customer = batch.column("customer");
                    ColumnView total = batch.column("total");
                    checkEquals("Utf8", customer.kind(), "group key kind");
                    checkEquals("Int64", total.kind(), "group sum kind");
                    checkEquals(batch.rowCount(), customer.stringValues().length, "group key width");
                    groups += batch.rowCount();
                }
                checkEquals(2, groups, "group count");
            } finally {
                cursor.close();
            }

            QueryResult counted = engine.sql("select count(*) as n from orders", tables);
            check(counted.isScalar(), "count(*) is a scalar");
            checkEquals(5L, counted.scalarValue(), "count(*) value");

            String plan = engine.explain(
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
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("people", people);

        Engine engine = Engine.create();
        try {
            QueryResult result = engine.sql("select id, note from people", tables);
            Cursor cursor = result.openCursor();
            try {
                int seen = 0;
                boolean sawNull = false;
                while (cursor.hasNext()) {
                    Batch batch = cursor.next();
                    ColumnView id = batch.column("id");
                    checkEquals("Int32", id.kind(), "id kind");
                    checkEquals("id", id.name(), "id name");
                    int[] ids = id.intValues();
                    boolean[] present = id.present();
                    check(present[0] && present[1] && !present[2], "id presence bits");
                    check(ids[0] == 1 && ids[1] == 2, "id values");
                    ColumnView note = batch.column(1);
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
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("orders", orders);

        Engine engine = Engine.create();
        try {
            QueryOptions generous = QueryOptions.builder()
                    .timeout(Duration.ofMinutes(1))
                    .memoryLimitBytes(64L * 1024L * 1024L)
                    .build();
            QueryResult result = engine.sql("select sum(amount) as total from orders",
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
                engine.sql("select sum(amount) as total from orders", tables, cancelled);
                throw new AssertionError("expected CancellationException for a cancelled query");
            } catch (CancellationException expected) {
                // the documented cooperative-cancellation failure
            }
        } finally {
            engine.close();
        }
    }

    /** Builds engine options from Java and runs SQL on engines with 1 and 2 threads. */
    public static void engineOptions() {
        Table table = Table.builder()
                .int32("k", new int[] {1, 1, 2, 3, 3, 3})
                .int64("v", new long[] {10L, 20L, 5L, 1L, 2L, 3L})
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("t", table);
        EngineOptions options = EngineOptions.builder().threads(2).build();
        try (Engine engine = Engine.create(options)) {
            QueryResult result = engine.sql(
                    "select k, sum(v) as total from t group by k order by k", tables);
            Row[] rows = result.rows();
            checkEquals(3, rows.length, "grouped rows");
            checkEquals(Long.valueOf(30L), rows[0].values()[1], "first group sum");
            checkEquals(Long.valueOf(6L), rows[2].values()[1], "last group sum");
        }
        try (Engine engine = Engine.create(
                EngineOptions.builder().threads(1).build(),
                SqlFunctions.builder().build())) {
            checkEquals(6L, engine.sql("select count(*) from t", tables).scalarValue(), "count");
        }
        boolean refused = false;
        try {
            EngineOptions.builder().threads(0).build();
        } catch (IllegalArgumentException error) {
            refused = error.getMessage().contains("threads must be >= 1");
        }
        check(refused, "zero threads is refused");
        Path spillDirectory;
        try {
            spillDirectory = Files.createTempDirectory("scarlet-java-spill");
        } catch (java.io.IOException error) {
            throw new AssertionError("cannot make a temp spill directory", error);
        }
        try {
            try (Engine engine = Engine.create(
                    EngineOptions.builder()
                            .threads(2)
                            .spillTo(spillDirectory, 1L << 20)
                            .build())) {
                checkEquals(6L, engine.sql("select count(*) from t", tables).scalarValue(), "spill engine count");
            }
            boolean refusedSpill = false;
            try {
                EngineOptions.builder().spillTo(spillDirectory, 0L).build();
            } catch (IllegalArgumentException error) {
                refusedSpill = error.getMessage().contains("maxBytes must be > 0");
            }
            check(refusedSpill, "zero spill cap is refused at build");
        } finally {
            try {
                Files.deleteIfExists(spillDirectory);
            } catch (java.io.IOException error) {
                throw new AssertionError("cannot delete the temp spill directory", error);
            }
        }
    }

    /** Closes the engine idempotently, fails actions after close, and keeps a borrowed pool running. */
    public static void engineCloseSemantics() {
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
            engine.openCursor(table);
            throw new AssertionError("expected IllegalStateException for a cursor after close");
        } catch (IllegalStateException expected) {
            // the documented failure after close
        }
        try {
            pendingSql.rows();
            throw new AssertionError("expected IllegalStateException for SQL rows after engine close");
        } catch (IllegalStateException expected) {
            // row results from Engine.sql stay bound to that engine
        }
        try {
            pendingSql.openCursor();
            throw new AssertionError("expected IllegalStateException for SQL cursor after engine close");
        } catch (IllegalStateException expected) {
            // cursor results from Engine.sql stay bound to that engine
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
     * Prepares one statement, binds two parameter lists, explains it, and refuses empty SQL, mixed
     * placeholders, and a delete without naming a parser class.
     */
    public static void preparedSqlBindsWithoutReparsing() {
        Table orders = Table.builder()
                .utf8("customer", new String[] {"a", "b", "a", "b", "a"})
                .int64("amount", new long[] {10L, 20L, 30L, 40L, 50L})
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("orders", orders);

        Engine engine = Engine.create();
        try {
            PreparedQuery prepared = engine.prepare(
                    "select customer, amount from orders where amount > ? order by amount");
            QueryResult above20 = prepared.run(tables, java.util.List.of(20L), QueryOptions.builder().build());
            Row[] rows = above20.rows();
            checkEquals(3, rows.length, "amount above 20");
            checkEquals("a", rows[0].values()[0], "first customer above 20");
            checkEquals(Long.valueOf(30L), rows[0].values()[1], "first amount above 20");
            QueryResult above40 = prepared.run(tables, java.util.List.of(40L), QueryOptions.builder().build());
            checkEquals(1, above40.rows().length, "amount above 40");

            String plan = prepared.explain(tables, java.util.List.of(20L));
            check(!plan.isEmpty(), "prepared explain");

            try {
                engine.prepare("");
                throw new AssertionError("expected an empty statement");
            } catch (IllegalArgumentException failed) {
                checkEquals("requirement failed: sql must not be empty", failed.getMessage(),
                        "empty prepare");
            }
            try {
                engine.prepare("select customer from orders where customer = ? and amount = ?1");
                throw new AssertionError("expected mixed placeholders");
            } catch (IllegalArgumentException failed) {
                checkEquals("a sql statement cannot mix ? and ?n parameters", failed.getMessage(),
                        "mixed placeholders");
            }
            PreparedQuery deleted = engine.prepare("delete from orders");
            try {
                deleted.run(tables);
                throw new AssertionError("expected delete to be refused");
            } catch (IllegalArgumentException failed) {
                checkEquals("DELETE is not supported", failed.getMessage(), "delete message");
                check(!failed.getMessage().contains("Delete"), "delete hides the parser class");
                check(!failed.getMessage().contains("PlainSelect"), "delete hides PlainSelect");
            }
            try {
                engine.prepare("this is not sql");
                throw new AssertionError("expected a syntax error");
            } catch (IllegalArgumentException failed) {
                check(!failed.getMessage().contains("PlainSelect"), "syntax error hides PlainSelect");
                check(!failed.getMessage().isEmpty(), "syntax error has a message");
            }

            PreparedQuery all = engine.prepare("select customer from orders");
            QueryOptions tight = QueryOptions.builder().maxResultRows(1L).build();
            try {
                all.run(tables, java.util.List.of(), tight).rows();
                throw new AssertionError("expected a result row limit");
            } catch (IllegalArgumentException failed) {
                check(failed.getMessage().contains("result row limit exceeded"), "row limit");
            }
        } finally {
            engine.close();
        }
    }

    /** An empty builder refuses as a user failure, not a raw requirement error. */
    public static void emptyBuilderRefusesAsUserFailure() {
        try {
            Table.builder().build();
            throw new AssertionError("expected a user failure for an empty table");
        } catch (ScarletUserFailure caught) {
            checkEquals("a table needs at least one column", caught.getMessage(), "empty builder message");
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