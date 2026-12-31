# Java and Kotlin embedding

How a Java or Kotlin host builds tables, runs actions and SQL, and reads rows or columnar
batches without calling Scala collections. Every claim cites the code on `origin/main`
(`e84ab7a9`). This document adds no API. The short Scala path is
[EMBEDDING.md](EMBEDDING.md); compatibility rules are in
[BINARY-COMPATIBILITY.md](BINARY-COMPATIBILITY.md).

Citations are paths from the repository root.

## Packages and JPMS

The facade is two packages in two jars, on purpose, so `--module-path` has no split package.

| Jar | Manifest | Package | Types |
| --- | --- | --- | --- |
| `scarlet-api` | `Automatic-Module-Name: com.ewoodbury.scarlet.api` (`build.sbt:138-140`) | `com.ewoodbury.scarlet.javaapi` | `ScarletEngine`, `Table`, `Table.Builder`, `QueryOptions`, `QueryOptions.Builder`, `Cancellation`, `Row`, `Cursor`, `Batch`, `ColumnView`, `Columns`, `Measured`, `ExecutionMetrics`, `TableSource` |
| `scarlet-sql` | `Automatic-Module-Name: com.ewoodbury.scarlet.sql` (`build.sbt:193-195`) | `com.ewoodbury.scarlet.javaapi.sql` | `Sql`, `QueryResult`, `Engine`, `PreparedQuery` |

Sources: `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/javaapi/` and
`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/javaapi/sql/`.

`ScarletEngine.create` and `Engine.create` need the execution module on the classpath.
Without it, creation throws `IllegalStateException` with
`cannot create a ScarletEngine: the execution module is not on the classpath`
(`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/internal/ScarletEngineAccess.scala:71-72`). The umbrella artifact `"com.ewoodbury" %% "scarlet"` depends on
`scarlet-api`, `scarlet-sql`, and `scarlet-execution` and has no sources of its own
(`build.sbt:301-311`). `scarlet-io` and `scarlet-parquet` are separate jars.

## Engine lifecycle

`ScarletEngine` is `AutoCloseable`. Factories (`ScarletEngine.scala:100-120`):

| Call | What it owns | Source |
| --- | --- | --- |
| `create()` | Default conf: 4 worker threads, 8192-row batches (`EngineConfig.scala:15`, `:51`). Owns the row scheduler and the morsel pool. | `ScarletEngine.scala:107-108` |
| `create(executor)` | Borrows `executor` for row tasks. Owns the morsel pool. | `ScarletEngine.scala:114-115` |

`close()` shuts owned pools down and is idempotent (`ScarletEngine.scala:97-98`). A borrowed
pool keeps running. `isClosed()` is true after the first close (`ScarletEngine.scala:90-91`).
After close, `count`, `collect`, `openCursor`, and `explain` throw `IllegalStateException`
(`ScarletEngine.scala:33-63`, `:86-87`). A `QueryResult` bound to an engine stays bound to
that engine: `rows()` and `openCursor()` throw the same exception after the engine closes
(`QueryResult.scala:48-70`).

Actions on an open engine: `count` and `collect` (each with an options overload), `openCursor`
(options overload), `collectMeasured` and `countMeasured`, and `explain`, which executes
nothing (`ScarletEngine.scala:33-87`). `collect` returns `Row[]` in the engine's row order.

## Tables, rows, and batches

`Table.builder()` copies every array it is given, so the caller may reuse the arrays
(`Table.scala:20-22`; each internal `WideInput` factory clones its arrays, `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/internal/WideInput.scala:93-98`).
`build()` needs at least one column and does not run the plan
(`Table.scala:282-285`). `columnCount()` and `columnNames()` follow build order
(`Table.scala:40-47`).

Column builders, all copying: `int32`, `int64`, `float64`, `float32`, `bool`, `utf8`,
`date`, `timestamp`, `time`, `binary`, `uuid`, `decimal(name, precision, scale, values)`, and a
`nullable*` twin of each (`Table.scala:61-275`). `date` takes days since 1970-01-01 as
`int[]`, or `LocalDate[]`; `timestamp` takes microseconds as `long[]`, or `Instant[]`; `time`
takes microseconds since midnight, or `LocalTime[]`; `binary` takes `byte[][]`; `uuid` takes
`UUID[]` or `(msbs, lsbs)` long arrays. A decimal column stores unscaled `long` values; each
stored value must fit the precision (`Table.scala:118-122`).

`present[i] == false` means the cell is null and the value at that slot is ignored
(`Table.scala:64-72`). For `utf8` and `nullableUtf8` the value array still must not contain
Java `null`, including at an absent slot; the internal `WideInput.nullableStrings` factory refuses it
(`Table.scala:107-115`, `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/internal/WideInput.scala:154-163`).

`Row.values()` returns a fresh `Object[]` (`Row.scala:30-41`):

| Kind | Boxed as |
| --- | --- |
| Int32 | `Integer` |
| Int64 | `Long` |
| Float64 | `Double` |
| Float32 | `Float` |
| Bool | `Boolean` |
| Utf8 | `String` |
| Decimal | `Long`, unscaled |
| Date | `Integer`, days since 1970-01-01 |
| Timestamp | `Long`, microseconds since 1970-01-01T00:00:00, no zone |
| Time | `Long`, microseconds since midnight |
| Binary | `byte[]` |
| Uuid | `java.util.UUID` |
| null cell | `null` |

`Row.scala:43-58` boxes each cell. `isNull(ordinal)` tests a cell, and `decimal`,
`localDate`, `localDateTime`, `instant`, `localTime`, `uuid`, and `bytes` read one typed
value (`Row.scala:60-128`).

`Cursor` is `AutoCloseable`. `hasNext` / `next` follow iterator rules. `close` is
idempotent. After close, after an error, or after the last batch, `hasNext` is false and
`next` throws `NoSuchElementException` (`Cursor.scala:12-23`). Close a cursor that stops
early. `next` returns a `Batch`.

`Batch` is a read-only view of one result batch: `rowCount()`, `columnCount()`,
`columnNames()`, `column(int)` / `column(String)`, and `row(index)` (`Cursor.scala:32-63`).
`column(int)` and `column(String)` throw `IllegalArgumentException` when the ordinal or
name is missing (`Cursor.scala:47-57`).

`ColumnView` is a read-only view of one column: `name()`, `kind()`, `present()`, and the
typed accessors `intValues`, `longValues`, `doubleValues`, `floatValues`, `boolValues`,
`stringValues`, `dateDays`, `timestampMicros`, `timeMicros`, `decimalUnscaled`,
`binaryValues`, `uuidMsbs`, and `uuidLsbs` (`Cursor.scala:70-159`). Every accessor returns
a view over the batch's own storage; copy before writing (`Cursor.scala:33-40`). A `false`
presence bit means the value is a placeholder (`Cursor.scala:86-88`). `kind()` is the
kind label: `Int32`, `Int64`, `Float64`, `Float32`, `Bool`, `Utf8`, `Date`, `Timestamp`,
`Time`, `Binary`, `Uuid`, or `Decimal(p, s)` (`Cursor.scala:77-80`). A typed accessor
throws `IllegalArgumentException` for another kind. Decimal `longValues()` and
`decimalUnscaled()` are unscaled (`Cursor.scala:94-99`, `:131-134`).

## SQL, options, and cancellation

`Sql` runs one SELECT over a `java.util.Map<String, Table>`. A statement outside the
closed set throws, and the message names the SQL construct (`Sql.scala:13-18`). Grammar is in
[SQL-REFERENCE.md](SQL-REFERENCE.md).

| Call | Runs on | Source |
| --- | --- | --- |
| `run(sql, tables)` | Process facade. Later `rows()` / `openCursor()` use that facade too. | `Sql.scala:22-23` |
| `run(sql, tables, params, options)` | Process facade, binding each `?` from `params`, with those options on the bind and on the returned row actions. | `Sql.scala:26-39` |
| `explain(sql, tables)` | Nothing. Returns the plan text. | `Sql.scala:42-43` |
| `explain(sql, tables, params)` | Nothing. Planned with `params` bound. | `Sql.scala:46-51` |

`Engine` owns one engine and runs SQL on it (`Engine.scala:1-23`). Row actions on a
result use this engine. `prepare(sql)` parses once and returns a `PreparedQuery` whose
`run(tables, ...)` binds parameters without parsing again (`Engine.scala:30-38`).

| Call | Runs on | Source |
| --- | --- | --- |
| `sql(sql, tables)` | This engine. The result stays bound to it. | `Engine.scala:41-46` |
| `sql(sql, tables, params)` | This engine, binding each `?` from `params`. | `Engine.scala:48-57` |
| `sql(sql, tables, options)` | This engine, with those options. | `Engine.scala:59-70` |
| `sql(sql, tables, params, options)` | This engine, binding `params` with those options. | `Engine.scala:72-85` |
| `explain(sql, tables)` | Nothing. Planned under this engine's conf. | `Engine.scala:87-90` |
| `explain(sql, tables, params)` | Nothing. Planned with `params` bound. | `Engine.scala:92-97` |

`QueryResult.isScalar()` is true for a scalar aggregate and false for a row projection
(`QueryResult.scala:27-31`). `scalarValue()` returns the `long` and throws
`IllegalStateException` on a row result or when the scalar is SQL NULL (`QueryResult.scala:36-46`).
`rows()`, `openCursor()`, `stream()`, and `as(recordClass)` throw `IllegalStateException`
on a scalar (`QueryResult.scala:48-100`).

`QueryOptions.builder()` starts with every field at its default. Options apply only to the
action that receives them (`QueryOptions.scala:27-29`).

| Builder | Effect | Source |
| --- | --- | --- |
| `memoryLimitBytes(long)` | Accounted working set, not a hard heap cap. Over the limit: `MemoryLimitExceededException`. | `QueryOptions.scala:48-50` |
| `maxInputRows(long)` | Bounds the leaf source rows of the action. Past this: `RowLimitExceededException`. | `QueryOptions.scala:55-57` |
| `maxResultRows(long)` | Bounds the rows an action returns. Past this: `RowLimitExceededException`. | `QueryOptions.scala:63-65` |
| `timeout(Duration)` | Fails at the next checkpoint with `TimeoutException`. A long user function is not preempted. | `QueryOptions.scala:70-72` |
| `cancellation(Cancellation)` | `cancel()` from any thread fails the query at the next checkpoint with `CancellationException`. | `QueryOptions.scala:77-79` |

`Cancellation.create()` is not cancelled. `isCancelled()` is also true after a timeout fires
the same token (`Cancellation.scala:14-30`).

## Java example

This program compiles and runs on JDK 17 against the umbrella `scarlet` compile classpath
(`scarlet-api`, `scarlet-sql`, and `scarlet-execution`, `build.sbt:311`). It prints
`embedding-example-ok`.

```java
import com.ewoodbury.scarlet.javaapi.Batch;
import com.ewoodbury.scarlet.javaapi.Cancellation;
import com.ewoodbury.scarlet.javaapi.ColumnView;
import com.ewoodbury.scarlet.javaapi.Cursor;
import com.ewoodbury.scarlet.javaapi.QueryOptions;
import com.ewoodbury.scarlet.javaapi.Row;
import com.ewoodbury.scarlet.javaapi.ScarletEngine;
import com.ewoodbury.scarlet.javaapi.Table;
import com.ewoodbury.scarlet.javaapi.sql.Engine;
import com.ewoodbury.scarlet.javaapi.sql.QueryResult;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CancellationException;

public final class EmbeddingExample {
    public static void main(String[] args) {
        Table orders = Table.builder()
                .int32("id", new int[] {1, 2, 3})
                .nullableInt32("flag", new int[] {1, 0, 9}, new boolean[] {true, false, true})
                .utf8("name", new String[] {"a", "b", "c"})
                .int64("amount", new long[] {10L, 20L, 30L})
                .build();
        Map<String, Table> tables = new HashMap<>();
        tables.put("orders", orders);

        ScarletEngine engine = ScarletEngine.create();
        try {
            if (engine.count(orders) != 3L) {
                throw new IllegalStateException("count");
            }
            Row[] collected = engine.collect(orders);
            if (!Integer.valueOf(1).equals(collected[0].values()[0])) {
                throw new IllegalStateException("first id");
            }
        } finally {
            engine.close();
        }

        Engine sqlEngine = Engine.create();
        try {
            QueryOptions options = QueryOptions.builder()
                    .timeout(Duration.ofMinutes(1))
                    .memoryLimitBytes(64L * 1024L * 1024L)
                    .build();
            QueryResult filtered = sqlEngine.sql(
                    "select name, amount from orders where amount > 10 order by amount",
                    tables, options);
            if (filtered.isScalar() || filtered.rows().length != 2) {
                throw new IllegalStateException("filter");
            }
            QueryResult total = sqlEngine.sql(
                    "select sum(amount) as total from orders", tables);
            if (!total.isScalar() || total.scalarValue() != 60L) {
                throw new IllegalStateException("sum");
            }
            if (sqlEngine.explain("select name from orders", tables).isEmpty()) {
                throw new IllegalStateException("explain");
            }
            Cursor cursor = sqlEngine.sql("select name from orders", tables).openCursor();
            try {
                int seen = 0;
                while (cursor.hasNext()) {
                    Batch batch = cursor.next();
                    ColumnView name = batch.column("name");
                    if (!"Utf8".equals(name.kind())) {
                        throw new IllegalStateException("kind");
                    }
                    seen += name.stringValues().length;
                }
                if (seen != 3) {
                    throw new IllegalStateException("cursor");
                }
            } finally {
                cursor.close();
            }
            Cancellation cancel = Cancellation.create();
            cancel.cancel();
            try {
                sqlEngine.sql("select sum(amount) as total from orders", tables,
                        QueryOptions.builder().cancellation(cancel).build());
                throw new IllegalStateException("expected cancellation");
            } catch (CancellationException expected) {
                if (!cancel.isCancelled()) {
                    throw new IllegalStateException("cancel flag");
                }
            }
        } finally {
            sqlEngine.close();
        }
        System.out.println("embedding-example-ok");
    }
}
```

## Kotlin

`ScarletEngine` and `Cursor` are `AutoCloseable`, so close them with `use`:

```kotlin
ScarletEngine.create().use { engine ->
    val n = engine.count(orders)
}
```

Kotlin maps `java.util.Map` to `MutableMap`. `mutableMapOf("orders" to orders)` matches
`Sql.run`. `mapOf` is read-only and does not.

## Calling Java methods from SQL

An immutable `SqlFunctions` set is built from `SqlFunction` values and passed to
`Engine.create(functions)` or `Engine.create(executor, functions)`:

```java
SqlFunctions functions = SqlFunctions.builder()
    .add("risk", SqlFunction.of(MethodHandles.lookup(), Fraud.class, "risk"))
    .add("ageBand", SqlFunction.of(MethodHandles.lookup(), Fraud.class, "ageBand")
        .acceptNulls())
    .build();
try (Engine engine = Engine.create(functions)) {
    QueryResult result = engine.sql(
        "select customer, risk(amount, country) as score from payments where risk(amount, country) > 0.9",
        tables);
}
```

The same `SqlFunction` values are available to tables without SQL through
`com.ewoodbury.scarlet.javaapi.sql.TableFunctions.withColumn(table, name, function, columns...)` and
`TableFunctions.filter(table, function, columns...)`, or in Scala through the
`withFunctionColumn` and `filterFunction` extensions in `com.ewoodbury.scarlet.sql`. The returned
table is lazy, keeps the input columns, and runs the function in the same per-function column loop
as SQL.

`SqlFunction.of(handle)` accepts a bound instance method or Scala object method. Methods are called
from several query threads at once. A null argument gives null without a call for primitives, and
for objects unless `acceptNulls()` is set. Options are returned as new values: `acceptNulls()`,
`notDeterministic()`, and `decimalResult(precision, scale)` (required for a `BigDecimal` result).
The full rules, conversions, error wrapping, and `CASE`/`WHERE` behavior are in
[SQL-REFERENCE.md](SQL-REFERENCE.md). A runnable Parquet example is
`modules/scarlet-tests/src/test/java/externaluser/ScorePaymentsExample.java`; run it with
`scripts/score-payments-example.sh`.

