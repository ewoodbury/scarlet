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
| `scarlet-api` | `Automatic-Module-Name: com.ewoodbury.scarlet.api` (`build.sbt:138-140`) | `com.ewoodbury.scarlet.javaapi` | `JavaEngine`, `JavaTable`, `JavaTable.Builder`, `JavaQueryOptions`, `JavaQueryOptions.Builder`, `JavaCancellation`, `JavaRow`, `JavaCursor`, `JavaBatch`, `JavaColumn` |
| `scarlet-sql` | `Automatic-Module-Name: com.ewoodbury.scarlet.sql` (`build.sbt:193-195`) | `com.ewoodbury.scarlet.javaapi.sql` | `JavaSql`, `JavaQueryResult` |

Sources: `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/javaapi/` and
`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/javaapi/sql/`.

`JavaEngine.create` needs the execution module on the classpath. Without it, creation throws
`IllegalStateException` (`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/ScarletEngine.scala:222-230`).
The umbrella artifact `"com.ewoodbury" %% "scarlet"` depends on `scarlet-api`, `scarlet-sql`,
and `scarlet-execution` and has no sources of its own (`build.sbt:301-311`). `scarlet-io` and
`scarlet-parquet` are separate jars.

## Engine lifecycle

`JavaEngine` is `AutoCloseable` (`JavaEngine.scala:18-19`). Factories:

| Call | What it owns | Source |
| --- | --- | --- |
| `create()` | Default conf: 4 worker threads, 8192-row batches (`ScarletConf.scala:13`, `:49`). Owns the row scheduler and the morsel pool. | `JavaEngine.scala:82-83` |
| `create(threadPoolSize)` | Same, with that worker count. | `JavaEngine.scala:86-87` |
| `create(threadPoolSize, columnarBatchSize)` | Same, with that batch size. | `JavaEngine.scala:93-98` |
| `create(executor)` | Borrows `executor` for row tasks. Owns the morsel pool. | `JavaEngine.scala:104-105` |
| `create(threadPoolSize, executor)` | Borrows `executor`. `threadPoolSize` sizes the morsel pool the engine owns. | `JavaEngine.scala:111-112` |

`close()` shuts owned pools down and is idempotent (`JavaEngine.scala:69-74`,
`ScarletEngine.scala:164-169`). A borrowed pool keeps running. `isClosed()` is true after the
first close (`JavaEngine.scala:66-67`). After close, `count`, `collect`, `openCursor`, and
`explain` throw `IllegalStateException` (`ScarletEngine.scala:153-156`, `:171-176`, `:188-191`).
A `JavaQueryResult` from `JavaSql.run(engine, ...)` stays bound
to that engine: `rows()` and `openCursor()` throw the same exception after the engine closes
(`JavaSql.scala:37-42`, `JavaQueryResult.scala:38-58`).

Actions on an open engine: `count` and `collect` (each with an options overload), `openCursor`
(options overload), and `explain`, which executes nothing (`JavaEngine.scala:25-63`). `collect`
returns `JavaRow[]` in the engine's row order.

## Tables, rows, and batches

`JavaTable.builder()` copies every array it is given, so the caller may reuse the arrays
(`JavaTable.scala:7-10`; each `WideInput` factory clones, `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/WideColumns.scala:168-272`).
`build(numPartitions)` needs at least one column and does not run the plan
(`JavaTable.scala:112-115`). `columnCount()` and `columnNames()` follow build order
(`JavaTable.scala:18-23`).

Column builders, all copying: `int32`, `int64`, `float64`, `float32`, `bool`, `utf8`,
`decimal(name, precision, scale, values)`, and a `nullable*` twin of each
(`JavaTable.scala:39-110`). There is no `date` or `timestamp` builder on `JavaTable.Builder`
(`JavaTable.scala:36-118`). A decimal column stores unscaled `long` values; each stored value
must fit the precision (`JavaTable.scala:89-97`).

`present[i] == false` means the cell is null and the value at that slot is ignored
(`JavaTable.scala:42-45`). For `utf8` and `nullableUtf8` the value array still must not contain
Java `null`, including at an absent slot (`JavaTable.scala:81-87`, `WideColumns.scala:218-221`).

`JavaRow.values()` returns a fresh `Object[]` (`JavaRow.scala:17-29`):

| Kind | Boxed as |
| --- | --- |
| Int32 | `Integer` |
| Int64 | `Long` |
| Float64 | `Double` |
| Float32 | `Float` |
| Bool | `Boolean` |
| Utf8 | `String` |
| Decimal | `Long`, unscaled |
| Date | `Integer`, days since 1970-01-01 (`JavaRow.scala:7`, `:41`) |
| Timestamp | `Long`, microseconds since 1970-01-01T00:00:00, no zone (`JavaRow.scala:7-8`, `:42`) |
| null cell | `null` |

`JavaCursor` is `AutoCloseable`. `hasNext` / `next` follow iterator rules. `close` is
idempotent. After close, after an error, or after the last batch, `hasNext` is false and
`next` throws `NoSuchElementException` (`JavaCursor.scala:6-23`). Close a cursor that stops
early.

`JavaBatch` and `JavaColumn` are read-only views of the batch's own arrays. Do not write those
arrays; copy first. A `false` presence bit means the value is a placeholder
(`JavaCursor.scala:25-30`, `:87-92`). `column(int)` and `column(String)` throw
`IllegalArgumentException` when the ordinal or name is missing (`JavaCursor.scala:45-57`).
`kind()` is `Int32`, `Int64`, `Float64`, `Float32`, `Bool`, `Utf8`, `Date`, `Timestamp`, or
`Decimal(p, s)` (`JavaCursor.scala:71-85`). A typed accessor throws `IllegalArgumentException` for
another kind. `JavaColumn` has no date or timestamp accessor; its typed accessors cover the other
kinds (`JavaCursor.scala:94-116`). Decimal `longValues()` are unscaled (`JavaCursor.scala:98-100`).

## SQL, options, and cancellation

`JavaSql` takes one SELECT and a `java.util.Map<String, JavaTable>`. A statement outside the
closed set throws, and the message names the node (`JavaSql.scala:16-17`). Grammar is in
[SQL-REFERENCE.md](SQL-REFERENCE.md).

| Call | Runs on | Source |
| --- | --- | --- |
| `run(sql, tables)` | Process facade. Later `rows()` / `openCursor()` use that facade too. | `JavaSql.scala:22-23` |
| `run(sql, tables, options)` | Process facade, with those options on the bind and on the returned row actions. | `JavaSql.scala:26-31` |
| `run(engine, sql, tables)` | That engine. The result stays bound to it. | `JavaSql.scala:37-42` |
| `run(engine, sql, tables, options)` | That engine, with those options. | `JavaSql.scala:45-54` |
| `explain(sql, tables)` | Nothing. Returns the plan text. | `JavaSql.scala:57-58` |
| `explain(engine, sql, tables)` | Nothing. Planned under that engine's conf. | `JavaSql.scala:61-62` |

`JavaQueryResult.isScalar()` is true for a scalar aggregate and false for a row projection
(`JavaQueryResult.scala:20-23`). `scalarValue()` returns the `long` and throws
`IllegalStateException` on a row result (`JavaQueryResult.scala:28-32`). `rows()` and
`openCursor()` throw `IllegalStateException` on a scalar (`JavaQueryResult.scala:38-58`).

`JavaQueryOptions.builder()` starts from today's defaults: no memory limit, process spill caps,
no timeout, no cancellation. Options apply only to the action that receives them
(`JavaQueryOptions.scala:13-15`, `:23-24`).

| Builder | Effect | Source |
| --- | --- | --- |
| `memoryLimitBytes(long)` | Accounted working set, not a hard heap cap. Over the limit: `MemoryLimitExceededException`. | `JavaQueryOptions.scala:39-45` |
| `spillMaxFiles(int)` | Exclusive file cap for one spill store on this query. | `JavaQueryOptions.scala:47-49` |
| `spillMaxBytes(long)` | Exclusive byte cap for one spill store on this query. | `JavaQueryOptions.scala:51-53` |
| `timeout(Duration)` | Fails at the next checkpoint with `TimeoutException`. A long user function is not preempted. | `JavaQueryOptions.scala:55-66` |
| `cancellation(JavaCancellation)` | `cancel()` from any thread fails the query at the next checkpoint with `CancellationException`. | `JavaQueryOptions.scala:68-73`, `JavaCancellation.scala:6-15` |

`JavaCancellation.create()` is not cancelled. `isCancelled()` is also true after a timeout fires
the same token (`JavaCancellation.scala:17-25`).

## Java example

This program compiles and runs on JDK 17 against the umbrella `scarlet` compile classpath
(`scarlet-api`, `scarlet-sql`, and `scarlet-execution`, `build.sbt:311`). It prints
`embedding-example-ok`.

```java
import com.ewoodbury.scarlet.javaapi.JavaBatch;
import com.ewoodbury.scarlet.javaapi.JavaCancellation;
import com.ewoodbury.scarlet.javaapi.JavaColumn;
import com.ewoodbury.scarlet.javaapi.JavaCursor;
import com.ewoodbury.scarlet.javaapi.JavaEngine;
import com.ewoodbury.scarlet.javaapi.JavaQueryOptions;
import com.ewoodbury.scarlet.javaapi.JavaRow;
import com.ewoodbury.scarlet.javaapi.JavaTable;
import com.ewoodbury.scarlet.javaapi.sql.JavaQueryResult;
import com.ewoodbury.scarlet.javaapi.sql.JavaSql;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CancellationException;

public final class EmbeddingExample {
    public static void main(String[] args) {
        JavaTable orders = JavaTable.builder()
                .int32("id", new int[] {1, 2, 3})
                .nullableInt32("flag", new int[] {1, 0, 9}, new boolean[] {true, false, true})
                .utf8("name", new String[] {"a", "b", "c"})
                .int64("amount", new long[] {10L, 20L, 30L})
                .build(1);
        Map<String, JavaTable> tables = new HashMap<>();
        tables.put("orders", orders);

        JavaEngine engine = JavaEngine.create(2, 1024);
        try {
            if (engine.count(orders) != 3L) {
                throw new IllegalStateException("count");
            }
            JavaRow[] collected = engine.collect(orders);
            if (!Integer.valueOf(1).equals(collected[0].values()[0])) {
                throw new IllegalStateException("first id");
            }
            JavaQueryOptions options = JavaQueryOptions.builder()
                    .timeout(Duration.ofMinutes(1))
                    .memoryLimitBytes(64L * 1024L * 1024L)
                    .spillMaxFiles(8)
                    .spillMaxBytes(1L << 20)
                    .build();
            JavaQueryResult filtered = JavaSql.run(engine,
                    "select name, amount from orders where amount > 10 order by amount",
                    tables, options);
            if (filtered.isScalar() || filtered.rows().length != 2) {
                throw new IllegalStateException("filter");
            }
            JavaQueryResult total = JavaSql.run(engine,
                    "select sum(amount) as total from orders", tables);
            if (!total.isScalar() || total.scalarValue() != 60L) {
                throw new IllegalStateException("sum");
            }
            if (JavaSql.explain(engine, "select name from orders", tables).isEmpty()) {
                throw new IllegalStateException("explain");
            }
            JavaCursor cursor = JavaSql.run(engine, "select name from orders", tables).openCursor();
            try {
                int seen = 0;
                while (cursor.hasNext()) {
                    JavaBatch batch = cursor.next();
                    JavaColumn name = batch.column("name");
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
            JavaCancellation cancel = JavaCancellation.create();
            cancel.cancel();
            try {
                JavaSql.run(engine, "select sum(amount) as total from orders", tables,
                        JavaQueryOptions.builder().cancellation(cancel).build());
                throw new IllegalStateException("expected cancellation");
            } catch (CancellationException expected) {
                if (!cancel.isCancelled()) {
                    throw new IllegalStateException("cancel flag");
                }
            }
        } finally {
            engine.close();
        }
        System.out.println("embedding-example-ok");
    }
}
```

## Kotlin

`JavaEngine` and `JavaCursor` are `AutoCloseable`, so close them with `use`:

```kotlin
JavaEngine.create(2).use { engine ->
    val n = engine.count(orders)
}
```

Kotlin maps `java.util.Map` to `MutableMap`. `mutableMapOf("orders" to orders)` matches
`JavaSql.run`. `mapOf` is read-only and does not.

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
`com.ewoodbury.scarlet.sql.TableFunctions.withColumn(table, name, function, columns...)` and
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
