# Embedding Scarlet in a JVM host

This is the short path from a JVM host process to running a Scarlet query. The examples use only
APIs on `main` at the time of writing; the compatibility rules are in
[BINARY-COMPATIBILITY.md](BINARY-COMPATIBILITY.md).

## Modules and artifacts

- Scala 3 (the build sets `3.10.1`, `build.sbt`) and JDK 17 are the floor: the build enforces
  `-release:17`, and the CI checks run on JDK 17 only.
- The umbrella artifact `"com.ewoodbury" %% "scarlet"` (`modules/scarlet`, no sources of its own)
  brings in `scarlet-api`, `scarlet-sql`, and `scarlet-execution`. It does **not** include
  `scarlet-io` or `scarlet-parquet`; add those dependencies when the host reads or writes files.
- `scarlet-core` is pulled in transitively: it holds the plan model, `WideRow`, `ScarletConf`, and
  `QueryOptions`.

## A typed query

`DistCollection.apply` takes an `Iterable[A]` and a partition count. The row builders and
transforms are on the collection:

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{WideInput, WideRow}

val numbers: DistCollection[WideRow] = DistCollection.ofColumns(
  Vector(
    WideInput.ints("id", Array(1, 2, 3)),
    WideInput.strings("name", Array("a", "b", "c")),
  ),
  2,
)
val kept: DistCollection[WideRow] = numbers.filter { row =>
  row.cells(0) == com.ewoodbury.scarlet.core.Cell.Int32(3)
}
val rows: Iterable[WideRow] = kept.collect()
```

A `WideRow` is `fields: Vector[ColumnField]` and `cells: Vector[Cell]` in column order
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/WideSchema.scala:221`); `Cell` is
an enum (`Int32`, `Int64`, `Float64`, `Bool`, `Utf8`, `Float32`, `Decimal`, `Null`), so a cell
read is a pattern match. `DistCollection.apply(data: Iterable[A], numPartitions: Int)` starts
from plain Scala values instead of columns.

## A SQL query

`Sql.run` takes one SELECT and a table map, and returns a `SqlResult`:

```scala
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

Sql.run("SELECT id, name FROM t WHERE id > 1", Map("t" -> numbers)) match
  case SqlResult.Rows(rows) => val all: Iterable[WideRow] = rows.collect()
  case SqlResult.Value(result, plan) => val total: Long = result
```

The supported statement set is closed; a statement outside it throws, and the message names the
node.

## Function columns

`SqlFunction` values can compute wide-table columns without SQL. Build one from a static or bound
method (`com.ewoodbury.scarlet.javaapi.sql.SqlFunction`), then use the extensions in
`com.ewoodbury.scarlet.sql` on a `Dataset[Row]`/`Table`:

```scala
import com.ewoodbury.scarlet.sql.*
val scored = payments.withFunctionColumn("score", risk, "amount", "country")
val kept = scored.filterFunction(positive, "score")
```

The function runs in the engine's vectorized column loop, called from several query threads at
once. Supported types, null handling, conversions, and error rules match SQL user functions in
[SQL-REFERENCE.md](SQL-REFERENCE.md).

## Columnar results

For batch-shaped consumption, `collectColumns` returns `Vector[ColumnarBatch]` and
`openColumns` returns a `ColumnarCursor`
(`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/DistCollectionActions.scala:39-46`,
`:55-62`):

```scala
val batches: Vector[com.ewoodbury.scarlet.core.ColumnarBatch] = numbers.collectColumns()
for
  batch <- batches
  ids <- Some(batch.ints(0))
do println(ids.mkString(","))
```

A cursor streams one batch at a time. It is an `Iterator[ColumnarBatch]` and `AutoCloseable`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ColumnarCursor.scala:12`):

```scala
val cursor = numbers.openColumns()
var batches = 0
while cursor.hasNext do
  val batch = cursor.next()
  batches += 1
cursor.close() // idempotent; closing early makes hasNext false
```

## Query options

Per-query limits, cancellation, and timeouts go through `QueryOptions`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala`), installed
for the duration of `body` by `QueryOptions.using`:

```scala
import com.ewoodbury.scarlet.core.{CancellationToken, QueryOptions}
import scala.concurrent.duration.DurationInt

val options = QueryOptions.default.copy(
  memoryLimitBytes = Some(64L * 1024 * 1024), // throws MemoryLimitExceededException past it
  timeout = Some(30.seconds),
  cancellation = Some(new CancellationToken), // cancel() aborts the query cooperatively
)
QueryOptions.using(options) {
  numbers.collect()
}
```

The same options object is accepted by `collect`, `collectColumns`, `count`, `openColumns`, and
`Sql.run`. Explicit options on `collectColumns` override options retained from SQL.

## Memory limits and configuration

- A reservation that takes the accounted working set past `memoryLimitBytes` throws
  `MemoryLimitExceededException` (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/MemoryAccount.scala`).
- `ScarletConf` is the process-level configuration
  (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletConf.scala`). It is
  validated on construction: `spillFanIn >= 2`, `defaultShufflePartitions > 0`,
  `threadPoolSize > 0`, `sortSamplePerPartition > 0`, `sortMaxSample > 0`, `columnarBatchSize > 0`,
  `spillMaxFiles > 0`, `spillMaxBytes > 0`, and `broadcastJoinThreshold >= 0` — an invalid value
  fails fast with a message naming the field.

## Spill

When a query sorts, groups, or joins past its budget, intermediate runs spill to disk. The
directory is `ScarletConf.spillDirectory` when set, otherwise
`java.io.tmpdir/scarlet-spill`, which is outside the repository
(`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/SpillStore.scala:254`,
`:273`). A new spill directory is private to the owning user on POSIX.

## Custom runtime

`ScarletRuntime` is the process-default runtime facade: `ScarletRuntime.get` reads the active
components and `ScarletRuntime.set` installs new ones (`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/ScarletRuntime.scala:73`,
`:78`). The components are a
`TaskScheduler`, a `ShuffleService`, a `Partitioner`, a `BroadcastService`, and a
`MorselExecutor` — SPI traits an embedder may implement
(`RuntimeComponents`, `ScarletRuntime.scala:54`).

## Compatibility

Everything above lives in the supported user API or the SPI layer. The rules — what a patch
release must keep, what a minor release may change, and how to check compatibility by hand — are
in [BINARY-COMPATIBILITY.md](BINARY-COMPATIBILITY.md).
