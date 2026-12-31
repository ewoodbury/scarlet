# Scarlet

Scarlet is a single-node data processing engine written in Scala 3. It is inspired by Spark's
execution model: lazy, immutable datasets, shuffle-based wide transformations, vectorized
column kernels, and SQL over the same plans.

Documentation is live at [scarletdev.com](https://scarletdev.com): start with the
[quickstart](https://scarletdev.com/docs/quickstart.html) and the
[SQL page](https://scarletdev.com/docs/sql.html).

## Requirements

- JDK 17 or newer. The build is exercised on JDK 17 and JDK 25; CI runs on 17 and 25.
- Scala 3.9.0 (set in `build.sbt`); 3.10.1 is a forward-compatibility build.
- sbt 1.10.11 (set in `project/build.properties`).

## Build and test

```sh
sbt compile          # build every module
sbt test             # the aggregated ScalaTest suite
make lint            # lint and formatting checks
make test-spill      # the spill suites in a forked JVM with a 128 MB heap
```

`make test-one T=<suite>` runs a single suite. Scarlet is built from source with sbt; the
build carries the 0.1.0 publish metadata (MIT license, early-semver versioning, POM fields),
and the version is `0.1.0-SNAPSHOT`. `scarlet-tests` is excluded from publishing.

## Using the dependency

The `scarlet` module is the umbrella artifact: one dependency line brings in `scarlet-api`,
`scarlet-sql`, and `scarlet-execution`, and through them `scarlet-core`, `scarlet-columnar`,
and `scarlet-runtime`.

```scala
libraryDependencies += "com.ewoodbury" %% "scarlet" % "0.1.0-SNAPSHOT"
```

No remote repository serves the artifact yet. Run `sbt publishLocal` in this repository first;
it publishes the nine publishable modules to the local Ivy repository, and the line above
then resolves in a consumer build.

## Architecture

One relational tree, one planner, one runner:

- `scarlet-core` holds the `Plan` ADT and `Rel`, the one relational tree. Every transformation
  on a `Dataset`, wide or typed, and every SQL statement builds a `Plan` tree; nothing
  runs until an action.
- `Optimize.simplify` is the one rewrite engine. The typed and wide Scala API and the SQL
  frontend (`Sql.run` in `scarlet-sql`) all build trees that go through it.
- `PhysicalPlanner` (`scarlet-execution`) is the one planner. It lowers an eligible plan to a
  `PhysicalOp` tree, which `Executor` interprets through the `Run*` kernels; the wide-row path
  runs on the same `Executor`. A tree the columnar path does not accept is refused there, not
  silently rewritten.
- Refused plans run on the row path (`StageBuilder` and `DAGScheduler`, also in
  `scarlet-execution`). Type erasure is confined to named boundaries.
- `scarlet-columnar` holds the column batches, the vector kernels, the hash aggregate and join
  kernels, and the local hash exchange. `scarlet-runtime` holds the execution SPIs
  (scheduler, shuffle, partitioner, broadcast) and local in-memory implementations.

The full module map, the accepted plan shapes, and the routing rules are in
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) and [`docs/EXECUTION.md`](docs/EXECUTION.md).

## Example: the typed Scala API

```scala
import com.ewoodbury.scarlet.api.Dataset

object Purchases:
  def main(args: Array[String]): Unit =
    val orders = Dataset.from(
      Seq(
        "ada" -> 40,
        "ada" -> 15,
        "grace" -> 20,
        "grace" -> 80,
        "linus" -> 5,
      ),
    )

    val totals = orders
      .filter { case (_, amount) => amount >= 10 }
      .map { case (customer, amount) => customer -> amount.toLong }
      .reduceByKey(_ + _)

    val loyal = totals.filter { case (_, spent) => spent >= 50 }

    println(loyal.collect())
    println(loyal.map { case (_, spent) => spent }.sum)
```

The example runs from any package: `ElemKind`, which `map` and `filter` resolve, is public, and
`reduceByKey` takes its combine function after the collection's key/value evidence, so the
placeholder form infers. `externaluser.TestExternalUser` in the test suite compiles and runs
this example from outside `com.ewoodbury.scarlet`.

## Example: SQL

The `Dataset` API and `Sql.run` share the same plans. `Sql.run` converts one SELECT statement
into `Dataset` builders; a statement outside the supported set throws and names the
node.

```scala
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

object Totals:
  def main(args: Array[String]): Unit =
    val orders: Dataset[Row] = Dataset.fromColumns(
      Vector(
        Column.int32("customer", Array(1, 1, 2, 2, 3)),
        Column.int64("amount", Array(40L, 15L, 20L, 80L, 5L)),
      ),
    )

    Sql
      .run(
        "select customer, sum(amount) as total from orders group by customer",
        Map("orders" -> orders),
      ) match
      case QueryResult.Rows(rows) => rows.collect().foreach(row => println(row.cells))
      case QueryResult.Value(total, _) => println(total)
```

## Loading and writing files

The `scarlet-io` module (not part of the umbrella `scarlet` artifact) reads CSV and NDJSON files
straight into `Dataset[Row]` with bounded extra memory: a fixed-size parse buffer
feeds typed column arrays directly, so no per-line strings or row objects are built for the file.
Writes stream incrementally to a `Path` or an `OutputStream` with correct quoting and escaping,
and every entry point closes its stream on success, parse failure, and `close`.

```scala
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.io.{CsvReader, CsvWriter, NdjsonReader, NdjsonWriter}

val schema = Vector(
  ColumnField("id", ColumnKind.Int32),
  ColumnField("name", ColumnKind.Utf8),
)

// Explicit schema, or infer one from the header and a sample (Int32 -> Int64 -> Bool ->
// Float64 -> Utf8 per column). Empty fields and missing JSON keys are nulls.
val rows: Dataset[Row] = CsvReader.read("people.csv", schema)
val inferred = CsvReader.infer("people.csv")
val projected = CsvReader.read("people.csv", schema, projection = Some(Vector("name")))

// Batch iterators process larger-than-heap files a chunk of rows at a time;
// they are AutoCloseable and close the stream at end of input or on failure.
CsvReader.batches("people.csv", schema, chunkRows = 10000).foreach { chunk =>
  chunk.foreach(row => println(row.cells))
}

// Writers take a collection in partition order and write LF line endings; nulls are
// empty CSV fields and JSON nulls. A Path overload opens and closes the file; an
// OutputStream overload only flushes, leaving ownership with the caller.
CsvWriter.write(rows, "people-out.csv")
NdjsonWriter.write(rows, System.out)
```

CSV parsing is RFC 4180 (quoted commas, doubled quotes, quoted newlines, CRLF/LF/CR record
ends, optional delimiter and header). NDJSON parsing is one strict JSON object per line; a
nested value under a projected key, a malformed number, or trailing text throws naming the
line. Round trips preserve every kind, including decimals and Unicode.

## Inspecting queries: explain and metrics

`explain` describes what a query will run without running it: the plan as the collection holds it,
and the path the planner chooses for it — `columnar` with its physical operator tree, or `row
fallback` with the one-line refusal reason. It executes no action and calls no user function, and
its output is deterministic: functions, partitions, and data mask to stable tokens.

```scala
orders.explain()
Sql.explain("select customer, sum(amount) from orders group by customer", Map("orders" -> orders))
```

A measured action returns the same result as the plain action, with the metrics of the run that
produced it: wall time, output rows (where the action returns rows), peak accounted memory, spill
files and bytes published, batches published, and the planner's path. Each measured run gets its
own metrics sink, so concurrent measured queries never mix numbers. A spilling query publishes its
files instead of reserving them, so its accounted peak stays zero.

```scala
val measured = orders.collectMeasured()
measured.result // the same rows collect() returns
measured.metrics // wallTime, outputRows, peakAccountedBytes, spill counters, ...
```

Source: `Dataset.explain`/`collectMeasured`/`countMeasured`, `Sql.explain`,
`ExecutionMetrics`, and `TestQueryIntrospection`.

## Parquet files

The `scarlet-parquet` module is optional and deliberately not part of the `scarlet` umbrella:
adding `"com.ewoodbury" %% "scarlet-parquet" % "0.1.0-SNAPSHOT"` beside the umbrella brings a
small reader and writer that read and write Parquet files with no third-party dependencies —
the Thrift compact protocol metadata is coded on JDK streams.

A file, a list of files, or a folder of files is a lazy table. The columns come from the files:

```scala
val orders = Dataset.fromSource(ParquetReader.source(Paths.get("orders/")))
Sql.run("select country, count(*) from orders group by country", Map("orders" -> orders))
```

Java uses `Parquet.scan(path)`. A folder means all files below it that end in `.parquet`, and they
must have the same column names and kinds. A declared schema can also be given:

```scala
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter, RowGroupFilter}

ParquetWriter.write(collection, Paths.get("data.parquet"), rowGroupRows = 65536)
val rows = ParquetReader.read(
  Paths.get("data.parquet"),
  schema,
  projection = Some(Vector("id", "name")),
  filter = Some(RowGroupFilter.between("id", 10, 20)),
)
```

The writer emits uncompressed, PLAIN-encoded files with one data page per column per row group
and per-column statistics (null count, and min/max for the ordered kinds). The reader reads those
files and files written by other writers that use PLAIN or RLE_DICTIONARY values and v1 data
pages; it maps Int32, Int64, Float32, Float64, Bool, Utf8, Decimal (precision up to 18), Date
(days since 1970-01-01), and Timestamp (microseconds; MILLIS scales by an exact x1000) columns,
validates the file's schema against the declared one column by column, and skips row groups
whose statistics prove they hold no matching rows — a skip only ever happens on a bound the file
really gives, so the result never differs from filtering after the read. Compressed files, v2
data pages, nested schemas, TIMESTAMP(NANOS), a TIMESTAMP without a readable unit, and INT96
columns are refused by name.

## Performance and memory

Every number below is recorded in [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) or
[`docs/CROSS-ENGINE.md`](docs/CROSS-ENGINE.md), cited with its source section, commit, machine,
and JDK. Nothing here is re-measured or averaged from other runs.

### Cross-engine board (2026-11-17)

Twelve queries against DuckDB 2.0.0 at 1e6 and 1e7 rows, recorded at commit `22e90dc` on
`sjc-gpu-01` (OpenJDK 21.0.13.0.2, four threads, spill on at a 64 MiB budget, `-Xmx10g`). This
is a recorded comparison, not a CI gate; the CI gate is PerfCheck. Full protocol, checksums,
plan arms, and allocation columns: [`docs/CROSS-ENGINE.md`](docs/CROSS-ENGINE.md),
"2026-11-17 — full board, pinned".

Scarlet is ahead on count, sum, countByKey, reduceByKey, join, join sum, and sort at both sizes;
sort is 9.97x ahead at 1e6 and 9.73x ahead at 1e7. It is behind on these rows (p50 medians and
Scarlet allocation from the same table):

| rows | query | DuckDB p50 | Scarlet p50 | ratio | Scarlet alloc |
| --- | --- | ---: | ---: | --- | ---: |
| 1e6 | filter + distinct | 1.293 ms | 5.396 ms | 4.17x behind | 31.525 MB |
| 1e6 | filter + topn | 1.602 ms | 4.500 ms | 2.81x behind | 16.315 MB |
| 1e6 | filter + twogroup | 1.763 ms | 4.732 ms | 2.68x behind | 17.855 MB |
| 1e6 | filter + keymod | 1.748 ms | 2.317 ms | 1.33x behind | 0.956 MB |
| 1e7 | filter + join agg | 47.307 ms | 56.283 ms | 1.19x behind | 190.176 MB |
| 1e7 | filter + distinct | 9.731 ms | 62.245 ms | 6.40x behind | 309.630 MB |
| 1e7 | filter + topn | 9.599 ms | 48.938 ms | 5.10x behind | 162.907 MB |
| 1e7 | filter + twogroup | 11.303 ms | 45.097 ms | 3.99x behind | 175.476 MB |

### Spill

SpillBench baseline, recorded 2026-10-28 on an Apple M1 Pro (8 cores) with OpenJDK 17.0.16,
through sbt: grouped sum over 1e6 rows is 16.521 ms with spill off at one thread; with spill on
at the default 64 MiB budget the same inputs fit, write no files, and measure 16.072 ms; at a
64 KiB stress budget it is 234.846 ms and writes 22 files. Sort-merge over 147456 pairs is
25.660 ms off, 11.563 ms on at the default budget with no files, and 492.002 ms at the 64 KiB
stress budget with 44 files and 8 merge passes. The grouped and sort-merge checksums match the
generators, the in-memory columnar result, and the row path. Source:
[`docs/BENCHMARKS.md`](docs/BENCHMARKS.md), "Spill" / "Baseline".

At 1e7 rows under heap caps (SpillScaleBench, aarch64 container with 4 cores, OpenJDK 21.0.13,
warmup 1, rounds 3): filter-sort with spill on at a 1 MiB budget under `-Xmx256m` is 504.817 ms
against 117.508 ms off under `-Xmx2g` (4.30x); filter-reducebykey on at 4 KiB under `-Xmx1g` is
55.931 ms against 16.268 ms off under `-Xmx2g` (3.44x); filter-joinsum on at 16 MiB is
445.721 ms against 128.310 ms off on the same `-Xmx3g` heap (3.47x, 8 files). The published
checksums match the 1e7 cross-engine values, and spill files are deleted before the action
returns. Source: [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md), "2026-11-17 — spill at 1e7".

### The 128 MB spill gate

`make test-spill` runs the spill suites and the spill bench in a forked JVM capped at 128 MB;
the launcher sbt process gets 1 GB so compilation does not compete. The suites force spill with
byte budgets and the bench asserts the file and merge counters, so a path that stops spilling
fails on a counter. The heap cap bounds each forked process (in-memory Off mode and the bench
digest included) but is not itself the spill oracle. Source: the `Makefile`.

### Query budgets, timeouts, and cancellation

`QueryOptions` bounds one query without touching the process conf: a `memoryLimitBytes` working-set
limit, per-query `spillMaxFiles`/`spillMaxBytes` caps with the same exclusive-upper-bound semantics
as the process ones, a `timeout`, and a `CancellationToken` another thread can cancel. The entry
points are `collect(options)` and `count(options)` on `Dataset`, `Sql.run(statement, tables,
options)`, and `QueryOptions.using` around any action; every field defaults to today's behavior,
and pool workers inherit the bound options.

The memory limit bounds the working set the engine accounts for a query — the group, sort, and
live column-batch sets that reserve on the query's account, decoded scan batches, and the rows of a
collected result until the caller has them. It is not a hard heap cap: driver-side collections and
unreserved buffers are not counted. A reservation over the limit fails the query
with `MemoryLimitExceededException`, which names the limit and the observed bytes and is never
retried. Cancellation is cooperative: checkpoints sit at query start, task attempts, and morsel
dispatches, so a single long user function cannot be preempted. A cancelled query fails with
`CancellationException`, a timed-out query with `TimeoutException`, neither is retried, and every
path — cancel, timeout, limit trip, and spill-cap trip — releases the job's spill files, shuffle,
and broadcast state and resets the memory account. Source: `QueryOptions`, `CancellationToken`,
`TestQueryOptions`, and `externaluser.TestExternalUserQueryOptions`.

## Known limitations for 0.1.0

- **Spill is opt-in.** `spillEnabled` defaults to `false` (`EngineConfig`). Disk spill exists and
  is tested (`make test-spill`), but a query does not spill unless it is turned on.
- **A generic `map` or `filter` on a `Dataset[Row]` loses the schema.** The column
  schema is unknown afterwards, so operations that need the column schema cannot be
  applied to such a result.
- **Single node, no cost-based optimization.** Scarlet runs one JVM. Join strategy is chosen
  by hint (shuffle-hash, broadcast, or sort-merge); cost-based join reordering and a full
  ClickBench/TPC-H benchmark push are post-0.1.0.