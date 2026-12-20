# External table sources

How a host supplies a lazy table. Every claim was checked on `origin/main` (`7d253841`),
which contains the `TableSource` scan from #1006. This document adds no API. Column batches
are in [COLUMNAR-BATCHES.md](COLUMNAR-BATCHES.md). File formats are in
[IO-FORMATS.md](IO-FORMATS.md). `explain` strings are in
[EXPLAIN-AND-PLANNING.md](EXPLAIN-AND-PLANNING.md).

## The scan contract

`TableSource` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/TableSource.scala:14-28`)
is three members:

| Member | Contract |
| --- | --- |
| `schema: Vector[ColumnField]` | Names and kinds in ordinal order. Names are unique and non-empty (`:16-17`). |
| `estimatedRows: Option[Long] = None` | A planner hint. `None` when the source does not know (`:19-20`). |
| `scan(projection, limit): ColumnarCursor` | One forward-only cursor (`:28`). |

`projection` is `None` when every column is read. A named projection lists schema names in
schema order, never empty and never with a duplicate (`:6-7`, `:25-26`). The cursor yields
those columns in that order. An unknown name is refused. `limit` is a hint: a source may
ignore it, and the engine still returns the correct rows (`:8-9`). The engine closes the
cursor on success, on failure, and when the query stops early, is cancelled, or times out
(`:9-10`). A scan runs on the query's task threads. One open cursor is not shared across
threads (`:12`).

`Plan.TableScan` (`Plan.scala:101-106`) holds the source. It is not a `Plan.Source` of
partitions. Building it refuses an empty schema (`"a table source needs a column"`) and a
duplicated name (`"column names must be unique"`).

`ColumnarBatch.ofInputs` (`ColumnarBatch.scala:104-105`) and `ColumnarCursor.of`
(`ColumnarCursor.scala:17-18`) are the builders an in-memory source uses. `of` closes itself
after the last batch (`ColumnarCursor.scala:16`).

## Entry points

`DistCollection.fromSource(source)` stores `Plan.TableScan(source)` and does not scan
(`DistCollection.scala:641-642`). The scaladoc says rows are read when an action runs
(`:637-639`).

`Sql` keeps the existing `Map[String, DistCollection[WideRow]]` overloads. `Map` erases, so
each source overload has its own bytecode name. Scala callers still write `run` and
`explain`. A Java caller uses the bytecode name:

| Scala call | `@targetName` | Source |
| --- | --- | --- |
| `Sql.run(statement, Map[String, TableSource])` | `runSources` | `Sql.scala:110-112` |
| `Sql.run(statement, sources, options)` | `runSourcesWithOptions` | `:118-124` |
| `Sql.run(engine, statement, sources)` | `runSourcesOnEngine` | `:130-136` |
| `Sql.run(engine, statement, sources, options)` | `runSourcesOnEngineWithOptions` | `:142-149` |
| `Sql.explain(statement, sources)` | `explainSources` | `:155-157` |
| `Sql.explain(engine, statement, sources)` | `explainSourcesOnEngine` | `:163-169` |
| `Sql.run(statement, Map[String, SqlTable])` | `runMixed` | `:176-178` |
| `Sql.run(statement, mixed, options)` | `runMixedWithOptions` | `:181-187` |
| `Sql.explain(statement, mixed)` | `explainMixed` | `:190-192` |

`SqlTable` (`Sql.scala:16-18`) is `Rows(DistCollection[WideRow])` or `Source(TableSource)`.
`Source` becomes `DistCollection.fromSource` (`:199-205`). There is no engine overload for a
mixed map.

## Built-in adapters

These open the file on `scan`, not when the source is built. The umbrella project does not
depend on `scarlet-io` or `scarlet-parquet` (`build.sbt:311`, `:200-201`, `:212-215`).

| Call | What it opens |
| --- | --- |
| `CsvReader.source(path, schema, chunkRows = 4096, delimiter = ',', hasHeader = true)` | The path, on each scan (`CsvReader.scala:214-221`). |
| `CsvReader.source(open, schema, chunkRows, delimiter, hasHeader)` | A fresh stream from `open` (`:224-230`). |
| `NdjsonReader.source(path, schema, chunkRows = 4096)` | The path (`NdjsonReader.scala:112-117`). |
| `NdjsonReader.source(open, schema, chunkRows)` | A fresh stream. `chunkRows` has no default on this overload (`:120-124`). |
| `ParquetReader.source(path, fields)` | The path. The schema argument is named `fields` (`ParquetReader.scala:65-68`). |

Each of those scaladocs says `projection` and `limit` are honored. The stream owner is
`private[io]` (`StreamTableSource.scala:14`).

## What a run actually does

Binding replaces each `Plan.TableScan` with an in-memory `Plan.Source` of wide columns
(`TableScanRun.scala:85-105`). `readBatches` pulls every batch the limit allows into a
`Vector` before that source is returned (`:107-131`), and the cursor is closed before the
method returns (`:99-105`). Later operators see those partitions, not the open cursor. A
source is therefore not streamed through the rest of the plan: the rows that were read are
resident first. This check did not allocate a source larger than the heap.

`explain` does not bind. `DefaultExecutionService.explain` calls `QueryExplain.of`
(`DefaultExecutionService.scala:317-318`), and `QueryExplain` says it does not execute
(`QueryExplain.scala:9`). `sourceRows` of a `TableScan` returns `estimatedRows.getOrElse(0)`
and does not scan (`DefaultExecutionService.scala:110`). `collect` calls `execute` (`DistCollectionActions.scala:28-29`), and `executePartitions`
binds before it runs (`DefaultExecutionService.scala:123-133`). `count` binds before it
counts (`:412-413`). `take(n)` binds with that limit (`:727-728`). A row step above a scan
(`map`, `filter`, `flatMap`, `mapPartitions`, `repartition`, `coalesce`, `sortBy`) binds the
scan with no pushed limit and keeps the step (`TableScanRun.scala:31-44`, `:47-53`). An
unbound scan that reaches stage build throws `IllegalStateException` (`"a table scan must be
bound before a stage is built"`, `StageBuilder.scala:760-761`).

Projection is the columns one relational tree reads, in schema order, and only when that tree
has a single scan (`TableScanRun.scala:73-81`, `:229-240`). A projection that names every
column is passed as `None` (`:200`). Limit is pushed only through `Scan`, `Project`, and
`Limit` (`:202-223`). A sort, filter, aggregate, join, or other non-prefix stops the push.
The engine still applies its own limit after the read (`:8-9`, `:114-128`).

A JDK 17.0.16 run of a two-column `id`/`amount` source (rows `(1, 4)`, `(2, 9)`, `(3, 1)`),
and the same shape plus a third column `flag`, printed:

```text
scans-before-explain 0
scans-after-explain 0
explain path: row fallback
explain reason: lowering refused node=TableScan kind=none lowering=PhysicalPlanner
sql-explain path: row fallback
sql-explain reason: lowering refused node=RelOp kind=none lowering=PhysicalPlanner
scans-after-collect 1
project projection amount
filter projection none
wide-project projection amount
wide-filter projection id,amount
limit limit 2
sort-limit limit none
take limit 1
take-close closed 1
close-success 1
close-failure 1 IllegalArgumentException
close-cancel 1 ScarletCancellationException
close-timeout 1 QueryTimeoutException
table-source-probe-ok
```

`select amount from sales` asked for `amount` only. `select amount from sales where id > 1`
on two columns asked for `None`, because both columns are required. The same filter on
`id`, `amount`, `flag` asked for `id,amount` and not `flag`. `limit 2` and `take(1)` passed
that limit. `order by amount desc limit 1` passed no limit. SQL `explain` of
`select id from sales` also scanned zero times; the refusal names `RelOp`, because the
statement is a relational plan over the scan. Collect scanned once. The cursor closed once
on success, on a scan that threw `IllegalArgumentException`, on cancel
(`ScarletCancellationException`, a `CancellationException`), on a 50 ms timeout (the thrown class was `QueryTimeoutException`,
a `TimeoutException`), and on `take(1)`. Cancel and timeout also logged
`DefaultExecutionService: query job=<id> failed by cancellation` and `failed by timeout`.

## Example

This class lives outside `com.ewoodbury.scarlet`. It was compiled with Scala 3.10.1 against
the umbrella `scarlet` classpath and run on Homebrew JDK 17.0.16.

```scala
package com.example

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

final class Sales(val pairs: Vector[(Int, Int)]) extends TableSource:
  val schema: Vector[ColumnField] = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("amount", ColumnKind.Int32),
  )

  def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
    val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
    val kept = limit match
      case Some(rows) if rows >= 0L && rows < pairs.length.toLong => pairs.take(rows.toInt)
      case _ => pairs
    val inputs = names.map { name =>
      val values = name match
        case "id" => kept.map(_._1).toArray
        case "amount" => kept.map(_._2).toArray
        case other =>
          throw new IllegalArgumentException(s"column $other is not in the table")
      WideInput.ints(name, values)
    }
    ColumnarCursor.of(Vector(ColumnarBatch.ofInputs(inputs)))

object SalesExample:
  def main(args: Array[String]): Unit =
    val sales = new Sales(Vector((1, 4), (2, 9), (3, 1)))
    val table = DistCollection.fromSource(sales)
    table.explain().linesIterator.foreach { line =>
      if line.startsWith("path:") || line.startsWith("reason:") then println(line)
    }
    table.collect().foreach { row =>
      println(row.cells.mkString(","))
    }
    println("table-source-example-ok")
```

Stdout:

```text
path: row fallback
reason: lowering refused node=TableScan kind=none lowering=PhysicalPlanner
Int32(1),Int32(4)
Int32(2),Int32(9)
Int32(3),Int32(1)
table-source-example-ok
```
