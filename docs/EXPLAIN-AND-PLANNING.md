# Explain and planning

How to read `explain()` and tell a columnar plan from a row fallback. Every claim cites the code
on `origin/main` (`473cbaca`), and the two plans below are the strings a JDK 17 run printed.
This document adds no API. Query bounds and metrics fields are in
[QUERY-OPTIONS-AND-METRICS.md](QUERY-OPTIONS-AND-METRICS.md).

## Entry points

Each of these returns a string and runs no action. A user function is not called: the run below
counted zero calls inside `.map(_.toString)` during `explain`.

| Call | Source |
| --- | --- |
| `DistCollection.explain()` | `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/DistCollectionActions.scala:88-89` |
| `ScarletEngine.explain(collection)` | `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/ScarletEngine.scala:124-126` |
| `Sql.explain(statement, tables)` | `modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/Sql.scala:76-78` |
| `Sql.explain(engine, statement, tables)` | `Sql.scala:81-86` |
| `JavaEngine.explain(table)` | `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/javaapi/JavaEngine.scala:58-63` |
| `JavaSql.explain(sql, tables)` | `modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/javaapi/sql/JavaSql.scala:56-58` |
| `JavaSql.explain(engine, sql, tables)` | `JavaSql.scala:60-62` |

`Sql.explain` on a scalar describes the rows the aggregate reads. The fold is an action, not a
plan node (`Sql.scala:69-74`). `ScarletEngine.explain` and `JavaEngine.explain` go through the
engine, so they throw `IllegalStateException` after `close` (`ScarletEngine.scala:140-155`).

None of these methods take `QueryOptions`. The run bound a one-second timeout with
`QueryOptions.using` around `explain` and the string did not change. The accept-or-refuse
decision reads `ScarletConf`, not that timeout, memory limit, spill cap, or cancellation token
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/PhysicalPlanner.scala:796-802`).
`columnarExecution` defaults to true (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletConf.scala:41`).
The same run set it false and the filter plan's path became `row fallback` with
`reason: lowering refused node=RelOp kind=none lowering=PhysicalPlanner`.

`JavaSql.explain` of the filter below returned the same string as `Sql.explain`.
`ScarletEngine.explain` of the `map` returned the same string as `DistCollection.explain`.
`JavaEngine.explain` of the unfiltered table reported `path: columnar`.

## Reading the string

`explain` prints the logical plan, then the path `PhysicalPlanner.lower` chooses
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/QueryExplain.scala:5-25`).
Functions, partitions, and collections render as a class name, so the text stays stable
(`QueryExplain.scala:11-13`, `:45-54`). A lambda is `<function>`.

A columnar plan ends with `path: columnar` and a `physical:` tree. A refusal ends with
`path: row fallback` and `reason: lowering refused node=<name> kind=<kind> lowering=<where>`
(`LoweringTrace.scala:96-103`). When the refusal recorded nothing, `kind` is `none` and
`lowering` is `PhysicalPlanner`.

This filter was columnar. `physical: WideFilter1(Scan)` is a filter on column 1 over a scan.

```text
plan:
RelOp
  Filter
    Scan
      Schema
        <Vector1>
      Some
        3
    1
    ColumnCompare
      Gt
      Int32
        5
  Source
    ::
      Partition
        <WideColumns>
      ::
        Partition
          <WideColumns>
        Nil
    Columns
path: columnar
physical:
WideFilter1(Scan)
```

`.map(_.toString)` was refused. The closure is `<function>`. The node name in the reason is
`MapOp`.

```text
plan:
MapOp
  Source
    ::
      Partition
        <Vector1>
      ::
        Partition
          <Vector1>
        Nil
    Unknown
  <function>
path: row fallback
reason: lowering refused node=MapOp kind=none lowering=PhysicalPlanner
```

## What the planner accepts

`PhysicalPlanner.lower` returns a physical tree, or `None` for the row path. It returns `None`
immediately when `columnarExecution` is false (`PhysicalPlanner.scala:796-802`). Otherwise it
peels maps and filters and lowers the base (`PhysicalPlanner.scala:878-887`). Wide filter,
project, join, group, sort, and limit are decided there. `WideLowering` does not choose the
path: it names the columns those physical nodes publish
(`WideLowering.scala:5-10`).

An int SQL comparison lowers, as the filter above did. A Scala closure the planner cannot read
as a column expression stays a `MapOp` and is refused, as `.map(_.toString)` was. A plan the
planner accepts can still fall back at run time when a kernel declines a value; that is a
different event from this refusal, and `explain` does not show it.

`traceLowering` defaults to false (`ScarletConf.scala:138`). When it is on, a real action's
`lower` logs one WARNING if the whole plan stays empty (`PhysicalPlanner.scala:789-801`,
`LoweringTrace.scala:6-14`). `explain` records that line and does not log it
(`LoweringTrace.scala:41-45`).

## Diagnosing a fallback

1. Read `explain`. `path: columnar` means the planner accepted the plan. `path: row fallback`
   and `reason:` name the node that refused.
2. Run `collectMeasured` or `countMeasured`. `ExecutionMetrics.columnarPath` is the same
   planner decision (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ExecutionMetrics.scala:20-22`).
   `fallbackCount` counts kernels that refused during the run. A plan that started on rows
   contributes zero; `columnarPath` is false for it (`ExecutionMetrics.scala:29-31`).
   That rule does not hold for every shape on current `main`: some plans the planner sent to
   rows, such as `.map(_.toString)`, still report `fallbackCount = 1`. See the known gap in
   [QUERY-OPTIONS-AND-METRICS.md](QUERY-OPTIONS-AND-METRICS.md).
3. `QueryMetricsListener.onFallback` is meant to fire only for those runtime refusals, not for a
   plan `explain` already sent to rows (`QueryMetricsListener.scala:36-41`). The same gap applies:
   `.map(_.toString)` fires `onFallback` with reason `MapOp`. Register on
   `QueryMetricsListeners`. A listener exception is logged and does not fail the query
   (`QueryMetricsListener.scala:12-13`).
4. When an action takes the row path, `ScarletLogger` writes one INFO line:
   `DefaultExecutionService: query job=<id> row fallback; columnar lowering declined node=<name>`
   (`DefaultExecutionService.scala:711-716`). The default JUL handler prints INFO
   (`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/ScarletLogger.scala:6-13`).
   `explain` does not emit that line.
5. If every plan falls back, check `ScarletConf.columnarExecution`. The run above forced it
   false and the filter's path changed to row fallback.

## Example

Compiled and run on JDK 17 against the umbrella `scarlet` classpath (`build.sbt:301-311`).
It prints the two plans above and then `explain-example-ok`.

```scala
import com.ewoodbury.scarlet.api.{DistCollection, ScarletEngine}
import com.ewoodbury.scarlet.core.{QueryOptions, ScarletConf, WideInput}
import com.ewoodbury.scarlet.javaapi.JavaEngine
import com.ewoodbury.scarlet.javaapi.JavaTable
import com.ewoodbury.scarlet.javaapi.sql.JavaSql
import com.ewoodbury.scarlet.sql.Sql

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.FiniteDuration

object ExplainExample:
  def main(args: Array[String]): Unit =
    val sales = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.ints("amount", Array(10, 20, 30)),
      ),
      2,
    )
    val tables = Map("sales" -> sales)
    val filter = "select id, amount from sales where amount > 5"
    println(Sql.explain(filter, tables))
    val calls = new AtomicInteger(0)
    val mapped = DistCollection(Seq(1, 2, 3), 2).map { value =>
      val _ = calls.incrementAndGet()
      value.toString
    }
    println(mapped.explain())
    if calls.get() != 0 then throw new IllegalStateException("explain ran the function")
    val timeout = QueryOptions(timeout = Some(FiniteDuration(1, TimeUnit.SECONDS)))
    if QueryOptions.using(timeout)(mapped.explain()) != mapped.explain() then
      throw new IllegalStateException("options changed explain")
    val engine = ScarletEngine(ScarletConf())
    try
      if engine.explain(mapped) != mapped.explain() then
        throw new IllegalStateException("engine explain differed")
    finally engine.close()
    val javaTable = JavaTable.builder()
      .int32("id", Array(1, 2, 3))
      .int32("amount", Array(10, 20, 30))
      .build(2)
    val javaTables = new java.util.HashMap[String, JavaTable]()
    val _ = javaTables.put("sales", javaTable)
    if JavaSql.explain(filter, javaTables) != Sql.explain(filter, tables) then
      throw new IllegalStateException("JavaSql.explain differed")
    val javaEngine = JavaEngine.create()
    try
      if !javaEngine.explain(javaTable).contains("path: columnar") then
        throw new IllegalStateException("JavaEngine.explain was not columnar")
    finally javaEngine.close()
    val before = ScarletConf.get
    ScarletConf.set(before.copy(columnarExecution = false))
    val off = Sql.explain(filter, tables)
    ScarletConf.set(before)
    if !off.contains("path: row fallback") then
      throw new IllegalStateException("columnar off still planned columnar")
    println("explain-example-ok")
```
