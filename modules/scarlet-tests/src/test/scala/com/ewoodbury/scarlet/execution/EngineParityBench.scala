package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, Int32Column, Int64Column}
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Plan, WideInput}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}
import com.ewoodbury.scarlet.support.Check

/**
 * Typed engine versus column engine, one query at a time. Not a test, and not part of `make test`.
 *
 * Each row of the output is one [[CrossEngineBench]] query: the typed `Dataset` plan that bench
 * times (`PhysicalPlanner` / `Executor`), beside the same work written in SQL over the same values
 * as int or long columns (`Executor`). Both arms read the same arrays, filter `k % 3 != 0` and
 * `v >= 0` (the two-filter cell, no nulls), and fold their output into one checksum. A checksum
 * mismatch fails the run.
 *
 * The typed arm uses the [[CrossEngineBench]] action recipe (`count`, `collect` of a small grouped
 * result, [[SortChecksum]] or [[JoinValueSum]] in place). The column arm builds its plan once and
 * times execution: a row count for counts, and an in-place fold of the `Executor` result batches
 * otherwise. A scalar `SUM` statement is bound on every round, because `Sql.run` evaluates it
 * eagerly; `bind_ms` prints that bind on a one-row table so it can be read off. `groupbykey` has
 * no column equivalent (no list aggregate) and is not timed.
 *
 * The `value-*` rows keep only `v >= 0`, so they time the arms without the modulo compute. SQL has
 * no `%`; the column arm writes `k % 3` as `k - k / 3 * 3`.
 *
 * `steady_ms` is the median of the last ten rounds; `p50_ms` is the median of every round.
 * `PARITY_QUERY` runs one query; inputs are built only for the selected queries, so a 1e7 sweep
 * runs one query per JVM. At 1e7 the typed `countByKey` refuses its 64 MiB closed-kernel budget.
 *
 * {{{
 * PARITY_ROWS=1000000 PARITY_WARMUP=30 PARITY_ROUNDS=20 PARITY_THREADS=4 \
 *   sbt -J-Xmx4g "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.EngineParityBench"
 * }}}
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Var"))
object EngineParityBench:

  private val groups = 1024
  private val sourcePartitions = 2
  private val batchSize = 8192
  private val topLimit = 100
  private val bucket = 100
  private val filterSql = "k - k // 3 * 3 <> 0 and v >= 0"

  private final case class Arm(name: String, run: () => Long, plan: Plan[?])

  /** Built only when selected, so one JVM holds one query's inputs. */
  private final class Query(val name: String, typedArm: => Arm, columnArm: => Arm):
    lazy val typed: Arm = typedArm
    lazy val column: Arm = columnArm

  private final case class Timing(steadyMs: Double, p50Ms: Double, checksum: Long)

  def main(args: Array[String]): Unit =
    val rows = env("PARITY_ROWS", 1_000_000)
    val warmup = env("PARITY_WARMUP", 30)
    val rounds = math.max(env("PARITY_ROUNDS", 20), 10)
    val threads = env("PARITY_THREADS", 4)
    val only = sys.env.get("PARITY_QUERY").filter(_.nonEmpty)
    val savedConf = EngineConfig.get
    val savedRuntime = ScarletRuntime.get
    val scheduler = new LocalTaskScheduler(threads)
    var status = 0
    try
      EngineConfig.set(
        savedConf.copy(
          threadPoolSize = threads,
          columnarBatchSize = batchSize,
          defaultPartitions = threads,
        ),
      )
      ScarletRuntime.set(savedRuntime.copy(scheduler = scheduler))
      println(
        s"rows=$rows warmup=$warmup rounds=$rounds threads=$threads batch=$batchSize " +
          s"bind_ms=${fmt(bindMs())}",
      )
      println(
        "query typed_ms column_ms column/typed typed_p50 column_p50 checksum typed_op column_op",
      )
      val selected = queries(rows).filter(query => only.forall(Check.same(_, query.name)))
      only match
        case Some(name) if selected.isEmpty =>
          System.err.println(s"unknown PARITY_QUERY $name")
          status = 1
        case _ =>
          val failures = selected.flatMap { query =>
            val typed = time(query.typed, warmup, rounds)
            val column = time(query.column, warmup, rounds)
            println(
              s"${query.name} ${fmt(typed.steadyMs)} ${fmt(column.steadyMs)} " +
                s"${fmt(column.steadyMs / typed.steadyMs)}x ${fmt(typed.p50Ms)} ${fmt(column.p50Ms)} " +
                s"${typed.checksum} ${opName(query.typed.plan)} ${opName(query.column.plan)}",
            )
            if typed.checksum == column.checksum then Nil
            else List(s"${query.name}: typed ${typed.checksum} column ${column.checksum}")
          }
          if failures.nonEmpty then
            System.err.println(s"engine parity failed: ${failures.mkString("; ")}")
            status = 1
    finally
      try scheduler.shutdown()
      finally
        EngineConfig.set(savedConf)
        ScarletRuntime.set(savedRuntime)
    if status != 0 then sys.exit(status)

  private def queries(rows: Int): Vector[Query] =
    lazy val keys = Array.tabulate(rows)(row => row % groups)
    lazy val values = lcgValues(rows)
    lazy val order = permutation(rows)
    lazy val sideWidth = 10 * groups
    lazy val sideKeys = Array.tabulate(sideWidth)(row => row % groups)
    lazy val sideValues = Array.tabulate(sideWidth)(row => row % 100)
    lazy val ints = DatasetPlans.ofIntPairs(keys, values, sourcePartitions)
    lazy val longs =
      DatasetPlans.ofLongPairs(keys.map(_.toLong), values.map(_.toLong), sourcePartitions)
    lazy val sorted = DatasetPlans.ofIntPairs(order, values, sourcePartitions)
    lazy val side = DatasetPlans.ofIntPairs(sideKeys, sideValues, sourcePartitions)
    lazy val tTable = table(WideInput.ints("k", keys), WideInput.ints("v", values))
    lazy val lTable =
      table(WideInput.longs("k", keys.map(_.toLong)), WideInput.longs("v", values.map(_.toLong)))
    lazy val pTable = table(WideInput.ints("k", order), WideInput.ints("v", values))
    lazy val sTable = table(WideInput.ints("k", sideKeys), WideInput.ints("w", sideValues))
    // Only the tables a statement names are built.
    def tables(sql: String): Map[String, Dataset[Row]] =
      Vector(
        "t" -> (() => tTable),
        "l" -> (() => lTable),
        "p" -> (() => pTable),
        "s" -> (() => sTable),
      )
        .filter((name, _) =>
          s" $sql ".contains(s" from $name ") || s" $sql ".contains(s" join $name "),
        )
        .map((name, build) => name -> build())
        .toMap
    lazy val filtered = filterInts(ints)
    lazy val joined = filtered.join(side)
    lazy val valued = ints.filterValues((value: Int) => value >= 0)
    Vector(
      new Query(
        "value-count",
        Arm("typed", () => valued.count(), valued.plan), {
          val sql = "select k from t where v >= 0"
          countArm(sql, tables(sql))
        },
      ),
      new Query(
        "value-countbykey", {
          val counted = valued.countByKey
          Arm(
            "typed",
            () => counted.collect().map((key, count) => key * 31L + count).sum,
            counted.plan,
          )
        }, {
          val sql = "select k, count(*) from t where v >= 0 group by k"
          foldArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-count",
        Arm("typed", () => filtered.count(), filtered.plan), {
          val sql = s"select k from t where $filterSql"
          countArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-sum",
        Arm("typed", () => filtered.values.sum, filtered.values.plan), {
          val sql = s"select sum(v) from t where $filterSql"
          scalarArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-countbykey", {
          val counted = filtered.countByKey
          Arm(
            "typed",
            () => counted.collect().map((key, count) => key * 31L + count).sum,
            counted.plan,
          )
        }, {
          val sql = s"select k, count(*) from t where $filterSql group by k"
          foldArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-reducebykey", {
          val reduced = filterLongs(longs).reduceByKey[Long, Long](_ + _)
          Arm(
            "typed",
            () => reduced.collect().map((key, sum) => key * 31L + sum).sum,
            reduced.plan,
          )
        }, {
          val sql = s"select k, sum(v) from l where $filterSql group by k"
          foldArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-join",
        Arm("typed", () => joined.count(), joined.plan), {
          val sql = s"select t.k from t join s on t.k = s.k where t.$joinFilter"
          countArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-joinsum",
        Arm("typed", () => JoinValueSum.of(joined), joined.plan), {
          val sql = s"select sum(t.v * 31 + s.w) from t join s on t.k = s.k where t.$joinFilter"
          scalarArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-sort", {
          val ordered = filterInts(sorted).sortByIntKey
          Arm("typed", () => SortChecksum.of(ordered), ordered.plan)
        }, {
          val sql = s"select k, v from p where $filterSql order by k"
          foldArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-distinct", {
          val distinct = CrossEngineShapes.distinct(filtered)
          Arm("typed", () => distinct.count(), distinct.plan)
        }, {
          val sql = s"select distinct k from t where $filterSql"
          countArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-topn", {
          val top = CrossEngineShapes.sorted(filterInts(sorted))
          Arm("typed", () => CrossEngineShapes.pairChecksum(top.take(topLimit)), top.plan)
        }, {
          val sql = s"select k, v from p where $filterSql order by v desc, k limit $topLimit"
          foldArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-twogroup", {
          val grouped = CrossEngineShapes.twoGroup(filtered)
          Arm("typed", () => CrossEngineShapes.tripleChecksum(grouped.collect()), grouped.plan)
        }, {
          val sql = s"select k, count(*), sum(v) from t where $filterSql group by k"
          foldArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-globallist",
        // ClickBench 2/3/6 shape: one group over every row with a list of measures. The typed arm
        // collects the survivors, so read its time as a reference only.
        Arm(
          "typed",
          () =>
            val rows = filtered.collect()
            val (count, sum) = (rows.size.toLong, rows.iterator.map(_._2.toLong).sum)
            val (low, high) = (rows.iterator.map(_._2).min, rows.iterator.map(_._1).max)
            ((count * 31L + sum) * 31L + low) * 31L + high
          ,
          filtered.plan,
        ), {
          val sql = s"select count(*), sum(v), min(v), max(k) from t where $filterSql"
          foldArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-keymod", {
          val modded = CrossEngineShapes.keyMod(filtered)
          Arm("typed", () => CrossEngineShapes.pairChecksum(modded.collect()), modded.plan)
        }, {
          val sql = s"select k - k // $bucket * $bucket, count(*) from t where $filterSql " +
            s"group by k - k // $bucket * $bucket"
          foldArm(sql, tables(sql))
        },
      ),
      new Query(
        "filter-joinagg", {
          val aggregated = CrossEngineShapes.joinAgg(ints, side, 2)
          Arm("typed", () => CrossEngineShapes.sumChecksum(aggregated.collect()), aggregated.plan)
        }, {
          val sql =
            "select t.k, sum(t.v) from t join s on t.k = s.k where t.k - t.k // 3 * 3 <> 0 " +
              "and t.v >= 0 and s.k - s.k // 3 * 3 <> 0 and s.w < 50 group by t.k"
          foldArm(sql, tables(sql))
        },
      ),
    )

  private val joinFilter = "k - t.k // 3 * 3 <> 0 and t.v >= 0"

  private def filterInts(data: Dataset[(Int, Int)]): Dataset[(Int, Int)] =
    data.filterKeys((key: Int) => key % 3 != 0).filterValues((value: Int) => value >= 0)

  private def filterLongs(data: Dataset[(Long, Long)]): Dataset[(Long, Long)] =
    data.filterKeys((key: Long) => key % 3 != 0).filterValues((value: Long) => value >= 0)

  private def table(inputs: WideInput*): Dataset[Row] =
    DatasetPlans.ofColumns(inputs.toVector, sourcePartitions)

  private def rowsOf(sql: String, tables: Map[String, Dataset[Row]]) =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows
      case QueryResult.Value(Some(_), _) => throw new IllegalStateException(s"expected rows: $sql")

      case QueryResult.Value(None, _) => throw new IllegalStateException("expected a scalar value")
  private def countArm(sql: String, tables: Map[String, Dataset[Row]]): Arm =
    val rows = rowsOf(sql, tables)
    Arm("column", () => rows.count(), rows.plan)

  private def scalarArm(sql: String, tables: Map[String, Dataset[Row]]): Arm =
    val plan = Sql.run(sql, tables) match
      case QueryResult.Value(Some(_), rows) => rows.plan
      case QueryResult.Value(None, _) => throw new IllegalStateException("expected a scalar value")
      case QueryResult.Rows(rows) => rows.plan
    Arm(
      "column",
      () =>
        Sql.run(sql, tables) match
          case QueryResult.Value(Some(result), _) => result
          case QueryResult.Value(None, _) =>
            throw new IllegalStateException(s"expected a value: $sql")
          case QueryResult.Rows(_) => throw new IllegalStateException(s"expected a value: $sql"),
      plan,
    )

  /** In-place fold of the staged result: `acc * 31 + field` per row, summed over rows. */
  private def foldArm(sql: String, tables: Map[String, Dataset[Row]]): Arm =
    val rows = rowsOf(sql, tables)
    val op = PhysicalPlanner
      .lower(rows.plan)
      .getOrElse(throw new IllegalStateException(s"column arm did not lower: $sql"))
    Arm(
      "column",
      () =>
        val query = QueryContext.compatibility
        QueryContext.run(query)(context => Executor.batches(op, context).map(fold).sum)
      ,
      rows.plan,
    )

  private def fold(batch: ColumnBatch): Long =
    var sum = 0L
    var row = 0
    while row < batch.length do
      var hash = 0L
      batch.columns.foreach { column =>
        hash = hash * 31L + cell(column, row)
      }
      sum += hash
      row += 1
    sum

  private def cell(column: Any, row: Int): Long = column match
    case ints: Int32Column => if ints.isValid(row) then ints.values(row).toLong else 0L
    case longs: Int64Column => if longs.isValid(row) then longs.values(row) else 0L
    case other => throw new IllegalStateException(s"fold reads int and long columns, not $other")

  private def time(arm: Arm, warmup: Int, rounds: Int): Timing =
    def run(): Long =
      ScarletRuntime.get.shuffle.clear()
      arm.run()

    var checksum = run()
    (0 until warmup).foreach(_ => checksum = run())
    val samples = (0 until rounds).toVector.map { _ =>
      ScarletRuntime.get.shuffle.clear()
      val start = System.nanoTime()
      checksum = arm.run()
      (System.nanoTime() - start).toDouble / 1e6
    }
    Timing(median(samples.takeRight(10)), median(samples), checksum)

  private def bindMs(): Double =
    val one = Map(
      "t" -> table(WideInput.ints("k", Array(1)), WideInput.ints("v", Array(1))),
      "s" -> table(WideInput.ints("k", Array(1)), WideInput.ints("w", Array(1))),
    )
    val sql = s"select sum(t.v * 31 + s.w) from t join s on t.k = s.k where t.$joinFilter"
    val samples = (0 until 200).toVector.map { _ =>
      val start = System.nanoTime()
      val _ = Sql.run(sql, one)
      (System.nanoTime() - start).toDouble / 1e6
    }
    median(samples.takeRight(50))

  private def opName(plan: Plan[?]): String =
    PhysicalPlanner
      .lower(plan)
      .map {
        case PhysicalOp.WideJoin(_, _, _, _, kind, _) => kind.tag
        case op => op.getClass.getSimpleName
      }
      .getOrElse("row")

  private def median(samples: Vector[Double]): Double =
    val sorted = samples.sorted
    sorted.lift(sorted.length / 2).getOrElse(0.0)

  private def fmt(value: Double): String = f"$value%.3f"

  private def env(name: String, default: Int): Int =
    sys.env.get(name).flatMap(_.toIntOption).getOrElse(default)

  private def lcgValues(count: Int): Array[Int] =
    val values = new Array[Int](count)
    var index = 0
    var state = 0x12345678
    while index < count do
      state = state * 1664525 + 1013904223
      values(index) = ((state & 0x7fffffff) % 2000001) - 1000000
      index += 1
    values

  private def permutation(count: Int): Array[Int] =
    val order = Array.tabulate(count)(identity)
    var state = 58L
    var index = count - 1
    while index > 0 do
      state = (state * 1664525 + 1013904223) & 0xffffffffL
      val other = (state % (index + 1)).toInt
      val held = order(index)
      order(index) = order(other)
      order(other) = held
      index -= 1
    order
