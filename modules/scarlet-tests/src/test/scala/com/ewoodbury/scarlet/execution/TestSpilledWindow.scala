package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig

/** Windows that do not fit in memory give the same rows, in the same order, through files. */
class TestSpilledWindow extends AnyFlatSpec with SpillCheck with SqlQueryCheck:

  private def frames(spec: String) = Vector(
    s"select id, sum(v) over ($spec) as s, count(v) over ($spec) as n, avg(v) over ($spec) as a from t",
    s"select id, sum(d) over ($spec) as s, avg(d) over ($spec) as a, count(*) over ($spec) as n from t",
    s"select id, sum(x) over ($spec) as s, avg(x) over ($spec) as a, min(x) over ($spec) as l, max(x) over ($spec) as h from t",
    s"select id, min(v) over ($spec) as l, max(v) over ($spec) as h, min(day) over ($spec) as e, max(d) over ($spec) as m from t",
    s"select id, first_value(w) over ($spec) as f, last_value(v) over ($spec) as l, nth_value(v, 3) over ($spec) as n from t",
    s"select id, first_value(v ignore nulls) over ($spec) as f, last_value(w ignore nulls) over ($spec) as l from t",
  )

  private def ranks(spec: String) = Vector(
    s"select id, k, w, row_number() over ($spec) as r, rank() over ($spec) as s, dense_rank() over ($spec) as t from t",
    s"select id, ntile(7) over ($spec) as n, percent_rank() over ($spec) as p, cume_dist() over ($spec) as c from t",
    s"select id, lag(v) over ($spec) as a, lag(w, 3) over ($spec) as b, lead(v, 2) over ($spec) as c, lead(w) over ($spec) as d from t",
    s"select id, lag(v, 300, -5) over ($spec) as a, lead(v, 5000, -6) over ($spec) as b from t",
  )

  private val specs = Vector(
    "partition by k order by day, id",
    "partition by hot order by id desc",
    "partition by w, k order by x desc, id",
    "order by id",
  )

  private val streamed =
    specs.flatMap(spec => ranks(spec) ++ frames(spec)) ++
      Vector("partition by hot", "partition by x").flatMap(frames) ++
      frames("partition by k order by id rows between unbounded preceding and current row") ++
      frames("order by k, id rows between unbounded preceding and unbounded following") ++
      Vector(
        "select id, sum(v) over () as s, count(*) over () as n from t",
        "select id, k, row_number() over (partition by k order by id) as r from t where id < 0",
      )

  // Each partition of these has to fit in memory.
  private val whole = Vector(
    "select id, sum(v) over (partition by k order by id rows between 3 preceding and 1 following) as s from t",
    "select id, max(d) over (partition by w order by id rows between current row and unbounded following) as m from t",
    "select id, lag(v, 2 ignore nulls) over (partition by k order by id) as a, lead(w ignore nulls) over (partition by k order by id) as b from t",
  )

  private def same(sql: String, input: Map[String, Dataset[Row]], wrote: Boolean): Unit =
    val wanted = inMemory(sql, input)
    Vector((Tiny, 8, true), (Tiny, 8, false)).foreach { (budget, threads, optimize) =>
      withClue(s"$sql with $budget bytes, $threads threads, optimize $optimize: ") {
        val (got, files) = spilled(sql, input, budget, threads, optimize)
        got.size shouldBe wanted.size
        got.zip(wanted).filter((a, b) => a != b).take(1) shouldBe empty
        if wrote && budget == Tiny then files should be > 0L
      }
    }

  "a window that does not fit" should "give the rows of the one in memory, in order" in {
    val input = tables(1025)
    streamed.filter(_.contains("order by")).foreach { sql =>
      same(sql, input, wrote = !sql.contains("id < 0"))
    }
    streamed.filterNot(_.contains("order by")).foreach(same(_, input, wrote = false))
  }

  it should "rank whole partitions together for the other calls" in {
    val input = tables(1025)
    whole.foreach(same(_, input, wrote = true))
  }

  it should "give the same rows for small inputs" in {
    Vector(0, 1).foreach { rows =>
      val input = tables(rows)
      (streamed ++ whole).foreach(same(_, input, wrote = false))
    }
  }

  it should "spill the same rows for a large input" in {
    val input = tables(40000)
    Vector(
      "select id, row_number() over (partition by k order by id) as r from t",
      "select id, sum(v) over (order by id rows between unbounded preceding and current row) as s from t",
      "select id, lag(v) over (partition by k order by id) as a, lead(w) over (partition by k order by id) as b from t",
    ).foreach { sql =>
      val wanted = inMemory(sql, input)
      val (got, files) = spilled(sql, input, 1L << 20)
      withClue(s"$sql: ")(got shouldBe wanted)
      files should be > 0L
    }
  }

  it should "agree with DuckDB" in {
    val input = tables(1025)
    // Ties would leave the order to each engine, so these end in a column without any.
    val unique = Vector(
      "partition by k order by day, id",
      "order by id",
    )
    // Scarlet orders nulls last whatever the direction, as DuckDB does.
    (unique.flatMap(spec => ranks(spec) ++ frames(spec)) ++ whole).foreach { sql =>
      withClue(s"$sql: ") {
        def byId(rows: Iterable[Vector[Cell]]) = rows.toList.sortBy(_.headOption.map {
          case Cell.Int32(id) => id
          case _ => -1
        })
        val (got, files) = spilled(sql, input, 0L)
        files should be > 0L
        val duck = byId(DuckConformance.query(sql, input))
        byId(got).zip(duck).filter((a, b) => !close(a, b)).take(1) shouldBe empty
        got.size shouldBe duck.size
      }
    }
  }

  private def number(cell: Cell): Option[Double] = cell match
    case Cell.Int32(value) => Some(value.toDouble)
    case Cell.Int64(value) => Some(value.toDouble)
    case Cell.Float64(value) => Some(value)
    // DuckConformance reads a DuckDB DATE as Int32 epoch days; Scarlet keeps a Date cell.
    case Cell.Date(days) => Some(days.toDouble)
    case Cell.Decimal(_, scale, unscaled) => Some(unscaled / math.pow(10, scale))
    case _ => None

  /** Averages of decimals and sums of doubles may differ in the last digits. */
  private def close(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.zip(right).forall { (a, b) =>
      number(a).zip(number(b)).fold(a == b) { (x, y) =>
        math.abs(x - y) <= 1e-6 * math.max(1.0, math.abs(y))
      }
    }

  "one huge partition" should "be refused only by calls that need it whole" in {
    val input = tables(40000)
    val limit = QueryOptions(memoryLimitBytes = Some(8L << 20))
    def run(sql: String) =
      EngineConfig.set(spilling(1L << 20))
      dataset(sql, input).collect(limit).toVector.map(_.cells)
    val good =
      "select id, sum(v) over (order by id rows between unbounded preceding and current row) as s from t"
    run(good).zip(inMemory(good, input)).filter((a, b) => a != b).take(1) shouldBe empty
    // The window gets the two columns it reads and no others, which fit.
    val narrow =
      "select id, sum(v) over (order by id rows between 3 preceding and current row) as s from t"
    run(narrow) shouldBe inMemory(narrow, input)
    val refused = intercept[MemoryLimitExceededException] {
      run(
        "select id, k, hot, v, w, d, day, x, b, sum(v) over (order by id rows between 3 preceding and current row) as s from t",
      )
    }
    refused.getMessage should include("A window partition of")
    refused.getMessage should include("sum over a frame")
    MemoryPool.shared.usedBytes shouldBe 0L
  }

  "a stopped window" should "leave no file and no reservation" in {
    val input = tables(20000)
    Vector(
      "select id, row_number() over (partition by k order by id) as r from t",
      "select id, sum(v) over (partition by hot) as s, ntile(4) over (partition by hot order by id) as n from t",
      "select id, sum(v) over (partition by k order by id rows between 3 preceding and 1 following) as s from t",
    ).foreach(leavesNothing(_, input))
  }
