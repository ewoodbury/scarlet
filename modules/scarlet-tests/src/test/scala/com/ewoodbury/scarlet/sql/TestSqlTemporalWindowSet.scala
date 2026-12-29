package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/**
 * Window functions and set operations over DATE, TIMESTAMP, and TIME.
 *
 * Ranking, partition aggregates, and set equality match optimize off and the row path. The DuckDB
 * oracle does not bind these kinds, so rows are pinned by hand. Null keys sort last in both
 * directions and compare equal under DISTINCT, UNION, INTERSECT, and EXCEPT. `min` and `max`
 * windows keep the temporal kind and skip nulls; `sum` of a temporal column names the refusal.
 */
class TestSqlTemporalWindowSet extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val early: Long = 3_723_000_000L
  private val noon: Long = 43_200_000_000L
  private val late: Long = 86_399_999_999L

  private val dayEarly: Cell = Cell.Date(-2)
  private val dayTie: Cell = Cell.Date(5)
  private val dayOnly: Cell = Cell.Date(7)
  private val stampEarly: Cell = Cell.Timestamp(-4L)
  private val stampTie: Cell = Cell.Timestamp(8L)
  private val stampOnly: Cell = Cell.Timestamp(2L)
  private val timeEarly: Cell = Cell.Time(early)
  private val timeTie: Cell = Cell.Time(noon)
  private val timeOnly: Cell = Cell.Time(late)

  private val marks: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2, 3, 4, 5)),
      WideInput.ints("q", Array(10, 1, 4, 7, 2)),
      WideInput.nullableDates("d", Array(5, 5, -2, 0, 0), Array(true, true, true, false, false)),
      WideInput.nullableTimestamps(
        "ts",
        Array(8L, 8L, -4L, 0L, 0L),
        Array(true, true, true, false, false),
      ),
      WideInput.nullableTimes(
        "t",
        Array(noon, noon, early, 0L, 0L),
        Array(true, true, true, false, false),
      ),
    ),
    1,
  )

  private val more: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableDates("d", Array(5, 7, 0, 0), Array(true, true, false, false)),
      WideInput.nullableTimestamps(
        "ts",
        Array(8L, 2L, 0L, 8L),
        Array(true, true, false, true),
      ),
      WideInput.nullableTimes(
        "t",
        Array(noon, late, 0L, early),
        Array(true, true, false, true),
      ),
    ),
    1,
  )

  private def tables: Map[String, Dataset[Row]] =
    Map("marks" -> marks, "more" -> more)

  private val tied: Vector[Cell] = Vector(dayTie, stampTie, timeTie)
  private val earlyRow: Vector[Cell] = Vector(dayEarly, stampEarly, timeEarly)
  private val onlyRow: Vector[Cell] = Vector(dayOnly, stampOnly, timeOnly)
  private val nullRow: Vector[Cell] = Vector(Cell.Null, Cell.Null, Cell.Null)
  private val nullDate: Vector[Cell] = Vector(Cell.Null, stampTie, timeEarly)

  "ranking windows" should "number, rank, and dense-rank temporal keys" in {
    val sql =
      """select k,
        |  row_number() over (order by d) as rd,
        |  rank() over (order by d) as rk,
        |  dense_rank() over (order by d) as dk,
        |  row_number() over (order by ts) as rts,
        |  rank() over (order by ts) as rks,
        |  dense_rank() over (order by ts) as dks,
        |  row_number() over (order by t) as rt,
        |  rank() over (order by t) as rkt,
        |  dense_rank() over (order by t) as dkt
        |from marks
        |order by k""".stripMargin
    pinned(
      sql,
      List(
        rankRow(1, 2, 2, 2),
        rankRow(2, 3, 2, 2),
        rankRow(3, 1, 1, 1),
        rankRow(4, 4, 4, 3),
        rankRow(5, 5, 4, 3),
      ),
      "WideWindow",
    )
  }

  "a descending window" should "rank from the high key and keep nulls last" in {
    val sql =
      """select k,
        |  row_number() over (order by d desc) as rd,
        |  rank() over (order by d desc) as rk,
        |  dense_rank() over (order by d desc) as dk,
        |  row_number() over (order by ts desc) as rts,
        |  rank() over (order by ts desc) as rks,
        |  dense_rank() over (order by ts desc) as dks,
        |  row_number() over (order by t desc) as rt,
        |  rank() over (order by t desc) as rkt,
        |  dense_rank() over (order by t desc) as dkt
        |from marks
        |order by k""".stripMargin
    pinned(
      sql,
      List(
        rankRow(1, 1, 1, 1),
        rankRow(2, 2, 1, 1),
        rankRow(3, 3, 3, 2),
        rankRow(4, 4, 4, 3),
        rankRow(5, 5, 4, 3),
      ),
      "WideWindow",
    )
  }

  "a window over nulls" should "treat a null partition key as one group and order nulls last" in {
    val sql = "select k, d, row_number() over (order by d) as rn from marks"
    pinned(
      sql,
      List(
        Vector(Cell.Int32(3), dayEarly, Cell.Int64(1)),
        Vector(Cell.Int32(1), dayTie, Cell.Int64(2)),
        Vector(Cell.Int32(2), dayTie, Cell.Int64(3)),
        Vector(Cell.Int32(4), Cell.Null, Cell.Int64(4)),
        Vector(Cell.Int32(5), Cell.Null, Cell.Int64(5)),
      ),
      "WideWindow",
    )
  }

  "a partitioned window" should "restart numbering inside each temporal key" in {
    val sql =
      """select k,
        |  row_number() over (partition by d order by q) as rd,
        |  row_number() over (partition by ts order by q) as rts,
        |  row_number() over (partition by t order by q) as rt
        |from marks
        |order by k""".stripMargin
    pinned(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int64(2), Cell.Int64(2), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(1), Cell.Int64(1), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1), Cell.Int64(1), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(2), Cell.Int64(2), Cell.Int64(2)),
        Vector(Cell.Int32(5), Cell.Int64(1), Cell.Int64(1), Cell.Int64(1)),
      ),
      "WideWindow",
    )
  }

  "window aggregates" should "sum and count inside a temporal partition" in {
    val sql =
      """select k,
        |  sum(q) over (partition by d) as sd,
        |  count(d) over (partition by d) as cd,
        |  count(*) over (partition by d) as nd,
        |  sum(q) over (partition by ts) as sts,
        |  count(ts) over (partition by ts) as cts,
        |  sum(q) over (partition by t) as st,
        |  count(t) over (partition by t) as ct
        |from marks
        |order by k""".stripMargin
    pinned(
      sql,
      List(
        aggRow(1, 11, 2, 2),
        aggRow(2, 11, 2, 2),
        aggRow(3, 4, 1, 1),
        aggRow(4, 9, 0, 2),
        aggRow(5, 9, 0, 2),
      ),
      "WideWindow",
    )
  }

  "a min or max window" should "keep the temporal kind and skip nulls" in {
    val sql =
      """select k,
        |  min(ts) over (partition by d) as mts,
        |  max(t) over (partition by d) as mt,
        |  max(d) over (partition by ts) as md
        |from marks
        |order by k""".stripMargin
    pinned(
      sql,
      List(
        Vector(Cell.Int32(1), stampTie, timeTie, dayTie),
        Vector(Cell.Int32(2), stampTie, timeTie, dayTie),
        Vector(Cell.Int32(3), stampEarly, timeEarly, dayEarly),
        Vector(Cell.Int32(4), Cell.Null, Cell.Null, Cell.Null),
        Vector(Cell.Int32(5), Cell.Null, Cell.Null, Cell.Null),
      ),
      "WideWindow",
    )
  }

  "a sum of a temporal column" should "name the kind" in {
    refused(
      "select sum(d) over (partition by k) from marks",
      "sum of Date is not supported",
      tables,
    )
    refused(
      "select sum(ts) over (partition by k) from marks",
      "sum of Timestamp is not supported",
      tables,
    )
    refused(
      "select sum(t) over (partition by k) from marks",
      "sum of Time is not supported",
      tables,
    )
  }

  "union all" should "keep duplicate temporal rows, including nulls and pre-epoch values" in {
    val sql =
      """select d, ts, t from marks
        |union all
        |select d, ts, t from more
        |order by d, ts""".stripMargin
    pinned(
      sql,
      List(earlyRow, tied, tied, tied, onlyRow, nullDate, nullRow, nullRow, nullRow),
      "Union",
    )
  }

  "union" should "drop a repeated temporal row and keep one null row" in {
    val sql =
      """select d, ts, t from marks
        |union
        |select d, ts, t from more
        |order by t, d""".stripMargin
    pinned(sql, List(earlyRow, nullDate, tied, onlyRow, nullRow), "WideDistinct")
  }

  "intersect" should "keep temporal rows that appear on both sides, including nulls" in {
    val sql =
      """select d, ts, t from marks
        |intersect
        |select d, ts, t from more
        |order by d, ts""".stripMargin
    pinned(sql, List(tied, nullRow), "WideIntersect")
  }

  "except" should "drop temporal rows that appear on the right" in {
    val sql =
      """select d, ts, t from marks
        |except
        |select d, ts, t from more
        |order by d, ts""".stripMargin
    pinned(sql, List(earlyRow), "WideExcept")
  }

  "distinct" should "keep one copy of each temporal row and order by those columns" in {
    val sql = "select distinct d, ts, t from marks order by d, ts"
    pinned(sql, List(earlyRow, tied, nullRow), "WideDistinct")
  }

  "distinct over a union all" should "order the temporal column" in {
    val sql =
      """select distinct d from (
        |  select d from marks
        |  union all
        |  select d from more
        |) u
        |order by d""".stripMargin
    pinned(
      sql,
      List(Vector(dayEarly), Vector(dayTie), Vector(dayOnly), Vector(Cell.Null)),
      "WideDistinct",
    )
  }

  "a set operation whose kinds disagree" should "name the disagreement" in {
    refused(
      "select d from marks union all select ts from more",
      "union column kinds disagree",
      tables,
    )
    refused(
      "select d from marks intersect select t from more",
      "union column kinds disagree",
      tables,
    )
  }

  private def pinned(sql: String, expected: List[Vector[Cell]], shape: String): Unit =
    val (rows, lowered) = samePaths(sql, tables)
    rows shouldBe expected
    lowered should include(shape)

  /** One key plus the same row_number, rank, and dense_rank on date, timestamp, and time. */
  private def rankRow(k: Int, number: Long, rank: Long, dense: Long): Vector[Cell] =
    val n = Cell.Int64(number)
    val r = Cell.Int64(rank)
    val d = Cell.Int64(dense)
    Vector(Cell.Int32(k), n, r, d, n, r, d, n, r, d)

  /** One key plus the same sum, count(column), and count(*) on each temporal partition. */
  private def aggRow(k: Int, sum: Long, present: Long, rows: Long): Vector[Cell] =
    val total = Cell.Int64(sum)
    val counted = Cell.Int64(present)
    val stars = Cell.Int64(rows)
    Vector(Cell.Int32(k), total, counted, stars, total, counted, total, counted)
