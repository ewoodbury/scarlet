package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1222: TPC-DS q04, q11 and q74 failed with an internal error at scale 0.1. The query
 * text and Parquet data are not in this repo, so the failing shapes were reduced from the
 * documented pattern (a CTE referenced several times, joined to itself). No reduction produced an
 * internal error: every form below either agrees with DuckDB or refuses by name. The likely
 * trigger is scale- or data-dependent (the coverage report's other internal errors involve Parquet
 * inputs and more than 1,024 rows), so this suite pins the reduced shapes instead of inventing a
 * fix.
 */
final class TestTpcdsInternalErrors1222 extends AnyFlatSpec with SqlQueryCheck:

  private val s: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
      WideInput.ints("yr", Array(2000, 2000, 2001, 2001, 2002, 2002)),
      WideInput.ints("v", Array(10, 20, 30, 40, 50, 60)),
    ),
    1,
  )
  private val d: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("yr", Array(2000, 2001, 2002)),
      WideInput.ints("label", Array(1, 2, 3)),
    ),
    1,
  )
  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(200000)(i => i)),
      WideInput.ints("yr", Array.tabulate(200000)(i => 2000 + (i % 3))),
      WideInput.ints("v", Array.tabulate(200000)(i => i % 11)),
    ),
    1,
  )
  private val input: Map[String, Dataset[Row]] = Map("s" -> s, "d" -> d, "big" -> big)

  private val ids: List[Vector[Cell]] = List(
    Vector(Cell.Int32(1), Cell.Int32(10)),
    Vector(Cell.Int32(2), Cell.Int32(20)),
    Vector(Cell.Int32(3), Cell.Int32(30)),
    Vector(Cell.Int32(4), Cell.Int32(40)),
    Vector(Cell.Int32(5), Cell.Int32(50)),
    Vector(Cell.Int32(6), Cell.Int32(60)),
  )

  "a CTE referenced twice" should "agree with DuckDB" in {
    agreePaths(
      "with cte as (select id, yr, v from s) select a.id, b.v from cte a join cte b on a.id = b.id order by 1",
      ids,
      input,
    )
    agreePaths(
      "with cte as (select id, yr, v from s) select a.id, b.v from cte a, cte b where a.id = b.id order by 1",
      ids,
      input,
    )
    agreePaths(
      "with cte as (select s.id, s.yr, s.v from s, d where d.yr = s.yr) select a.id, b.v from cte a join cte b on a.id = b.id order by 1",
      ids,
      input,
    )
    agreePaths(
      "with cte as (select yr, count(*) as n from s group by yr) select a.yr, b.n from cte a join cte b on a.yr = b.yr order by 1",
      List(
        Vector(Cell.Int32(2000), Cell.Int64(2L)),
        Vector(Cell.Int32(2001), Cell.Int64(2L)),
        Vector(Cell.Int32(2002), Cell.Int64(2L)),
      ),
      input,
    )
    agreePaths(
      "with cte as (select d.yr as yr, s.v as v from s join d on d.yr = s.yr) select a.yr, sum(b.v), avg(b.v) from cte a, cte b where a.yr = b.yr group by a.yr order by 1",
      List(
        Vector(Cell.Int32(2000), Cell.Int64(60L), Cell.Float64(15.0)),
        Vector(Cell.Int32(2001), Cell.Int64(140L), Cell.Float64(35.0)),
        Vector(Cell.Int32(2002), Cell.Int64(220L), Cell.Float64(55.0)),
      ),
      input,
    )
  }

  it should "agree with DuckDB over 131,072 rows" in {
    agreePaths(
      "with cte as (select id, yr, v from big) select a.yr, sum(b.v) from cte a join cte b on a.id = b.id group by a.yr order by 1",
      List(
        Vector(Cell.Int32(2000), Cell.Int64(333330L)),
        Vector(Cell.Int32(2001), Cell.Int64(333337L)),
        Vector(Cell.Int32(2002), Cell.Int64(333324L)),
      ),
      input,
    )
  }

  "a CTE self-join with an offset key" should "refuse by name" in {
    refused(
      "with cte as (select yr, sum(v) as tot from s group by yr) select a.yr, b.tot from cte a join cte b on b.yr = a.yr + 1 order by 1",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "with cte as (select d.yr as yr, s.v as v from s join d on d.yr = s.yr) select a.yr, b.v from cte a, cte b where b.yr = a.yr + 1 order by 1",
      "JOIN is not supported",
      input,
    )
  }
