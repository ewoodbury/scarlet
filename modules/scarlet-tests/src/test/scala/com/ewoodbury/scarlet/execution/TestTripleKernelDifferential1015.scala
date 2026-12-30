package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * DuckDB differential for the int-triple join kernels consolidated in 1015 (`PairKernel` and
 * `TripleToIntLong` share one `tripleColumns`, presence check, and `int32At`). Joins over int keys
 * with duplicate and null keys, aggregated over the joined rows, agree on the optimize on/off and
 * row paths and against DuckDB.
 */
class TestTripleKernelDifferential1015 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def expect(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, Dataset[Row]],
  ): Unit =
    val (columnar, _) = duckPaths(sql, input)
    columnar shouldBe expected

  private val tables: Map[String, Dataset[Row]] = Map(
    "probe" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 2, 3, 4)),
        WideInput.ints("v", Array(10, 20, 30, 40, 50)),
      ),
      1,
    ),
    "build" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 2, 4, 5)),
        WideInput.ints("w", Array(100, 200, 300, 400, 500)),
      ),
      1,
    ),
    "sparse" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 2, 3, 4), Array(true, false, true, true)),
        WideInput.nullableInts("v", Array(10, 20, 30, 40), Array(true, true, false, true)),
      ),
      1,
    ),
  )

  "a join with duplicate keys" should "fan out and aggregate over the joined rows" in {
    expect(
      "select l.k, count(*), sum(l.v), sum(r.w) from probe l join build r on r.k = l.k " +
        "group by l.k order by l.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1), Cell.Int64(10), Cell.Int64(100)),
        Vector(Cell.Int32(2), Cell.Int64(4), Cell.Int64(100), Cell.Int64(1000)),
        Vector(Cell.Int32(4), Cell.Int64(1), Cell.Int64(50), Cell.Int64(400)),
      ),
      tables,
    )
  }

  "a join with null keys and values" should "drop null keys and keep null values" in {
    expect(
      "select n.k, l.v, n.v from sparse n join probe l on l.k = n.k order by n.k, l.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(40), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(50), Cell.Int32(40)),
      ),
      tables,
    )
  }

  "a join filtered to nothing" should "return no rows" in {
    expect(
      "select l.k, l.v, r.w from probe l join build r on r.k = l.k where l.v > 1000 order by 1, 2, 3",
      List.empty,
      tables,
    )
  }

  "a filtered join" should "keep only the joined rows passing the filter" in {
    expect(
      "select l.k, l.v, r.w from probe l join build r on r.k = l.k where l.v > 15 and r.w < 400 " +
        "order by l.k, l.v, r.w",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(300)),
        Vector(Cell.Int32(2), Cell.Int32(30), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(30), Cell.Int32(300)),
      ),
      tables,
    )
  }
