package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment W1624b, from `join/test_complex_range_join.test` record 9.
 *
 * Record 9 is `SELECT * FROM limits_nulls`. That table is `CASE WHEN z % 9 = 0 THEN NULL ELSE z
 * END` over `limits`. The sweep's `{NULL, 151, 168}` prefix is the copied column with nulls packed
 * to the front. These checks build the rows in order and compare with DuckDB. The inequality join
 * beside that select is the range join the file is named for.
 */
final class TestRangeJoinW1624b extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val on: Array[Boolean] = Array(true, true, true, true, true, true, true, true, true)

  private val limits: Map[String, Dataset[Row]] =
    Map(
      "limits" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("z", Array(117, 134, 151, 168, 185, 102, 119, 136, 153))),
      ),
    )

  private val joined: Map[String, Dataset[Row]] =
    val i = Array(1, 2, 3, 4, 5, 6, 7, 8, 9)
    def c(shift: Int): Array[Int] = i.map(n => 10 * (n + shift))
    val c3 = c(3)
    val c8 = c(8)
    val c3Present = on.clone()
    val c8Present = on.clone()
    c3Present(6) = false
    c8Present(4) = false
    val z = Array(0, 134, 151, 168, 185, 102, 119, 136, 0)
    val zPresent = Array(false, true, true, true, true, true, true, true, false)
    Map(
      "wide_nulls" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("i", i),
          WideInput.ints("c0", c(0)),
          WideInput.ints("c1", c(1)),
          WideInput.ints("c2", c(2)),
          WideInput.nullableInts("c3", c3, c3Present),
          WideInput.ints("c4", c(4)),
          WideInput.ints("c5", c(5)),
          WideInput.ints("c6", c(6)),
          WideInput.ints("c7", c(7)),
          WideInput.nullableInts("c8", c8, c8Present),
          WideInput.ints("c9", c(9)),
        ),
      ),
      "limits_nulls" -> DatasetPlans.ofColumns(
        Vector(WideInput.nullableInts("z", z, zPresent)),
      ),
    )

  "join/test_complex_range_join.test" should "null a limit when z % 9 = 0" in {
    val _ = duckPaths(
      "select case when z % 9 = 0 then null else z end as z from limits",
      limits,
    )
  }

  it should "keep the inequality join partners DuckDB keeps" in {
    val _ = duckPaths(
      """select i, z
        |from wide_nulls, limits_nulls
        |where c0 < z and c1 < z and c2 < z and c3 < z and c4 < z
        |  and c5 < z and c6 < z and c7 < z and c8 < z and c9 < z
        |order by 1, 2""".stripMargin,
      joined,
    )
  }
