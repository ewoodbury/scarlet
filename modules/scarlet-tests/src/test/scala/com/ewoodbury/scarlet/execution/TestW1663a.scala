package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Row

/**
 * W1663a from the 1663 conformance run: a star over a join whose right key has a colliding name
 * must keep both columns, as DuckDB does; it must not drop one silently.
 */
class TestW1663a extends AnyFlatSpec with SqlQueryCheck:

  private val integers: Dataset[Row] = Dataset.fromColumns(
    Vector(
      Column.nullableInt32("i", Array(1, 2, 3, 0), Array(true, true, true, false)),
    ),
  )
  private val input: Map[String, Dataset[Row]] = Map("integers" -> integers)

  "a star over a join on equal aggregate names" should "keep both columns like DuckDB" in {
    val sql =
      "SELECT * FROM (SELECT SUM(i) AS x FROM integers) a, " +
        "(SELECT SUM(i) AS x FROM integers) b WHERE a.x = b.x"
    val (rows, _) = duckPaths(sql, input)
    rows.size shouldBe 1
    rows.headOption.map(_.size) shouldBe Some(2)
    rows.headOption.foreach(row => row.lift(0) shouldBe row.lift(1))
  }
