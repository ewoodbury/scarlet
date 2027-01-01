package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/** A comma join uses one where-clause equality and drops that right key. */
class TestSqlComma extends AnyFlatSpec with SqlBatch with SqlQueryCheck with SqlFixtureCells:

  "a comma join" should "keep the European parts" in {
    run(
      """select part.partkey from part, region
        |where region.regionkey = part.regionkey
        |and region.name = 'EU'
        |order by part.partkey""".stripMargin,
    ) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
  }

  "three comma tables" should "follow both equalities" in {
    run(
      """select part.partkey, partsupp.cost
        |from part, partsupp, region
        |where part.partkey = partsupp.partkey
        |and region.name = 'EU'
        |and partsupp.regionkey = region.regionkey
        |order by part.partkey, partsupp.cost""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(7)),
    )
  }

  "a later comma table" should "join before an unconnected neighbor" in {
    run(
      """select part.partkey, partsupp.cost
        |from part, region, partsupp
        |where part.partkey = partsupp.partkey
        |and region.name = 'EU'
        |and partsupp.regionkey = region.regionkey
        |order by part.partkey, partsupp.cost""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(7)),
    )
  }

  "an explicit join" should "keep its on clause" in {
    run(
      """select part.partkey from part
        |join region on part.regionkey = region.regionkey
        |where region.name = 'EU'
        |order by part.partkey""".stripMargin,
    ) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
  }

  "a comma join without an equality" should "pair every row" in {
    duckPaths(
      "select part.partkey from part, region where region.name = 'EU' order by part.partkey",
      tables,
    )
  }

  /** Columnar and row. The statement's order is the assertion. */
  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "part" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("partkey", Array(1, 2, 3)),
          WideInput.ints("regionkey", Array(1, 1, 2)),
        ),
        1,
      ),
      "partsupp" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("partkey", Array(1, 1, 2, 3)),
          WideInput.ints("cost", Array(4, 9, 7, 5)),
          WideInput.ints("regionkey", Array(1, 2, 1, 2)),
        ),
        1,
      ),
      "region" -> SqlTables.region,
    )
