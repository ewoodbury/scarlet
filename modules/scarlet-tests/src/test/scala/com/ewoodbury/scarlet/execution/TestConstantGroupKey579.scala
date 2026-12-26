package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/** Constant `GROUP BY` keys are dropped from the grouping and re-attached as literals. */
class TestConstantGroupKey579 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "hits" -> DatasetPlans.ofColumns(
      Vector(WideInput.strings("URL", Array("b", "a", "a", "c"))),
      1,
    ),
  )

  "a constant key first" should "match the query without it" in {
    val withConstant = samePaths(
      "select 1, URL, count(*) as c from hits group by 1, URL order by URL",
      tables,
    )._1
    val without = samePaths(
      "select URL, count(*) as c from hits group by URL order by URL",
      tables,
    )._1
    withConstant.map(_.drop(1)) shouldBe without
    withConstant shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(2L)),
      Vector(Cell.Int32(1), Cell.Utf8("b"), Cell.Int64(1L)),
      Vector(Cell.Int32(1), Cell.Utf8("c"), Cell.Int64(1L)),
    )
  }

  it should "drop a constant key in the middle and last" in {
    samePaths(
      "select URL, 42, count(*) as c from hits group by URL, 2 order by URL",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Utf8("a"), Cell.Int32(42), Cell.Int64(2L)),
      Vector(Cell.Utf8("b"), Cell.Int32(42), Cell.Int64(1L)),
      Vector(Cell.Utf8("c"), Cell.Int32(42), Cell.Int64(1L)),
    )
    samePaths(
      "select URL, count(*) as c, 7 from hits group by URL, 3 order by URL",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Utf8("a"), Cell.Int64(2L), Cell.Int32(7)),
      Vector(Cell.Utf8("b"), Cell.Int64(1L), Cell.Int32(7)),
      Vector(Cell.Utf8("c"), Cell.Int64(1L), Cell.Int32(7)),
    )
  }

  it should "keep an alias of the constant" in {
    samePaths(
      "select 1 as one, URL, count(*) as c from hits group by 1, URL order by URL",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(2L)),
      Vector(Cell.Int32(1), Cell.Utf8("b"), Cell.Int64(1L)),
      Vector(Cell.Int32(1), Cell.Utf8("c"), Cell.Int64(1L)),
    )
  }

  it should "leave a decimal constant refused, as key binding already refuses it" in {
    val _ = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select 1.5, URL, count(*) as c from hits group by 1, URL order by URL",
        tables,
      )
    }
  }

  "a constant-only group" should "return one row on non-empty input" in {
    samePaths("select 1, count(*) as c from hits group by 1", tables)._1 shouldBe
      List(Vector(Cell.Int32(1), Cell.Int64(4L)))
    samePaths("select 1, 2, count(*) as c from hits group by 1, 2", tables)._1 shouldBe
      List(Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int64(4L)))
  }

  it should "return no rows on empty input" in {
    samePaths(
      "select 1, count(*) as c from hits where URL = 'zzz' group by 1",
      tables,
    )._1 shouldBe List.empty[Vector[Cell]]
  }

  "HAVING and ORDER BY" should "still resolve with a constant key" in {
    samePaths(
      "select 1, URL, count(*) as c from hits group by 1, URL having count(*) > 1 order by URL",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(2L)))
    samePaths(
      "select 1, URL, count(*) as c from hits group by 1, URL order by c desc limit 1",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(2L)))
  }

  "a null-literal key" should "stay refused" in {
    val _ = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select NULL, URL, count(*) as c from hits group by NULL, URL", tables)
    }
  }
