package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnCompare, ColumnLiteral, CompareOp, WideInput}
import com.ewoodbury.scarlet.sql.Sql

/**
 * A numeric literal beside a Float32 column is `toFloat`, so the compare stays in Float32. `0.1`
 * matches a stored `0.1f`. `16777217` matches the stored `16777217.0f`. A NaN is equal to itself
 * and larger than every other number. A null stays null. Float64 and decimal literals stay on
 * their own kinds.
 */
class TestSqlFloat32Literal extends AnyFlatSpec with Matchers with SqlBatch:

  "a float32 literal" should "compare in float32" in {
    ids("select id from t where f = 0.1 order by id") shouldBe List(1)
    ids("select id from t where f = +0.1 order by id") shouldBe List(1)
    ids("select id from t where f = -1 order by id") shouldBe List(3)
    ids("select id from t where f = -1.0 order by id") shouldBe List(3)
    ids("select id from t where f > 0.1 order by id") shouldBe List(4, 5, 6, 7, 8)
    ids("select id from t where f < 2 order by id") shouldBe List(1, 2, 3, 4)
    ids("select id from t where f <= 0 order by id") shouldBe List(2, 3)
    ids("select id from t where f > 1 order by id") shouldBe List(4, 5, 6, 7, 8)
  }

  it should "match the float a large integer becomes" in {
    ids("select id from t where f = 16777217.0 order by id") shouldBe List(6)
    ids("select id from t where f >= 16777217.0 order by id") shouldBe List(6, 7, 8)
    ids("select id from t where f = 16777217 order by id") shouldBe List(6)
  }

  it should "accept between and in" in {
    ids("select id from t where f between 1 and 3 order by id") shouldBe List(4, 5)
    ids("select id from t where f between 1.5 and 2.5 order by id") shouldBe List(4, 5)
    ids("select id from t where f between -1 and 0 order by id") shouldBe List(2, 3)
    ids("select id from t where f in (1.5, 2.5) order by id") shouldBe List(4, 5)
    ids("select id from t where f in (1, 2) order by id") shouldBe List.empty[Int]
  }

  it should "put a NaN above every number and drop a null" in {
    ids("select id from t where f = 0.1 or f <> 0.1 order by id") shouldBe List(
      1, 2, 3, 4, 5, 6, 7, 8,
    )
    ids("select id from t where f > 0 order by id") shouldBe List(1, 4, 5, 6, 7, 8)
    ids("select id from t where f < 0 order by id") shouldBe List(3)
    ids("select id from t where f >= 0 order by id") shouldBe List(1, 2, 4, 5, 6, 7, 8)
    ids("select id from t where f is null order by id") shouldBe List(9)
    val eq = ColumnCompare(CompareOp.Eq, ColumnLiteral.Float32(0.1f))
    eq.keep(Cell.Float32(Float.NaN)) shouldBe false
    eq.keep(Cell.Null) shouldBe false
    val ne = ColumnCompare(CompareOp.Ne, ColumnLiteral.Float32(0.1f))
    ne.keep(Cell.Float32(Float.NaN)) shouldBe true
    ne.keep(Cell.Float32(1.0f)) shouldBe true
    val nan = ColumnCompare(CompareOp.Ne, ColumnLiteral.Float32(Float.NaN))
    nan.keep(Cell.Float32(1.0f)) shouldBe true
    nan.keep(Cell.Float32(Float.NaN)) shouldBe false
  }

  it should "keep the absence compare and refuse a non-numeric literal" in {
    val absent = ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false))
    absent.allows(ColumnKind.Float32) shouldBe true
    absent.keepsAbsent(ColumnKind.Float32) shouldBe true
    ColumnCompare(CompareOp.Like, ColumnLiteral.Float32(1.0f)).allows(ColumnKind.Float32) shouldBe
      false
    ColumnCompare(CompareOp.Eq, ColumnLiteral.Float64(0.1)).allows(ColumnKind.Float32) shouldBe
      false
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select id from t where f = 'no'", floats())
    }
    failed.getMessage.nonEmpty shouldBe true
  }

  "a float64 literal" should "stay a double compare" in {
    val table = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2)),
          WideInput.doubles("d", Array(0.1, 0.2)),
        ),
        2,
      ),
    )
    val (equal, equalRows, equalShape) = both("select id from t where d = 0.1 order by id", table)
    equalShape should not be "none"
    equal.map(_.cells) shouldBe equalRows.map(_.cells)
    equal.map(_.cells) shouldBe List(Vector(Cell.Int32(1)))
    val (above, aboveRows, aboveShape) = both("select id from t where d > 0.1 order by id", table)
    aboveShape should not be "none"
    above.map(_.cells) shouldBe aboveRows.map(_.cells)
    above.map(_.cells) shouldBe List(Vector(Cell.Int32(2)))
  }

  "a decimal literal" should "stay a scaled compare" in {
    val table = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2)),
          WideInput.decimals("price", 4, 3, Array(60L, 61L)),
        ),
        2,
      ),
    )
    val (rows, plain, shape) = both("select id from t where price = 0.060 order by id", table)
    shape should not be "none"
    rows.map(_.cells) shouldBe plain.map(_.cells)
    rows.map(_.cells) shouldBe List(Vector(Cell.Int32(1)))
  }

  private def ids(sql: String): List[Int] =
    val (columnar, plain, shape) = both(sql, floats())
    shape should not be "none"
    val cells = columnar.map(_.cells)
    cells shouldBe plain.map(_.cells)
    cells.map {
      case Vector(Cell.Int32(id)) => id
      case other => fail(s"expected an id, got $other")
    }

  private def floats(): Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9)),
          WideInput.nullableFloats(
            "f",
            Array(0.1f, 0.0f, -1.0f, 1.5f, 2.5f, 16777217.0f, 16777218.0f, Float.NaN, 0.0f),
            Array(true, true, true, true, true, true, true, true, false),
          ),
        ),
        2,
      ),
    )
