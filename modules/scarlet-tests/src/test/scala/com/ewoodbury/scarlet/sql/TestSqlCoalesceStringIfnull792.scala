package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 792: `COALESCE` binds a string-literal argument as text beside a string column, and
 * `IFNULL(a, b)` lowers as `COALESCE(a, b)`, matching DuckDB. A string literal beside a non-string
 * argument stays refused. Table `w`: k 1..4; `i` is 10, null, 30, null; `s` is "a", "b", null,
 * null.
 */
class TestSqlCoalesceStringIfnull792 extends AnyFlatSpec with Matchers:

  private val w: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2, 3, 4)),
      WideInput.nullableInts("i", Array(10, 0, 30, 0), Array(true, false, true, false)),
      WideInput.nullableStrings("s", Array("a", "b", "", ""), Array(true, true, false, false)),
    ),
    1,
  )

  private def collect(sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("w" -> w)) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  private def texts(sql: String): List[String] =
    collect(s"select k, $sql from w order by k").map {
      case Vector(_, Cell.Utf8(value)) => value
      case Vector(_, Cell.Null) => "<null>"
      case other => fail(s"expected text or null, got $other")
    }

  "coalesce with a string literal" should "fall back where the column is null" in {
    texts("coalesce(s, 'none')") shouldBe List("a", "b", "none", "none")
    texts("coalesce('none', s)") shouldBe List("none", "none", "none", "none")
    texts("coalesce(null, s, 'zz')") shouldBe List("a", "b", "zz", "zz")
    texts("coalesce(s, 'a', 'b')") shouldBe List("a", "b", "a", "a")
    texts("coalesce(s, s)") shouldBe List("a", "b", "<null>", "<null>")
    texts("coalesce(s, '2024-01-01')") shouldBe List("a", "b", "2024-01-01", "2024-01-01")
  }

  "coalesce with an int column" should "keep today's behavior" in {
    collect("select k, coalesce(i, 0) from w order by k") shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(3), Cell.Int32(30)),
      Vector(Cell.Int32(4), Cell.Int32(0)),
    )
  }

  "ifnull" should "lower as coalesce, including string literals" in {
    collect("select k, ifnull(i, 0) from w order by k") shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(3), Cell.Int32(30)),
      Vector(Cell.Int32(4), Cell.Int32(0)),
    )
    texts("ifnull(s, 'none')") shouldBe List("a", "b", "none", "none")
    texts("ifnull(null, s)") shouldBe List("a", "b", "<null>", "<null>")
    texts("ifnull(s, null)") shouldBe List("a", "b", "<null>", "<null>")
  }

  "coalesce and ifnull in WHERE" should "bind through the same function path" in {
    collect("select k from w where coalesce(i, 0) > 15 order by k") shouldBe List(
      Vector(Cell.Int32(3)),
    )
    collect("select k from w where ifnull(i, 0) > 15 order by k") shouldBe List(
      Vector(Cell.Int32(3)),
    )
  }

  "coalesce" should "still refuse a string literal beside a non-string argument" in {
    val thrown = intercept[ScarletUnsupportedFailure] {
      collect("select k, coalesce(i, 'none') from w order by k")
    }
    thrown.getMessage should include("that function is not supported: \"coalesce(i, 'none')\"")
    thrown.getMessage should include("(line 1, column")
  }

  "ifnull" should "refuse wrong arity" in {
    val thrown = intercept[ScarletUnsupportedFailure] {
      collect("select k, ifnull(i, 0, 1) from w order by k")
    }
    thrown.getMessage should include("that function is not supported: \"ifnull(i, 0, 1)\"")
    thrown.getMessage should include("(line 1, column")
  }
