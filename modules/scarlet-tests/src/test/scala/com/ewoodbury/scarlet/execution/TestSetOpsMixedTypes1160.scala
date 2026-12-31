package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1160: set operations over mixed numeric types and NULLs. Int beside long becomes
 * Int64; any float beside an int, long, decimal, or the other float kind becomes Float64 (the
 * `SqlUnion` widening added for this assignment). Int beside a decimal keeps the pre-existing
 * decimal widening, pinned Scarlet-side because the DuckDB harness strips trailing zeros from
 * decimals, which changes their reported kind and value.
 */
final class TestSetOpsMixedTypes1160 extends AnyFlatSpec with SqlQueryCheck:

  private val a: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("v", Array(10, 20, 30, 0), Array(true, true, true, false)),
      WideInput.nullableStrings("s", Array("x", "y", "x", ""), Array(true, true, true, false)),
    ),
    1,
  )
  private val b: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.longs("v", Array(20L, 30L, 40L, 20L)),
      WideInput.nullableStrings("s", Array("y", "z", "", "y"), Array(true, true, false, true)),
    ),
    1,
  )
  private val c: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableDoubles("v", Array(20.0, 30.5, 0.0), Array(true, true, false)),
      WideInput.nullableStrings("s", Array("y", "x", "q"), Array(true, true, true)),
    ),
    1,
  )
  private val d: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableDecimals("v", 9, 2, Array(2000L, 3050L, 0L), Array(true, true, false)),
      WideInput.nullableStrings("s", Array("y", "x", "q"), Array(true, true, true)),
    ),
    1,
  )
  private val input: Map[String, Dataset[Row]] = Map("a" -> a, "b" -> b, "c" -> c, "d" -> d)

  "UNION and UNION ALL over int and long" should "agree with DuckDB" in {
    agreePaths(
      "select v, s from a union select v, s from b order by 1, 2",
      List(
        Vector(Cell.Int64(10L), Cell.Utf8("x")),
        Vector(Cell.Int64(20L), Cell.Utf8("y")),
        Vector(Cell.Int64(30L), Cell.Utf8("x")),
        Vector(Cell.Int64(30L), Cell.Utf8("z")),
        Vector(Cell.Int64(40L), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select v, s from a union all select v, s from b order by 1, 2",
      List(
        Vector(Cell.Int64(10L), Cell.Utf8("x")),
        Vector(Cell.Int64(20L), Cell.Utf8("y")),
        Vector(Cell.Int64(20L), Cell.Utf8("y")),
        Vector(Cell.Int64(20L), Cell.Utf8("y")),
        Vector(Cell.Int64(30L), Cell.Utf8("x")),
        Vector(Cell.Int64(30L), Cell.Utf8("z")),
        Vector(Cell.Int64(40L), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select v from a union select v from b order by 1",
      List(
        Vector(Cell.Int64(10L)),
        Vector(Cell.Int64(20L)),
        Vector(Cell.Int64(30L)),
        Vector(Cell.Int64(40L)),
        Vector(Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select v from a union all select v from b order by 1",
      List(
        Vector(Cell.Int64(10L)),
        Vector(Cell.Int64(20L)),
        Vector(Cell.Int64(20L)),
        Vector(Cell.Int64(20L)),
        Vector(Cell.Int64(30L)),
        Vector(Cell.Int64(30L)),
        Vector(Cell.Int64(40L)),
        Vector(Cell.Null),
      ),
      input,
    )
  }

  it should "agree on INTERSECT and EXCEPT over int and long" in {
    agreePaths(
      "select v, s from a intersect select v, s from b order by 1, 2",
      List(Vector(Cell.Int64(20L), Cell.Utf8("y"))),
      input,
    )
    agreePaths(
      "select v, s from a except select v, s from b order by 1, 2",
      List(
        Vector(Cell.Int64(10L), Cell.Utf8("x")),
        Vector(Cell.Int64(30L), Cell.Utf8("x")),
        Vector(Cell.Null, Cell.Null),
      ),
      input,
    )
  }

  it should "agree when a float arm widens int, long, or decimal to Float64" in {
    agreePaths(
      "select v from a union select v from c order by 1",
      List(
        Vector(Cell.Float64(10.0)),
        Vector(Cell.Float64(20.0)),
        Vector(Cell.Float64(30.0)),
        Vector(Cell.Float64(30.5)),
        Vector(Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select v from b union select v from c order by 1",
      List(
        Vector(Cell.Float64(20.0)),
        Vector(Cell.Float64(30.0)),
        Vector(Cell.Float64(30.5)),
        Vector(Cell.Float64(40.0)),
        Vector(Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select v from c union select v from d order by 1",
      List(Vector(Cell.Float64(20.0)), Vector(Cell.Float64(30.5)), Vector(Cell.Null)),
      input,
    )
    agreePaths(
      "select v from c intersect select v from d order by 1",
      List(Vector(Cell.Float64(20.0)), Vector(Cell.Float64(30.5)), Vector(Cell.Null)),
      input,
    )
    agreePaths(
      "select v from a except select v from c order by 1",
      List(Vector(Cell.Float64(10.0)), Vector(Cell.Float64(30.0))),
      input,
    )
    agreePaths(
      "select v, s from c union select v, s from d order by 1, 2",
      List(
        Vector(Cell.Float64(20.0), Cell.Utf8("y")),
        Vector(Cell.Float64(30.5), Cell.Utf8("x")),
        Vector(Cell.Null, Cell.Utf8("q")),
      ),
      input,
    )
  }

  it should "keep the decimal widening for int beside a decimal" in {
    samePaths("select v from a union select v from d order by 1", input)._1 shouldBe List(
      Vector(Cell.Decimal(12, 2, 1000L)),
      Vector(Cell.Decimal(12, 2, 2000L)),
      Vector(Cell.Decimal(12, 2, 3000L)),
      Vector(Cell.Decimal(12, 2, 3050L)),
      Vector(Cell.Null),
    )
    samePaths("select v from b union select v from d order by 1", input)._1 shouldBe List(
      Vector(Cell.Decimal(18, 2, 2000L)),
      Vector(Cell.Decimal(18, 2, 3000L)),
      Vector(Cell.Decimal(18, 2, 3050L)),
      Vector(Cell.Decimal(18, 2, 4000L)),
      Vector(Cell.Null),
    )
  }

  it should "agree on set operations inside a derived table" in {
    agreePaths(
      "select * from (select v, s from a union select v, s from b) as u order by 1, 2",
      List(
        Vector(Cell.Int64(10L), Cell.Utf8("x")),
        Vector(Cell.Int64(20L), Cell.Utf8("y")),
        Vector(Cell.Int64(30L), Cell.Utf8("x")),
        Vector(Cell.Int64(30L), Cell.Utf8("z")),
        Vector(Cell.Int64(40L), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      input,
    )
    Sql.run("select count(*) from (select v, s from a union select v, s from b) as u", input) match
      case QueryResult.Value(Some(6L), _) => ()
      case other => fail(s"expected count 6, got $other")
    agreePaths(
      "select s, count(*) as n from (select v, s from a union select v, s from b) as u group by s order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(2L)),
        Vector(Cell.Utf8("y"), Cell.Int64(1L)),
        Vector(Cell.Utf8("z"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(2L)),
      ),
      input,
    )
  }
