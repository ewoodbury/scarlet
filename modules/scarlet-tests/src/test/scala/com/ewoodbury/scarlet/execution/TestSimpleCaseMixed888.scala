package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 888: simple `CASE x WHEN v ...` where the switch and the WHEN values mix int, long,
 * decimal, double, or text kinds. The switch/WHEN comparison goes through the same equality as a
 * searched `CASE WHEN x = v`, so the widening follows DuckDB: an int switch matches a long or
 * double WHEN, a decimal switch matches an int or decimal WHEN, and a null switch or null WHEN
 * matches nothing. Every query runs through [[SqlQueryCheck.agreePaths]] (all paths plus the
 * DuckDB oracle), including nulls.
 */
final class TestSimpleCaseMixed888 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "an int switch with a long WHEN" should "match the long value" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("one")),
      Vector(Cell.Int32(2), Cell.Utf8("two")),
      Vector(Cell.Int32(3), Cell.Utf8("other")),
      Vector(Cell.Null, Cell.Utf8("other")),
    )
    val _ = agreePaths(
      "select i, case i when 1 then 'one' when 2::bigint then 'two' else 'other' end from t order by i nulls last",
      expected,
      tables,
    )
  }

  "a long switch with int WHEN values" should "match the int values" in {
    val expected = List(
      Vector(Cell.Int64(1L), Cell.Utf8("one")),
      Vector(Cell.Int64(2L), Cell.Utf8("two")),
      Vector(Cell.Int64(3L), Cell.Utf8("other")),
      Vector(Cell.Null, Cell.Utf8("other")),
    )
    val _ = agreePaths(
      "select j, case j when 1 then 'one' when 2 then 'two' else 'other' end from t order by j nulls last",
      expected,
      tables,
    )
  }

  "a decimal switch with int and decimal WHEN values" should "match both" in {
    val expected = List(
      Vector(Cell.Decimal(10, 2, 150L), Cell.Utf8("other")),
      Vector(Cell.Decimal(10, 2, 250L), Cell.Utf8("two")),
      Vector(Cell.Decimal(10, 2, 300L), Cell.Utf8("three")),
      Vector(Cell.Null, Cell.Utf8("other")),
    )
    val _ = agreePaths(
      "select d, case d when 1 then 'one' when 2.5 then 'two' when 3 then 'three' else 'other' end from t order by d nulls last",
      expected,
      tables,
    )
  }

  "an int switch with double WHEN values" should "match the whole doubles" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("one")),
      Vector(Cell.Int32(2), Cell.Utf8("two")),
      Vector(Cell.Int32(3), Cell.Utf8("other")),
      Vector(Cell.Null, Cell.Utf8("other")),
    )
    val _ = agreePaths(
      "select i, case i when 1.0 then 'one' when 2.0::double then 'two' else 'other' end from t order by i nulls last",
      expected,
      tables,
    )
  }

  "a double switch with int and double WHEN values" should "match both" in {
    val expected = List(
      Vector(Cell.Float64(1.0), Cell.Utf8("one")),
      Vector(Cell.Float64(2.0), Cell.Utf8("two")),
      Vector(Cell.Float64(3.0), Cell.Utf8("other")),
      Vector(Cell.Null, Cell.Utf8("other")),
    )
    val _ = agreePaths(
      "select f, case f when 1 then 'one' when 2.0 then 'two' else 'other' end from t order by f nulls last",
      expected,
      tables,
    )
  }

  "a text switch with text WHEN values" should "match the text values" in {
    val expected = List(
      Vector(Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Utf8("b"), Cell.Int32(2)),
      Vector(Cell.Utf8("c"), Cell.Int32(0)),
      Vector(Cell.Null, Cell.Int32(0)),
    )
    val _ = agreePaths(
      "select s, case s when 'a' then 1 when 'b' then 2 else 0 end from t order by s nulls last",
      expected,
      tables,
    )
  }

  "a boolean switch with boolean WHEN values" should "match both" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("yes")),
      Vector(Cell.Int32(2), Cell.Utf8("no")),
      Vector(Cell.Int32(3), Cell.Utf8("yes")),
      Vector(Cell.Null, Cell.Utf8("other")),
    )
    val _ = agreePaths(
      "select i, case b when true then 'yes' when false then 'no' else 'other' end from t order by i",
      expected,
      tables,
    )
  }

  "a simple case without ELSE" should "yield null for a null switch and a non-match" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("one")),
      Vector(Cell.Int32(2), Cell.Utf8("two")),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Null, Cell.Null),
    )
    val _ = agreePaths(
      "select i, case i when 1 then 'one' when 2 then 'two' end from t order by i nulls last",
      expected,
      tables,
    )
  }

  "a null WHEN value" should "match nothing, including a null switch" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("one")),
      Vector(Cell.Int32(2), Cell.Utf8("other")),
      Vector(Cell.Int32(3), Cell.Utf8("other")),
      Vector(Cell.Null, Cell.Utf8("other")),
    )
    val _ = agreePaths(
      "select i, case i when null then 'null' when 1 then 'one' else 'other' end from t order by i nulls last",
      expected,
      tables,
    )
  }

  "an int switch with a fractional decimal WHEN" should "match no row" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("other")),
      Vector(Cell.Int32(2), Cell.Utf8("other")),
      Vector(Cell.Int32(3), Cell.Utf8("other")),
      Vector(Cell.Null, Cell.Utf8("other")),
    )
    val _ = agreePaths(
      "select i, case i when 1.5 then 'one' else 'other' end from t order by i nulls last",
      expected,
      tables,
    )
  }

  "a simple case with mixed long, decimal, and int arms" should "widen to decimal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 1, 10L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 1, 205L)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 1, 0L)),
      Vector(Cell.Null, Cell.Decimal(18, 1, 0L)),
    )
    val _ = agreePaths(
      "select i, case i when 1 then j when 2 then 20.5 else 0 end from t order by i nulls last",
      expected,
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("i", Array(1, 2, 3, 0), Array(true, true, true, false)),
          WideInput.nullableLongs("j", Array(1L, 2L, 3L, 0L), Array(true, true, true, false)),
          WideInput.nullableDecimals(
            "d",
            10,
            2,
            Array(150L, 250L, 300L, 0L),
            Array(true, true, true, false),
          ),
          WideInput.nullableStrings(
            "s",
            Array("a", "b", "c", "x"),
            Array(true, true, true, false),
          ),
          WideInput
            .nullableDoubles("f", Array(1.0, 2.0, 3.0, 0.0), Array(true, true, true, false)),
          WideInput.nullableBools(
            "b",
            Array(true, false, true, true),
            Array(true, true, true, false),
          ),
        ),
        1,
      ),
    )
