package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ColumnLiteral, CompareOp, WideColumns, WideInput}
import com.ewoodbury.scarlet.support.Check

/** All-present and sparse paths of the `WideExpr` validity-word loops (581). */
class TestWideExprFastPath581 extends AnyFlatSpec with Matchers:

  "cast to UTF-8" should "fill present rows and keep nulls null" in {
    val rows = computed(
      WideColumns(
        Vector(WideInput.nullableInts("n", Array(1, 0, 42), Array(true, false, true))),
      ),
      ColumnExpr.Cast(0, ColumnKind.Utf8),
      "text",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Utf8("1"),
      Cell.Null,
      Cell.Utf8("42"),
    )
    val dense = computed(
      WideColumns(Vector(WideInput.ints("n", Array(7, 8)))),
      ColumnExpr.Cast(0, ColumnKind.Utf8),
      "text",
    )
    dense.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Utf8("7"), Cell.Utf8("8"))
  }

  "cast to Float32" should "keep nulls null and convert present rows" in {
    val rows = computed(
      WideColumns(
        Vector(WideInput.nullableLongs("n", Array(1L, 0L, 3L), Array(true, false, true))),
      ),
      ColumnExpr.Cast(0, ColumnKind.Float32),
      "f",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Float32(1.0f),
      Cell.Null,
      Cell.Float32(3.0f),
    )
  }

  "float32 arithmetic" should "skip null inputs" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.nullableFloats("a", Array(1.5f, 0.0f, 2.0f), Array(true, false, true)),
          WideInput.floats("b", Array(1.0f, 1.0f, 3.0f)),
        ),
      ),
      ColumnExpr.Add(0, 1),
      "sum",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Float32(2.5f),
      Cell.Null,
      Cell.Float32(5.0f),
    )
  }

  "is null" should "report presence on dense and sparse input" in {
    computed(
      WideColumns(Vector(WideInput.ints("n", Array(1, 2)))),
      ColumnExpr.IsNull(0),
      "missing",
    ).map(row => Check.last(row.cells)) shouldBe Vector(Cell.Bool(false), Cell.Bool(false))
    computed(
      WideColumns(
        Vector(WideInput.nullableInts("n", Array(1, 0), Array(true, false))),
      ),
      ColumnExpr.IsNull(0),
      "missing",
    ).map(row => Check.last(row.cells)) shouldBe Vector(Cell.Bool(false), Cell.Bool(true))
  }

  "binary and uuid compares" should "keep nulls null" in {
    val left = WideInput.nullableBinaries(
      "a",
      Array(BinaryBytes(Array[Byte](1)), BinaryBytes(Array[Byte](1))),
      Array(true, false),
    )
    val right = WideInput.binaries(
      "b",
      Array(BinaryBytes(Array[Byte](1)), BinaryBytes(Array[Byte](1))),
    )
    computed(
      WideColumns(Vector(left, right)),
      ColumnExpr.Compare(CompareOp.Eq, 0, 1),
      "same",
    ).map(row => Check.last(row.cells)) shouldBe Vector(Cell.Bool(true), Cell.Null)
    val uuidLeft =
      WideInput.nullableUuids("a", Array(1L, 1L), Array(2L, 2L), Array(true, false))
    val uuidRight = WideInput.uuids("b", Array(1L, 1L), Array(2L, 2L))
    computed(
      WideColumns(Vector(uuidLeft, uuidRight)),
      ColumnExpr.Compare(CompareOp.Eq, 0, 1),
      "same",
    ).map(row => Check.last(row.cells)) shouldBe Vector(Cell.Bool(true), Cell.Null)
  }

  "uuid and binary literals" should "fill every row" in {
    computed(
      WideColumns(Vector(WideInput.ints("n", Array(1, 2, 3)))),
      ColumnExpr.Lit(ColumnLiteral.Uuid(11L, 22L)),
      "id",
    ).map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Uuid(11L, 22L),
      Cell.Uuid(11L, 22L),
      Cell.Uuid(11L, 22L),
    )
    computed(
      WideColumns(Vector(WideInput.ints("n", Array(1, 2)))),
      ColumnExpr.Lit(ColumnLiteral.Binary(BinaryBytes(Array[Byte](9, 8)))),
      "blob",
    ).map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Binary(BinaryBytes(Array[Byte](9, 8))),
      Cell.Binary(BinaryBytes(Array[Byte](9, 8))),
    )
  }

  "cast to DATE from text" should "keep nulls null" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.nullableStrings(
            "d",
            Array("2026-01-02", "2026-01-02"),
            Array(true, false),
          ),
        ),
      ),
      ColumnExpr.Cast(0, ColumnKind.Date),
      "day",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Date(20455), Cell.Null)
  }

  private def computed(table: WideColumns, expr: ColumnExpr, name: String): Vector[Row] =
    val (fields, batch) = WideExpr.append(WideBatch.encode(table), table.fields, expr, name)
    WideBatch.decode(batch, fields)
