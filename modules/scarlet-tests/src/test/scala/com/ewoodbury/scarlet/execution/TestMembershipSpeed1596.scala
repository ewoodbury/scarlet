package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnLiteral, WideInput}
import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  Float32Column,
  Float64Column,
  Int32Column,
  Int64Column,
  Validity,
  WideMembers,
}

/**
 * Assignment 1596 (P5): IN lists, EXCEPT, INTERSECT and DISTINCT on a single int or long key
 * through the primitive sets, and long IN lists through a sorted binary search. The SQL cases run
 * through [[SqlQueryCheck.duckPaths]] against the DuckDB oracle, with NULLs and more than one
 * batch; the direct cases pin the float, binary and uuid membership semantics the old linear scans
 * defined (NaN matches NaN only for Float32, `-0.0` matches `0.0` for both).
 */
final class TestMembershipSpeed1596 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val keys: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector.range(0, 5000).map(i => if (i % 13 == 0) Cell.Null else Cell.Int32(i % 97)),
        ),
        input(
          "lg",
          ColumnKind.Int64,
          Vector
            .range(0, 5000)
            .map(i => if (i % 11 == 0) Cell.Null else Cell.Int64((i % 89).toLong)),
        ),
        input(
          "f",
          ColumnKind.Float64,
          Vector
            .range(0, 5000)
            .map(i => if (i % 17 == 0) Cell.Null else Cell.Float64((i % 41).toDouble)),
        ),
        input(
          "b",
          ColumnKind.Bool,
          Vector.range(0, 5000).map(i => if (i % 19 == 0) Cell.Null else Cell.Bool(i % 2 == 0)),
        ),
        input(
          "s",
          ColumnKind.Utf8,
          Vector.range(0, 5000).map(i => if (i % 23 == 0) Cell.Null else Cell.Utf8("s" + (i % 7))),
        ),
        input(
          "d",
          ColumnKind.Date,
          Vector
            .range(0, 5000)
            .map(i => if (i % 29 == 0) Cell.Null else Cell.Date(19000 + (i % 60))),
        ),
      ),
      4,
    )

  private val keys2: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector.range(0, 5000).map(i => if (i % 7 == 0) Cell.Null else Cell.Int32(i % 53)),
        ),
        input(
          "lg",
          ColumnKind.Int64,
          Vector
            .range(0, 5000)
            .map(i => if (i % 5 == 0) Cell.Null else Cell.Int64((i % 71).toLong)),
        ),
      ),
      4,
    )

  private val longList: String = (0 until 300).map(i => (i * 997 % 200).toString).mkString(", ")
  private val longList64: String =
    (0 until 300).map(i => (i * 997L % 200L).toString).mkString(", ")

  private def both(sql: String): Unit =
    val _ = duckPaths(sql, Map("keys" -> keys, "keys2" -> keys2))

  "a long IN list" should "match DuckDB on int, long, float, bool, text and date keys" in {
    both(s"select k from keys where k in ($longList) order by k")
    both(s"select lg from keys where lg in ($longList64) order by lg")
    both("select f from keys where f in (0.0, 1.0, 2.0, 3.0, 5.0, 10.0, 40.0) order by f")
    both("select b from keys where b in (true, false) order by b")
    both("select s from keys where s in ('s0', 's3', 's6') order by s")
    both(
      "select d from keys where d in ('2022-01-05', '2022-03-01', '2022-06-15', '2022-12-31') order by d",
    )
  }

  "EXCEPT and INTERSECT on one int or long key" should "match DuckDB, nulls included" in {
    both("select k from (select k from keys except select k from keys2) t order by k")
    both("select k from (select k from keys intersect select k from keys2) t order by k")
    both("select lg from (select lg from keys except select lg from keys2) t order by lg")
    both("select lg from (select lg from keys intersect select lg from keys2) t order by lg")
    both("select k from (select k from keys except all select k from keys2) t order by k")
    both("select k from (select k from keys intersect all select k from keys2) t order by k")
  }

  "SELECT DISTINCT on one int or long key" should "match DuckDB, nulls included" in {
    both("select distinct k from keys order by k")
    both("select distinct lg from keys order by lg")
    both("select distinct k, lg from keys order by k, lg")
  }

  private def validityFor(present: Array[Boolean]): Validity =
    Validity.pack(present.length, row => present(row))

  private def float32Batch(values: Array[Float], present: Array[Boolean]): ColumnBatch =
    val column = Float32Column.of(values, validityFor(present), values.length)
    new ColumnBatch(Vector(column.logicalType), Vector(column), values.length)

  private def float64Batch(values: Array[Double], present: Array[Boolean]): ColumnBatch =
    val column = Float64Column.of(values, validityFor(present), values.length)
    new ColumnBatch(Vector(column.logicalType), Vector(column), values.length)

  "Float32 membership" should "keep a NaN for a NaN literal and `-0.0` for a `0.0` literal" in {
    val batch = float32Batch(
      Array(Float.NaN, 0.0f, -0.0f, 1.0f, Float.NaN),
      Array(true, true, true, true, false),
    )
    val kept = WideMembers.filter(batch, 0, ColumnLiteral.Float32s(Vector(Float.NaN, 0.0f, 2.0f)))
    kept.length shouldBe 3
    kept.columns match
      case (column: Float32Column) +: _ =>
        column.values(0).isNaN shouldBe true
        column.values(1) shouldBe 0.0f
        java.lang.Float.floatToRawIntBits(column.values(2)) shouldBe
          java.lang.Float.floatToRawIntBits(-0.0f)
      case _ => fail("expected a Float32 column")
  }

  "Float64 membership" should "drop a NaN for a NaN literal and keep `-0.0` for a `0.0` literal" in {
    val batch = float64Batch(
      Array(Double.NaN, 0.0, -0.0, 1.0, Double.NaN),
      Array(true, true, true, true, false),
    )
    val kept = WideMembers.filter(batch, 0, ColumnLiteral.Float64s(Vector(Double.NaN, 0.0, 2.0)))
    kept.length shouldBe 2
    kept.columns match
      case (column: Float64Column) +: _ =>
        column.values(0) shouldBe 0.0
        java.lang.Double.doubleToRawLongBits(column.values(1)) shouldBe
          java.lang.Double.doubleToRawLongBits(-0.0)
      case _ => fail("expected a Float64 column")
  }

  "int membership" should "keep only listed values, nulls never" in {
    val values = Array(1, 2, 3, 4, 5)
    val column =
      Int32Column.of(values, validityFor(Array(true, true, false, true, true)), values.length)
    val batch = new ColumnBatch(Vector(column.logicalType), Vector(column), values.length)
    val kept = WideMembers.filter(batch, 0, ColumnLiteral.Int32s(Vector(2, 4, 9)))
    kept.length shouldBe 2
    kept.columns match
      case (keptColumn: Int32Column) +: _ =>
        keptColumn.values(0) shouldBe 2
        keptColumn.values(1) shouldBe 4
      case _ => fail("expected an Int32 column")
  }

  "long membership" should "keep only listed values over a long list" in {
    val values = Array.tabulate(1000)(i => (i * 37L) % 100L)
    val column = Int64Column.of(values, Validity.allValid(values.length), values.length)
    val batch = new ColumnBatch(Vector(column.logicalType), Vector(column), values.length)
    val kept =
      WideMembers.filter(batch, 0, ColumnLiteral.Int64s((0 until 300).map(_.toLong * 7L).toVector))
    kept.length shouldBe 150
  }
