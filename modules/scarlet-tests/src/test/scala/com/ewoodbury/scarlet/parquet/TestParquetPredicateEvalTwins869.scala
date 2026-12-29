package com.ewoodbury.scarlet.parquet

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ScanColumnCompare, WideColumn, WideColumns, WideInput}
import com.ewoodbury.scarlet.parquet.internal.ParquetPredicateEval

/**
 * Assignment 869: pins the per-kind twin families folded in `ParquetPredicateEval` — the
 * `Int32`/`Date` and `Int64`/`Timestamp`/`Time` arms of `selectSingle`/`selectRange`, the ordered
 * and float arms of `compareEval` through `presentResult`, and the `intPair`/`longPair` column
 * compares. The fold is behavior-preserving; these tests pin the folded paths directly.
 */
final class TestParquetPredicateEvalTwins869 extends AnyFlatSpec with Matchers:

  private def columnsOf(inputs: WideInput*): (Map[String, WideColumn], Int) =
    val table = WideColumns(inputs.toVector)
    (table.columns.map(column => column.field.name -> column).toMap, table.length)

  private def kept(
      predicate: TablePredicate,
      columns: Map[String, WideColumn],
      length: Int,
  ): Vector[Int] =
    val rows = new Array[Int](length)
    rows.take(ParquetPredicateEval.select(predicate, columns, rows, length)).toVector

  private val somePresent = Array(true, true, false, true, true, false)

  "select on an Int32 column" should "keep rows inside a single bound and an And range" in {
    val (columns, length) = columnsOf(
      WideInput.nullableInts("id", Array(1, 5, 10, 15, 20, 25), somePresent),
    )
    kept(
      TablePredicate.Compare("id", TableCompareOp.Ge, Cell.Int32(10)),
      columns,
      length,
    ) shouldBe Vector(3, 4)
    kept(
      TablePredicate.And(
        TablePredicate.Compare("id", TableCompareOp.Ge, Cell.Int32(5)),
        TablePredicate.Compare("id", TableCompareOp.Lt, Cell.Int32(20)),
      ),
      columns,
      length,
    ) shouldBe Vector(1, 3)
  }

  "select on a Date column" should "use the same Int bound path as Int32" in {
    val (columns, length) = columnsOf(
      WideInput.nullableDates("day", Array(10, 20, 30, 40, 50, 60), somePresent),
    )
    kept(
      TablePredicate.Compare("day", TableCompareOp.Le, Cell.Date(40)),
      columns,
      length,
    ) shouldBe Vector(0, 1, 3)
    kept(
      TablePredicate.And(
        TablePredicate.Compare("day", TableCompareOp.Gt, Cell.Date(10)),
        TablePredicate.Compare("day", TableCompareOp.Le, Cell.Date(50)),
      ),
      columns,
      length,
    ) shouldBe Vector(1, 3, 4)
  }

  "select on Timestamp and Time columns" should "use the Long bound path" in {
    val (timestamps, length) = columnsOf(
      WideInput.nullableTimestamps("at", Array(1L, 5L, 10L, 15L, 20L, 25L), somePresent),
    )
    kept(
      TablePredicate.Compare("at", TableCompareOp.Gt, Cell.Timestamp(10L)),
      timestamps,
      length,
    ) shouldBe Vector(3, 4)
    kept(
      TablePredicate.And(
        TablePredicate.Compare("at", TableCompareOp.Ge, Cell.Timestamp(5L)),
        TablePredicate.Compare("at", TableCompareOp.Lt, Cell.Timestamp(20L)),
      ),
      timestamps,
      length,
    ) shouldBe Vector(1, 3)
    val (times, timeLength) = columnsOf(
      WideInput.nullableTimes("tod", Array(100L, 200L, 300L, 400L, 500L, 600L), somePresent),
    )
    kept(
      TablePredicate.Compare("tod", TableCompareOp.Ge, Cell.Time(300L)),
      times,
      timeLength,
    ) shouldBe Vector(3, 4)
  }

  "compiled compareEval" should "refuse absent rows and honor the absence arm for ordered kinds" in {
    val (columns, _) = columnsOf(
      WideInput.nullableLongs("v", Array(1L, 5L, 10L, 15L, 20L, 25L), somePresent),
      WideInput.nullableDates("d", Array(10, 20, 30, 40, 50, 60), somePresent),
    )
    val ge = ParquetPredicateEval.compiled(
      TablePredicate.Compare("v", TableCompareOp.Ge, Cell.Int64(10L)),
      columns,
    )
    Vector.tabulate(6)(ge.eval) shouldBe Vector(
      ParquetPredicateEval.False,
      ParquetPredicateEval.False,
      ParquetPredicateEval.False,
      ParquetPredicateEval.True,
      ParquetPredicateEval.True,
      ParquetPredicateEval.False,
    )
    val (flags, flagLength) = columnsOf(
      WideInput.nullableBools("flag", Array(true, false, true), Array(true, true, false)),
    )
    val flagNe = ParquetPredicateEval.compiled(
      TablePredicate.Compare("flag", TableCompareOp.Ne, Cell.Bool(false)),
      flags,
    )
    Vector.tabulate(flagLength)(flagNe.eval) shouldBe Vector(
      ParquetPredicateEval.True,
      ParquetPredicateEval.False,
      ParquetPredicateEval.False,
    )
    val dateLe = ParquetPredicateEval.compiled(
      TablePredicate.Compare("d", TableCompareOp.Le, Cell.Date(40)),
      columns,
    )
    Vector.tabulate(6)(dateLe.eval) shouldBe Vector(
      ParquetPredicateEval.True,
      ParquetPredicateEval.True,
      ParquetPredicateEval.False,
      ParquetPredicateEval.True,
      ParquetPredicateEval.False,
      ParquetPredicateEval.False,
    )
  }

  "compiled compareEval" should "return Unknown for NaN float comparisons" in {
    val (columns, _) = columnsOf(
      WideInput.nullableDoubles("x", Array(1.0, Double.NaN, 3.0), Array(true, true, false)),
      WideInput.nullableFloats("y", Array(1.0f, Float.NaN, 3.0f), Array(true, true, false)),
    )
    val doubleEval = ParquetPredicateEval.compiled(
      TablePredicate.Compare("x", TableCompareOp.Gt, Cell.Float64(2.0)),
      columns,
    )
    Vector.tabulate(3)(doubleEval.eval) shouldBe Vector(
      ParquetPredicateEval.False,
      ParquetPredicateEval.Unknown,
      ParquetPredicateEval.False,
    )
    val floatEval = ParquetPredicateEval.compiled(
      TablePredicate.Compare("y", TableCompareOp.Lt, Cell.Float32(2.0f)),
      columns,
    )
    Vector.tabulate(3)(floatEval.eval) shouldBe Vector(
      ParquetPredicateEval.True,
      ParquetPredicateEval.Unknown,
      ParquetPredicateEval.False,
    )
  }

  "selectCompares" should "keep rows where Int, Date, Long, and Timestamp pairs compare" in {
    val (columns, length) = columnsOf(
      WideInput.nullableInts("a", Array(1, 5, 10, 15, 20, 25), somePresent),
      WideInput.nullableInts("b", Array(2, 5, 9, 15, 20, 30), somePresent),
      WideInput.nullableDates("da", Array(10, 20, 30, 40, 50, 60), somePresent),
      WideInput.nullableDates("db", Array(10, 21, 29, 40, 50, 60), somePresent),
      WideInput.nullableLongs("la", Array(1L, 5L, 10L, 15L, 20L, 25L), somePresent),
      WideInput.nullableLongs("lb", Array(2L, 5L, 9L, 15L, 20L, 30L), somePresent),
      WideInput.nullableTimestamps("ta", Array(1L, 5L, 10L, 15L, 20L, 25L), somePresent),
      WideInput.nullableTimestamps("tb", Array(2L, 5L, 9L, 15L, 20L, 30L), somePresent),
    )
    val candidates = Array(0, 1, 2, 3, 4, 5)
    def keptBy(compare: ScanColumnCompare): Vector[Int] =
      val (out, kept) = ParquetPredicateEval.selectCompares(
        Vector(compare),
        columns,
        candidates,
        length,
      )
      out.take(kept).toVector
    keptBy(ScanColumnCompare("a", TableCompareOp.Lt, "b")) shouldBe Vector(0)
    keptBy(ScanColumnCompare("da", TableCompareOp.Lt, "db")) shouldBe Vector(1)
    keptBy(ScanColumnCompare("la", TableCompareOp.Le, "lb")) shouldBe Vector(0, 1, 3, 4)
    keptBy(ScanColumnCompare("ta", TableCompareOp.Le, "tb")) shouldBe Vector(0, 1, 3, 4)
    keptBy(ScanColumnCompare("a", TableCompareOp.Eq, "b")) shouldBe Vector(1, 3, 4)
  }
