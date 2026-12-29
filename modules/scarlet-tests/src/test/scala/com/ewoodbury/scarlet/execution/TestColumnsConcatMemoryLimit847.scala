package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{BatchCodec, ColumnBatch, Int32Column, Int64Column}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.Executor.Columns

/**
 * Assignment 847: `ColumnsConcat` bounds its output against
 * `QueryOptions.current.memoryLimitBytes` before concatenating. A 1-byte limit refuses a non-empty
 * union for ints, longs, and strings; a generous limit and no limit keep the same concatenation;
 * empty sides estimate zero.
 */
class TestColumnsConcatMemoryLimit847 extends AnyFlatSpec with Matchers:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private def intParts(result: Columns): Vector[ColumnBatch] = result match
    case Columns.Ints(parts) => parts
    case other => fail(s"expected Ints, got $other")

  private def longParts(result: Columns): Vector[ColumnBatch] = result match
    case Columns.Longs(parts) => parts
    case other => fail(s"expected Longs, got $other")

  private def stringParts(result: Columns): Vector[ColumnBatch] = result match
    case Columns.Strings(parts) => parts
    case other => fail(s"expected Strings, got $other")

  private def intValues(parts: Vector[ColumnBatch]): Vector[Int] =
    parts.flatMap { batch =>
      batch.columns.headOption match
        case Some(column: Int32Column) => column.values.take(column.length)
        case other => fail(s"expected Int32Column, got $other")
    }

  private def longValues(parts: Vector[ColumnBatch]): Vector[Long] =
    parts.flatMap { batch =>
      batch.columns.headOption match
        case Some(column: Int64Column) => column.values.take(column.length)
        case other => fail(s"expected Int64Column, got $other")
    }

  private def intConcat: Columns =
    ColumnsConcat(
      Columns.Ints(Vector(BatchCodec.ints(Seq(1, 2)))),
      Columns.Ints(Vector(BatchCodec.ints(Seq(3, 4, 5)))),
    )

  private def longConcat: Columns =
    ColumnsConcat(
      Columns.Longs(Vector(BatchCodec.longs(Seq(10L, 20L)))),
      Columns.Longs(Vector(BatchCodec.longs(Seq(30L)))),
    )

  private def stringConcat: Columns =
    ColumnsConcat(
      Columns.Strings(Vector(BatchCodec.strings(Seq("a", "b")))),
      Columns.Strings(Vector(BatchCodec.strings(Seq("c")))),
    )

  "ints" should "keep the same concatenation under a generous limit and with no limit" in {
    intValues(intParts(intConcat)) shouldBe Vector(1, 2, 3, 4, 5)
    intValues(intParts(QueryOptions.using(generous)(intConcat))) shouldBe Vector(1, 2, 3, 4, 5)
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy QueryOptions.using(tiny)(intConcat)
  }

  "longs" should "keep the same concatenation under a generous limit and with no limit" in {
    longValues(longParts(longConcat)) shouldBe Vector(10L, 20L, 30L)
    longValues(longParts(QueryOptions.using(generous)(longConcat))) shouldBe Vector(10L, 20L, 30L)
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy QueryOptions.using(tiny)(longConcat)
  }

  "strings" should "keep the same concatenation under a generous limit and with no limit" in {
    stringParts(stringConcat).map(_.length) shouldBe Vector(2, 1)
    stringParts(QueryOptions.using(generous)(stringConcat)).map(_.length) shouldBe Vector(2, 1)
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy QueryOptions.using(tiny)(stringConcat)
  }

  "empty sides" should "succeed under a 1-byte limit" in {
    val emptyInts = Columns.Ints(Vector(BatchCodec.ints(Seq.empty[Int])))
    val result = QueryOptions.using(tiny)(ColumnsConcat(emptyInts, emptyInts))
    result match
      case Columns.Ints(parts) => parts.map(_.length) shouldBe Vector(0, 0)
      case other => fail(s"expected Ints, got $other")
  }

  "mismatched sides" should "still decline" in {
    an[com.ewoodbury.scarlet.columnar.internal.ColumnarFallback] should be thrownBy ColumnsConcat(
      Columns.Ints(Vector(BatchCodec.ints(Seq(1)))),
      Columns.Longs(Vector(BatchCodec.longs(Seq(1L)))),
    )
  }
