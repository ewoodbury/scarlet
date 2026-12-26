package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.NullableCodec
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Partition
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/** `ColumnDistinct` sends large partitionable inputs through the parallel grouped path. */
class TestColumnDistinctParallel594 extends AnyFlatSpec with Matchers:

  private val intFields = Vector(ColumnField("v", ColumnKind.Int32))

  private def intPart(values: Array[Int], present: Array[Boolean] = Array.empty): Partition[?] =
    val validity =
      if present.isEmpty then Validity.allValid(values.length)
      else Validity.packed(present)
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32),
      Vector(Int32Column.of(values, validity, values.length)),
      values.length,
    )
    Partition(Seq(WideColumnExchange.ColumnSlice(intFields, batch)))

  private def run(parts: Seq[Partition[?]]): Seq[ColumnBatch] =
    QueryContext.run(QueryContext.compatibility) { query =>
      ColumnDistinct.run(parts, query).flatMap(_.data.map(_.batch))
    }

  private def intsOf(parts: Seq[Partition[?]]): Vector[Option[Int]] =
    run(parts).flatMap(batch => NullableCodec.decodeNullableInts(batch)).toVector

  "run" should "deduplicate a large single-column input, nulls as one value" in {
    val values = Array.tabulate(3000)(row => row % 100)
    val present = values.indices.map(row => row % 7 != 0).toArray
    val result = intsOf(Vector(intPart(values, present)))
    result.toSet shouldBe (0 until 100).map(Some(_)).toSet + None
    result.size shouldBe 101
  }

  "run" should "deduplicate a large dense single-column input on the parallel path" in {
    val result = intsOf(Vector(intPart(Array.tabulate(3000)(row => row % 100))))
    result.toSet shouldBe (0 until 100).map(Some(_)).toSet
    result.size shouldBe 100
  }

  "run" should "deduplicate a large two-column input" in {
    val rows = 3000
    val fields = Vector(ColumnField("v", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8))
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Utf8Dict),
      Vector(
        Int32Column.of(Array.tabulate(rows)(row => row % 50), Validity.allValid(rows), rows),
        DictUtf8Column.of(
          Array("a", "b", "c"),
          Array.tabulate(rows)(row => row % 3),
          Validity.allValid(rows),
          rows,
        ),
      ),
      rows,
    )
    val parts = Vector(Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch))))
    val decoded = QueryContext.run(QueryContext.compatibility) { query =>
      ColumnDistinct.run(parts, query).flatMap(_.data.map(_.batch)).map { out =>
        val ints = int32At(out, 0)
        val text = utf8At(out, 1)
        (0 until out.length).map { row =>
          (ints.values(row), text.dictionary(text.codes(row)))
        }
      }
    }
    decoded.flatten.toSet shouldBe
      (for key <- 0 until 50; code <- 0 until 3 yield (key, Array("a", "b", "c")(code))).toSet
    decoded.flatten.size shouldBe 150
  }

  "run" should "keep first-seen order for small inputs" in {
    intsOf(Vector(intPart(Array(2, 1, 2, 3, 1)))) shouldBe
      Vector(Some(2), Some(1), Some(3))
  }

  "run" should "keep the first-seen path for non-partitionable kinds" in {
    val fields = Vector(ColumnField("v", ColumnKind.Float64))
    val values = Array.tabulate(2000)(row => (row % 10).toDouble)
    val batch = new ColumnBatch(
      Vector(LogicalType.Float64),
      Vector(Float64Column.of(values, Validity.allValid(values.length), values.length)),
      values.length,
    )
    val parts = Vector(Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch))))
    val decoded = QueryContext.run(QueryContext.compatibility) { query =>
      ColumnDistinct.run(parts, query).flatMap(_.data.map(_.batch)).flatMap { out =>
        BatchCodec.decodeFloat64s(out)
      }
    }
    decoded.toSet shouldBe (0 until 10).map(_.toDouble).toSet
    decoded.size shouldBe 10
  }

  "run" should "return nothing for no parts and zero rows for an empty batch" in {
    ColumnDistinct.run(Seq.empty, QueryContext.compatibility) shouldBe empty
    run(Vector(intPart(Array.emptyIntArray))).map(_.length).sum shouldBe 0
  }

  private def int32At(batch: ColumnBatch, ordinal: Int): Int32Column =
    batch.columns.lift(ordinal) match
      case Some(column: Int32Column) => column
      case _ => fail(s"missing Int32 column $ordinal")

  private def utf8At(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    batch.columns.lift(ordinal) match
      case Some(column: DictUtf8Column) => column
      case _ => fail(s"missing Utf8Dict column $ordinal")
