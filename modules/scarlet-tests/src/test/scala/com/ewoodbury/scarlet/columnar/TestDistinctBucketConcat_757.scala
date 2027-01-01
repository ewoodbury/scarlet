package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** Typed distinct dedupes each bucket across its slices without concatenating them first. */
final class TestDistinctBucketConcat_757 extends AnyFlatSpec with Matchers:

  private val absent: String = BatchCodec.stringElement(None)

  private def first(parts: Vector[ColumnBatch]): ColumnBatch =
    parts.headOption.getOrElse(fail("missing partition"))

  private def int32(batch: ColumnBatch): Int32Column = ColumnHash.int32At(batch, 0)
  private def int64(batch: ColumnBatch): Int64Column =
    ColumnKernel.asInt64(ColumnKernel.columnAt(batch, 0), 0)
  private def float64(batch: ColumnBatch): com.ewoodbury.scarlet.columnar.internal.Float64Column =
    ColumnKernel.asFloat64(ColumnKernel.columnAt(batch, 0), 0)

  private def intValues(batch: ColumnBatch): Seq[Int] =
    val column = int32(batch)
    Seq.tabulate(batch.length)(row =>
      if column.isValid(row) then column.values(row) else Int.MinValue,
    )

  "DistinctKernel.ints" should "keep first-seen order in one partition and one null" in {
    val batches = Vector(
      BatchCodec.nullableInts(Seq(Some(2), None, Some(1), Some(2))),
      BatchCodec.nullableInts(Seq(Some(3), None, Some(1), Some(0))),
    )
    val out = DistinctKernel.ints(batches, 1)
    out.length shouldBe 1
    intValues(first(out)) shouldBe Seq(2, Int.MinValue, 1, 3, 0)
    int32(first(out)).isValid(1) shouldBe false
  }

  it should "partition every value by its hash and keep each value once" in {
    val batches = Vector(
      BatchCodec.nullableInts(Seq(Some(-5), Some(7), None, Some(7), Some(42))),
      BatchCodec.nullableInts(Seq(Some(7), Some(42), Some(-5), None)),
    )
    val parts = DistinctKernel.ints(batches, 4)
    parts.length shouldBe 4
    val all = parts.flatMap(intValues)
    all.toSet.size shouldBe all.size
    all.toSet shouldBe Set(-5, 7, Int.MinValue, 42)
    parts.zipWithIndex.foreach { (batch, index) =>
      intValues(batch).foreach { value =>
        val home = if value == Int.MinValue then 0 else Math.floorMod(value.hashCode, 4)
        home shouldBe index
      }
    }
  }

  it should "return one empty batch per partition for empty input" in {
    val parts = DistinctKernel.ints(Vector.empty, 3)
    parts.length shouldBe 3
    parts.foreach(_.length shouldBe 0)
  }

  "DistinctKernel.longs" should "dedupe across slices with one null" in {
    val batches = Vector(
      BatchCodec.nullableLongs(Seq(Some(9L), None, Some(9L), Some(-1L))),
      BatchCodec.nullableLongs(Seq(None, Some(9L), Some(4L))),
    )
    val parts = DistinctKernel.longs(batches, 1)
    parts.length shouldBe 1
    val column = int64(first(parts))
    Seq.tabulate(first(parts).length)(row =>
      if column.isValid(row) then column.values(row) else Long.MinValue,
    ) shouldBe
      Seq(9L, Long.MinValue, -1L, 4L)
    column.isValid(1) shouldBe false
  }

  "DistinctKernel.doubles" should "collapse -0.0 into 0.0 and all NaN into one value" in {
    val nan = java.lang.Double.NaN
    val batches = Vector(
      BatchCodec.nullableFloat64s(Seq(Some(-0.0), Some(1.5), Some(nan), None)),
      BatchCodec.nullableFloat64s(Seq(Some(0.0), Some(nan), Some(1.5), Some(-2.5))),
    )
    val parts = DistinctKernel.doubles(batches, 1)
    parts.length shouldBe 1
    val column = float64(first(parts))
    first(parts).length shouldBe 5
    Seq.tabulate(first(parts).length)(row => column.values(row)).count(_.isNaN) shouldBe 1
    Seq
      .tabulate(first(parts).length)(row =>
        if column.isValid(row) then column.values(row) else Double.NaN,
      )
      .count(_ == 0.0) shouldBe 1
    Seq.tabulate(first(parts).length)(row => column.values(row)).count(_ == 1.5) shouldBe 1
    Seq.tabulate(first(parts).length)(row => column.values(row)).count(_ == -2.5) shouldBe 1
    Seq.tabulate(first(parts).length)(row => column.isValid(row)).count(_ == false) shouldBe 1
  }

  "DistinctKernel.strings" should "dedupe slices whose dictionaries differ" in {
    val left = Seq("red", "blue", absent, "", "red")
    val right = Seq("blue", "green", absent, "", "red", "green")
    val parts =
      DistinctKernel.strings(Vector(BatchCodec.strings(left), BatchCodec.strings(right)), 3)
    parts.length shouldBe 3
    val decoded = parts.flatMap(batch => BatchCodec.decodeStrings(batch))
    decoded.toSet shouldBe Set("red", "blue", absent, "", "green")
    decoded.count(BatchCodec.isAbsent) shouldBe 1
    decoded.count(text => !BatchCodec.isAbsent(text) && text.isEmpty) shouldBe 1
    parts.zipWithIndex.foreach { (batch, index) =>
      BatchCodec.decodeStrings(batch).foreach { text =>
        val home = if BatchCodec.isAbsent(text) then 0 else Math.floorMod(StringHash.hash(text), 3)
        home shouldBe index
      }
    }
  }

  it should "keep first-seen order in one partition" in {
    val parts = DistinctKernel.strings(
      Vector(BatchCodec.strings(Seq("b", "a", "b")), BatchCodec.strings(Seq("c", "a"))),
      1,
    )
    parts.length shouldBe 1
    BatchCodec.decodeStrings(first(parts)) shouldBe Seq("b", "a", "c")
  }

  "DistinctKernel" should "build no concatenated bucket batch for a single-partition bucket" in {
    // `batchCount` counts every ColumnBatch construction. With one partition the
    // scatter shares each input batch, so the old path built a concatenated batch
    // plus an output batch on top of the two inputs (4 total); the slice-wise
    // path builds only the two inputs and one output batch.
    val (parts, built) =
      ColumnMetrics.withSink(new com.ewoodbury.scarlet.columnar.internal.CountingSink) {
        val batches = Vector(
          BatchCodec.nullableInts(Seq(Some(1), Some(2), Some(3))),
          BatchCodec.nullableInts(Seq(Some(1), Some(2), Some(3))),
        )
        DistinctKernel.ints(batches, 1) -> ColumnMetrics.batchCount
      }
    parts.length shouldBe 1
    first(parts).length shouldBe 3
    built shouldBe 3L
  }
