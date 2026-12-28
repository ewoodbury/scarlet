package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.execution.BatchColumns.int32

class TestHashExchangeDirect_749 extends AnyFlatSpec with Matchers:

  private def utf8(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    batch.columns.lift(ordinal) match
      case Some(column: DictUtf8Column) => column
      case other => fail(s"expected DictUtf8 at $ordinal, got $other")

  private def decimal(batch: ColumnBatch, ordinal: Int): DecimalColumn =
    batch.columns.lift(ordinal) match
      case Some(column: DecimalColumn) => column
      case other => fail(s"expected Decimal at $ordinal, got $other")

  private def binary(batch: ColumnBatch, ordinal: Int): BinaryColumn =
    batch.columns.lift(ordinal) match
      case Some(column: BinaryColumn) => column
      case other => fail(s"expected Binary at $ordinal, got $other")

  private def uuid(batch: ColumnBatch, ordinal: Int): UuidColumn =
    batch.columns.lift(ordinal) match
      case Some(column: UuidColumn) => column
      case other => fail(s"expected Uuid at $ordinal, got $other")

  "partitionAll (direct scatter)" should "keep order across batches and drop null keys" in {
    val first = NullableCodec.nullableIntPairs(
      Seq((Some(2), Some(20)), (None, Some(99)), (Some(1), Some(10))),
    )
    val second = NullableCodec.nullableIntPairs(Seq((Some(2), None), (Some(1), Some(11))))
    val parts = HashExchange.partitionAll(
      Vector(first, second),
      keyOrdinal = 0,
      numPartitions = 2,
      parallelism = 2,
    )
    parts.map(_.length).sum shouldBe 4
    val kept = parts.zipWithIndex.flatMap { (part, bucket) =>
      (0 until part.length).map { row =>
        val key = int32(part, 0)
        val value = int32(part, 1)
        (
          key.values(row),
          if (value.isValid(row)) Some(value.values(row)) else None,
          bucket,
        )
      }
    }
    kept should contain theSameElementsAs Seq(
      (2, Some(20), 0),
      (1, Some(10), 1),
      (2, None, 0),
      (1, Some(11), 1),
    )
    kept.filter(_._1 == 1) shouldBe Seq((1, Some(10), 1), (1, Some(11), 1))
  }

  it should "carry null keys to partition 0 when carryNullKeys is set" in {
    val batch = NullableCodec.nullableIntPairs(
      Seq((None, Some(1)), (Some(1), Some(2)), (Some(3), Some(3))),
    )
    val parts = HashExchange.partitionAll(
      Vector(batch),
      keyOrdinal = 0,
      numPartitions = 4,
      parallelism = 1,
      carryNullKeys = true,
    )
    parts.length shouldBe 4
    val zero = parts.lift(0).getOrElse(fail("missing partition 0"))
    val key = int32(zero, 0)
    val value = int32(zero, 1)
    (0 until zero.length).map(row => (key.isValid(row), value.values(row))) shouldBe Seq(
      (false, 1),
    )
  }

  it should "build one right-sized bucket for a single partition" in {
    val batches = Vector(
      BatchCodec.intPairs(Seq((2, 20), (1, 10))),
      BatchCodec.intPairs(Seq((1, 11))),
    )
    val parts = HashExchange.partitionAll(
      batches,
      keyOrdinal = 0,
      numPartitions = 1,
      parallelism = 2,
    )
    parts.length shouldBe 1
    val only = parts.headOption.getOrElse(fail("missing partition"))
    (0 until only.length).map { row =>
      (int32(only, 0).values(row), int32(only, 1).values(row))
    } shouldBe Seq((2, 20), (1, 10), (1, 11))
  }

  "partitionAllUtf8 (direct scatter)" should "remap unlike dictionaries per part" in {
    def batch(pairs: Seq[(Option[String], Int)]): ColumnBatch =
      val keys = DictUtf8Column.fromNullable(pairs.map(_._1))
      val values = Int32Column.fromNullable(pairs.map(pair => Some(pair._2)))
      new ColumnBatch(
        Vector(LogicalType.Utf8Dict, LogicalType.Int32),
        Vector(keys, values),
        pairs.length,
      )
    val first = batch(Seq((Some("red"), 1), (Some("blue"), 2), (None, 3)))
    val second = batch(Seq((Some("red"), 4), (Some("green"), 5), (Some(""), 6)))
    val parts = HashExchange.partitionAllUtf8(
      Vector(first, second),
      keyOrdinal = 0,
      numPartitions = 3,
      parallelism = 2,
    )
    parts.length shouldBe 3
    val kept = parts.zipWithIndex.flatMap { (part, bucket) =>
      val key = utf8(part, 0)
      val value = int32(part, 1)
      (0 until part.length).map { row =>
        val text = if (key.isValid(row)) Some(key.dictionary(key.codes(row))) else None
        (text, value.values(row), bucket)
      }
    }
    val expected = Seq(
      (Some("red"), 1),
      (Some("blue"), 2),
      (Some("red"), 4),
      (Some("green"), 5),
      (Some(""), 6),
    ).map { case (text, value) =>
      (text, value, Math.floorMod(text.getOrElse("").hashCode(), 3))
    }
    kept should contain theSameElementsAs expected
    // Non-empty parts hold only strings that land in that part; an empty
    // part keeps the head dictionary, as the old concat of empty slices did.
    parts.foreach { part =>
      val key = utf8(part, 0)
      if (part.length > 0) then
        key.dictionary.toSet shouldBe (0 until part.length)
          .filter(key.isValid)
          .map(row => key.dictionary(key.codes(row)))
          .toSet
    }
  }

  "partitionAll (direct scatter)" should "carry decimal, binary, and uuid passengers with their keys" in {
    def numericBatch(values: Array[Long], keys: Array[Int]): ColumnBatch =
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Decimal(10, 2)),
        Vector(
          Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
          DecimalColumn.trusted(10, 2, values, Validity.allValid(values.length), values.length),
        ),
        keys.length,
      )
    val dec = HashExchange.partitionAll(
      Vector(numericBatch(Array(150L, 250L), Array(1, 2)), numericBatch(Array(350L), Array(3))),
      keyOrdinal = 0,
      numPartitions = 2,
      parallelism = 2,
    )
    dec.zipWithIndex.foreach { (part, bucket) =>
      (0 until part.length).foreach { row =>
        Math.floorMod(int32(part, 0).values(row), 2) shouldBe bucket
      }
    }
    dec
      .flatMap(part =>
        (0 until part.length)
          .map(row => (int32(part, 0).values(row), decimal(part, 1).values(row))),
      )
      .toSet shouldBe Set((1, 150L), (2, 250L), (3, 350L))

    def binaryBatch(offsets: Array[Int], bytes: Array[Byte], keys: Array[Int]): ColumnBatch =
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Binary),
        Vector(
          Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
          BinaryColumn.of(offsets, bytes, Validity.allValid(keys.length), keys.length),
        ),
        keys.length,
      )
    val bin = HashExchange.partitionAll(
      Vector(
        binaryBatch(Array(0, 2, 2), Array[Byte](1, 2), Array(1, 2)),
        binaryBatch(Array(0, 3), Array[Byte](3, 4, 5), Array(3)),
      ),
      keyOrdinal = 0,
      numPartitions = 2,
      parallelism = 2,
    )
    val decoded = bin.flatMap { part =>
      val column = binary(part, 1)
      (0 until part.length).map { row =>
        (
          int32(part, 0).values(row),
          column.bytes.slice(column.offsets(row), column.offsets(row + 1)).toSeq,
        )
      }
    }
    decoded.toSet shouldBe Set(
      (1, Seq[Byte](1, 2)),
      (2, Seq.empty[Byte]),
      (3, Seq[Byte](3, 4, 5)),
    )

    def uuidBatch(msbs: Array[Long], lssbs: Array[Long], keys: Array[Int]): ColumnBatch =
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Uuid),
        Vector(
          Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
          UuidColumn.of(msbs, lssbs, Validity.allValid(keys.length), keys.length),
        ),
        keys.length,
      )
    val uuidParts = HashExchange.partitionAll(
      Vector(
        uuidBatch(Array(10L, 20L), Array(100L, 200L), Array(1, 2)),
        uuidBatch(Array(30L), Array(300L), Array(3)),
      ),
      keyOrdinal = 0,
      numPartitions = 3,
      parallelism = 2,
    )
    uuidParts.zipWithIndex.foreach { (part, bucket) =>
      (0 until part.length).foreach { row =>
        Math.floorMod(int32(part, 0).values(row), 3) shouldBe bucket
      }
    }
    uuidParts.flatMap { part =>
      val column = uuid(part, 1)
      (0 until part.length).map(row =>
        (int32(part, 0).values(row), column.msbs(row), column.lssbs(row)),
      )
    }.toSet shouldBe Set((1, 10L, 100L), (2, 20L, 200L), (3, 30L, 300L))
  }

  "partitionAllWithin (direct scatter)" should "split a parent int bucket by the quotient" in {
    val batch = BatchCodec.intPairs((0 to 11).map(key => (key, key * 10)))
    val parts = HashExchange.partitionAllWithin(
      Vector(batch),
      keyOrdinal = 0,
      parentWidth = 4,
      parts = 2,
      parallelism = 2,
    )
    parts.length shouldBe 2
    parts.zipWithIndex.foreach { (part, piece) =>
      (0 until part.length).foreach { row =>
        Math.floorMod(Math.floorDiv(int32(part, 0).values(row), 4), 2) shouldBe piece
      }
    }
    parts.map(_.length).sum shouldBe 12
  }

  "partitionAll (direct scatter)" should "leave empty parts at their index" in {
    val batch = BatchCodec.intPairs(Seq((4, 40)))
    val parts = HashExchange.partitionAll(
      Vector(batch),
      keyOrdinal = 0,
      numPartitions = 8,
      parallelism = 2,
    )
    parts.length shouldBe 8
    parts.lift(4).map(_.length).getOrElse(fail("missing partition 4")) shouldBe 1
    parts.filterNot(_.length == 1).map(_.length).sum shouldBe 0
  }
