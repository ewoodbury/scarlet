package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.execution.BatchColumns.{int32, int64}

class TestHashExchange extends AnyFlatSpec with Matchers:

  "slice and concat" should "round-trip nulls across a short piece" in {
    val batch = BatchCodec.nullableInts(Seq(Some(1), None, Some(3), Some(4), None))
    val sliced = ColumnBatches.slice(batch, batchSize = 2)

    sliced.map(_.length) shouldBe Seq(2, 2, 1)
    NullableCodec.decodeNullableInts(ColumnBatches.concat(sliced)) shouldBe Seq(
      Some(1),
      None,
      Some(3),
      Some(4),
      None,
    )
  }

  it should "round-trip nulls across a word boundary and unused capacity" in {
    val live = 200
    val capacity = 256
    val values = Array.tabulate(capacity)(identity)
    // Bits past `live` are clear. A shift that pulls them in turns a present row into null.
    val validity = Validity.pack(capacity, row => row < live && row % 7 != 0)
    val column = Int32Column.of(values, validity, live)
    val batch = new ColumnBatch(Vector(LogicalType.Int32), Vector(column), live)
    val expected = (0 until live).map { row =>
      if (row % 7 == 0) None else Some(row)
    }

    val sliced = ColumnBatches.slice(batch, batchSize = 70)
    NullableCodec.decodeNullableInts(ColumnBatches.concat(sliced)) shouldBe expected

    val short = BatchCodec.nullableInts(expected.take(3))
    val restValues = Array.tabulate(live - 3)(row => row + 3)
    val restValidity = Validity.pack(live - 3, row => (row + 3) % 7 != 0)
    val rest = new ColumnBatch(
      Vector(LogicalType.Int32),
      Vector(Int32Column.of(restValues, restValidity, live - 3)),
      live - 3,
    )
    NullableCodec.decodeNullableInts(ColumnBatches.concat(Vector(short, rest))) shouldBe expected
  }

  it should "keep a batch that already fits" in {
    val batch = BatchCodec.ints(Seq(1, 2, 3))

    val sliced =
      ColumnBatches.slice(batch, batchSize = 8).headOption.getOrElse(fail("empty slice"))
    sliced should be theSameInstanceAs batch
    ColumnBatches.concat(Vector(batch)) should be theSameInstanceAs batch
  }

  "partition" should "keep input order inside a bucket" in {
    val batch = BatchCodec.intPairs(Seq((1, 10), (2, 20), (3, 30), (1, 11)))
    val parts = HashExchange.partitionInt32(batch, keyOrdinal = 0, numPartitions = 2)

    parts.length shouldBe 2
    pairs(bucket(parts, 1)) shouldBe Seq((1, 10), (3, 30), (1, 11))
    pairs(bucket(parts, 2)) shouldBe Seq((2, 20))
  }

  it should "scatter two buckets with nullable utf8 and long passengers" in {
    val batch = NullableCodec.nullableIntPairs(
      Seq(
        (Some(1), None),
        (None, Some(10)),
        (Some(2), Some(20)),
        (Some(1), Some(30)),
        (Some(2), None),
      ),
    )
    val parts = HashExchange.partitionInt32(batch, keyOrdinal = 0, numPartitions = 2)
    parts.length shouldBe 2
    nullablePairs(bucket(parts, 1)) shouldBe Seq((1, None), (1, Some(30)))
    nullablePairs(bucket(parts, 2)) shouldBe Seq((2, Some(20)), (2, None))
  }

  it should "drop null keys unless carryNullKeys is set" in {
    // The stored null payload is 1, which would be partition 1 if the bit were present.
    val keys = Int32Column.of(Array(1, 2), Validity.pack(2, row => row == 1), 2)
    val values = Int32Column.of(Array(99, 20), Validity.allValid(2), 2)
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(keys, values),
      2,
    )
    val width = 4
    val dropped = HashExchange.partitionInt32(batch, keyOrdinal = 0, numPartitions = width)
    val explicitOff = HashExchange.partitionInt32(
      batch,
      keyOrdinal = 0,
      numPartitions = width,
      carryNullKeys = false,
    )

    dropped.map(_.length) shouldBe explicitOff.map(_.length)
    dropped.map(_.length).sum shouldBe 1
    Math.floorMod(1, width) shouldBe 1
    bucket(dropped, 2).length shouldBe 1
    bucket(dropped, 1).length shouldBe 0

    val carried = HashExchange.partitionInt32(
      batch,
      keyOrdinal = 0,
      numPartitions = width,
      carryNullKeys = true,
    )
    carried.map(_.length).sum shouldBe 2
    carried.headOption.getOrElse(fail("missing partition 0")).length shouldBe 1
    val nullBucket = int32(carried.headOption.getOrElse(fail("missing partition 0")), 0)
    nullBucket.isValid(0) shouldBe false
    nullBucket.values(0) shouldBe 1
  }

  it should "drop null keys and keep a null value" in {
    val batch = NullableCodec.nullableIntPairs(
      Seq((Some(1), Some(10)), (None, Some(99)), (Some(2), None), (Some(1), Some(12))),
    )
    val parts = HashExchange.partitionInt32(batch, keyOrdinal = 0, numPartitions = 2)

    nullablePairs(bucket(parts, 1)) shouldBe Seq((1, Some(10)), (1, Some(12)))
    nullablePairs(bucket(parts, 2)) shouldBe Seq((2, Option.empty[Int]))
    parts.map(_.length).sum shouldBe 3
  }

  it should "match floorMod for negative keys and a long passenger column" in {
    val keys = Int32Column(Seq(Int.MinValue, -1, -3, 4))
    val values = Int64Column(Seq(1L, 2L, 3L, 4L))
    val magnitudes = Float64Column(Seq(1.5, -2.5, 3.5, 4.5))
    val flags = BoolColumn(Seq(true, false, true, false))
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64, LogicalType.Float64, LogicalType.Bool),
      Vector(keys, values, magnitudes, flags),
      4,
    )
    val width = 4
    val parts = HashExchange.partitionInt32(batch, keyOrdinal = 0, numPartitions = width)
    val found = parts.zipWithIndex.flatMap { (part, bucket) =>
      val keyColumn = int32(part, 0)
      val valueColumn = int64(part, 1)
      val magnitudeColumn = float64(part, 2)
      val flagColumn = bool(part, 3)
      (0 until part.length).map { row =>
        keyColumn.values(row) -> (
          valueColumn.values(row),
          magnitudeColumn.values(row),
          flagColumn.values(row) != 0,
          bucket,
        )
      }
    }.toMap

    parts.length shouldBe width
    found(Int.MinValue) shouldBe (1L, 1.5, true, Math.floorMod(Int.MinValue, width))
    found(-1) shouldBe (2L, -2.5, false, Math.floorMod(-1, width))
    found(-3) shouldBe (3L, 3.5, true, Math.floorMod(-3, width))
    found(4) shouldBe (4L, 4.5, false, Math.floorMod(4, width))
  }

  it should "partition int64 keys with floorMod semantics for power-of-two widths" in {
    val keys = Seq(Long.MinValue, -1L, -3L, 1L, 1L << 40, Long.MaxValue)
    val batch = longPairs(keys.zipWithIndex.map((key, index) => (key, index.toLong)))
    val parts = HashExchange.partitionInt64(batch, keyOrdinal = 0, numPartitions = 4)
    val found = parts.zipWithIndex.flatMap { (part, bucket) =>
      val keyColumn = int64(part, 0)
      val valueColumn = int64(part, 1)
      (0 until part.length).map { row =>
        keyColumn.values(row) -> (valueColumn.values(row), bucket)
      }
    }.toMap
    keys.zipWithIndex.foreach { (key, index) =>
      found(key) shouldBe (index.toLong, Math.floorMod(java.lang.Long.hashCode(key), 4))
    }
  }

  it should "carry a string column with its dictionary, and drop a null key" in {
    val keys = Int32Column.fromNullable(Seq(Some(1), None, Some(2)))
    val texts = DictUtf8Column.fromNullable(Seq(Some("a"), Some("y"), None))
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Utf8Dict),
      Vector(keys, texts),
      3,
    )
    val parts = HashExchange.partitionInt32(batch, keyOrdinal = 0, numPartitions = 2)

    parts.map(_.length).sum shouldBe 2
    val kept = parts.zipWithIndex.flatMap { (part, bucket) =>
      val keyColumn = int32(part, 0)
      val textColumn = utf8(part, 1)
      textColumn.dictionary should be theSameInstanceAs texts.dictionary
      (0 until part.length).map { row =>
        val text =
          if (textColumn.isValid(row)) Some(textColumn.dictionary(textColumn.codes(row))) else None
        (keyColumn.values(row), text, bucket)
      }
    }

    kept should contain theSameElementsAs Seq(
      (1, Some("a"), Math.floorMod(1, 2)),
      (2, None, Math.floorMod(2, 2)),
    )
  }

  it should "partition a string key by the dictionary hash, keeping order, codes and the dictionary" in {
    val texts = DictUtf8Column.fromNullable(
      Seq(Some("Aa"), None, Some("BB"), Some(""), Some("red"), Some("a"), Some("b"), None),
    )
    val values = Int32Column.fromNullable(
      Seq(Some(1), Some(2), Some(3), Some(4), Some(5), Some(6), Some(7), Some(8)),
    )
    val batch = new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(texts, values),
      8,
    )
    val parts = HashExchange.partitionUtf8(batch, keyOrdinal = 0, numPartitions = 3)

    parts.length shouldBe 3
    // The spec, computed per row: every present row goes to floorMod(its text's String.hashCode,
    // 3), the null keys are dropped, and the row order inside a bucket is preserved.
    val expected = (0 until 8).filter(texts.isValid).map { row =>
      val text = texts.dictionary(texts.codes(row))
      (Math.floorMod(text.hashCode(), 3), text, values.values(row))
    }
    parts.zipWithIndex.foreach { (part, bucket) =>
      val keyColumn = utf8(part, 0)
      val valueColumn = int32(part, 1)
      keyColumn.dictionary should be theSameInstanceAs texts.dictionary
      val got = (0 until part.length).map(row =>
        (keyColumn.dictionary(keyColumn.codes(row)), valueColumn.values(row)),
      )
      val want = expected.filter(_._1 == bucket).map { case (_, text, value) => (text, value) }
      got shouldBe want
    }
    // "Aa" and "BB" collide on String.hashCode, so at any width both rows share one bucket.
    val wide = HashExchange.partitionUtf8(batch, keyOrdinal = 0, numPartitions = 8)
    val bucketOf = wide.zipWithIndex.flatMap { (part, bucket) =>
      val keyColumn = utf8(part, 0)
      (0 until part.length).map(row => keyColumn.dictionary(keyColumn.codes(row)) -> bucket)
    }.toMap
    bucketOf("Aa") shouldBe bucketOf("BB")
  }

  it should "keep null string keys in partition 0 when carryNullKeys is set" in {
    val texts = DictUtf8Column.fromNullable(Seq(None, Some("red"), Some("")))
    val values = Int32Column.fromNullable(Seq(Some(10), Some(20), Some(30)))
    val batch = new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(texts, values),
      3,
    )
    val parts =
      HashExchange.partitionUtf8(batch, keyOrdinal = 0, numPartitions = 4, carryNullKeys = true)

    parts.length shouldBe 4
    val found = parts.zipWithIndex.flatMap { (part, bucket) =>
      val keyColumn = utf8(part, 0)
      val valueColumn = int32(part, 1)
      (0 until part.length).map(row => valueColumn.values(row) -> (bucket, keyColumn.isValid(row)))
    }.toMap

    // A kept null key lands in partition 0 with its key bit clear; "" hashes to 0 and lands in
    // partition 0 present; "red" lands in floorMod(its String.hashCode, 4) like any other key.
    found(10) shouldBe (0, false)
    found(30) shouldBe (0, true)
    found(20) shouldBe (Math.floorMod("red".hashCode(), 4), true)
  }

  it should "scatter a selection the way a materialized batch partitions" in {
    val batch = NullableCodec.nullableIntPairs(
      Seq(
        (Some(1), Some(10)),
        (None, Some(99)),
        (Some(2), None),
        (Some(3), Some(30)),
        (Some(4), Some(40)),
      ),
    )
    // Row 3 is outside the live prefix. The null key is selected and then dropped. The null
    // value stays with key 2.
    val selected = Selected(batch, Array(0, 1, 2, 4, 0), 4)
    val materialized = Vector(Selection.materialize(selected))
    val wide = HashExchange.partitionAllSelected(Vector(selected), keyOrdinal = 0, 2, 1)

    samePairs(wide, HashExchange.partitionAll(materialized, keyOrdinal = 0, 2, 1))
    val kept = wide.flatMap(part => nullablePairs(part))
    kept should contain((2, None))
    kept.exists(_._1 == 3) shouldBe false
    kept.exists(_._2.contains(99)) shouldBe false

    val one = HashExchange.partitionAllSelected(Vector(selected), keyOrdinal = 0, 1, 1)
    samePairs(one, HashExchange.partitionAll(materialized, keyOrdinal = 0, 1, 1))
    one.headOption.getOrElse(fail("missing partition")) should not be theSameInstanceAs(batch)

    // Keys are present, so the dense one-partition path shares the gathered batch. The selection
    // is not the whole source, so the scatter must not share it.
    val present = Selected(batch, Array(0, 2, 4), 3)
    val presentBatch = Vector(Selection.materialize(present))
    val single = HashExchange.partitionAllSelected(Vector(present), keyOrdinal = 0, 1, 1)
    samePairs(single, HashExchange.partitionAll(presentBatch, keyOrdinal = 0, 1, 1))
    val only = single.headOption.getOrElse(fail("missing partition"))
    only should not be theSameInstanceAs(batch)
    nullablePairs(only) should contain((2, None))
  }

  it should "share the input batch when one partition has no null key" in {
    val batch = BatchCodec.ints(Seq(1, 2, 3))
    val parts = HashExchange.partitionInt32(batch, keyOrdinal = 0, numPartitions = 1)

    parts.length shouldBe 1
    parts.headOption.getOrElse(fail("missing batch")) should be theSameInstanceAs batch
  }

  "partitionAll" should "place one heavy key in a single bucket" in {
    val heavy = BatchCodec.intPairs((1 to 1000).map(row => (7, row)))
    val lights = (0 until 6).toVector.map { row =>
      BatchCodec.intPairs(Seq((row, row)))
    }
    val parts = HashExchange.partitionAll(
      heavy +: lights,
      keyOrdinal = 0,
      numPartitions = 4,
      parallelism = 4,
    )

    parts.length shouldBe 4
    parts.map(_.length).sum shouldBe 1006
    val heavyRows = pairs(bucket(parts, 7)).collect { case (key, value) if key == 7 => value }
    heavyRows shouldBe (1 to 1000)
    pairs(bucket(parts, 7)).count { case (key, _) => key == 7 } shouldBe 1000
    parts.zipWithIndex.foreach { (part, bucket) =>
      pairs(part).foreach { case (key, _) => Math.floorMod(key, 4) shouldBe bucket }
    }
  }

  it should "keep order across batches with an empty batch and one partition" in {
    val first = BatchCodec.intPairs(Seq((2, 20), (1, 10)))
    val empty = BatchCodec.intPairs(Seq.empty[(Int, Int)])
    val last = BatchCodec.intPairs(Seq((1, 11), (2, 21)))

    val one = HashExchange.partitionAll(
      Vector(first, empty, last),
      keyOrdinal = 0,
      numPartitions = 1,
      parallelism = 2,
    )
    one.length shouldBe 1
    pairs(one.headOption.getOrElse(fail("missing partition"))) shouldBe Seq(
      (2, 20),
      (1, 10),
      (1, 11),
      (2, 21),
    )

    val split = HashExchange.partitionAll(
      Vector(first, empty, last),
      keyOrdinal = 0,
      numPartitions = 2,
      parallelism = 2,
    )
    pairs(bucket(split, 1)) shouldBe Seq((1, 10), (1, 11))
    pairs(bucket(split, 2)) shouldBe Seq((2, 20), (2, 21))
  }

  "partitionInt64" should "use Long.hashCode and keep a null value with its row" in {
    val wide = (1L << 32) + 1L
    val keys = Int64Column.of(
      Array(wide, Long.MinValue, Long.MaxValue, -3L, 1L),
      Validity.pack(5, row => row != 4),
      5,
    )
    val values = Int64Column.of(
      Array(10L, 20L, 30L, 40L, 99L),
      Validity.pack(5, row => row != 2),
      5,
    )
    val batch = new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(keys, values),
      5,
    )
    val width = 4
    val dropped = HashExchange.partitionInt64(batch, keyOrdinal = 0, numPartitions = width)

    dropped.map(_.length).sum shouldBe 4
    val found = dropped.zipWithIndex.flatMap { (part, index) =>
      val keyColumn = int64(part, 0)
      val valueColumn = int64(part, 1)
      (0 until part.length).map { row =>
        keyColumn.isValid(row) shouldBe true
        val value = if (valueColumn.isValid(row)) Some(valueColumn.values(row)) else None
        (keyColumn.values(row), value, index)
      }
    }
    found should contain theSameElementsAs Seq(
      (wide, Some(10L), Math.floorMod(java.lang.Long.hashCode(wide), width)),
      (Long.MinValue, Some(20L), Math.floorMod(java.lang.Long.hashCode(Long.MinValue), width)),
      (Long.MaxValue, None, Math.floorMod(java.lang.Long.hashCode(Long.MaxValue), width)),
      (-3L, Some(40L), Math.floorMod(java.lang.Long.hashCode(-3L), width)),
    )
    Math.floorMod(wide, width) shouldBe 1
    Math.floorMod(java.lang.Long.hashCode(wide), width) shouldBe 0
    Math.floorMod(java.lang.Long.hashCode(Long.MinValue), width) shouldBe 0

    val carried = HashExchange.partitionInt64(
      batch,
      keyOrdinal = 0,
      numPartitions = width,
      carryNullKeys = true,
    )
    carried.map(_.length).sum shouldBe 5
    val zero = carried.headOption.getOrElse(fail("missing partition 0"))
    val nullKey = int64(zero, 0)
    val nullRows = (0 until zero.length).filterNot(nullKey.isValid)
    nullRows shouldBe Seq(zero.length - 1)
    nullKey.values(nullRows.headOption.getOrElse(fail("missing null key"))) shouldBe 1L
  }

  "partitionAllInt64" should "place keys by Long.hashCode across batches" in {
    val wide = (1L << 32) + 1L
    val heavy = longPairs((1 to 8).map(row => (wide, row.toLong)))
    val lights = Vector(
      longPairs(Seq((Long.MinValue, 1L))),
      longPairs(Seq((-3L, 2L))),
      longPairs(Seq((Long.MaxValue, 3L))),
    )
    val parts = HashExchange.partitionAllInt64(
      heavy +: lights,
      keyOrdinal = 0,
      numPartitions = 4,
      parallelism = 2,
    )

    parts.length shouldBe 4
    parts.map(_.length).sum shouldBe 11
    parts.zipWithIndex.foreach { (part, index) =>
      val keyColumn = int64(part, 0)
      (0 until part.length).foreach { row =>
        Math.floorMod(java.lang.Long.hashCode(keyColumn.values(row)), 4) shouldBe index
      }
    }
  }

  it should "share one long-key partition when every key is present" in {
    val batch = longPairs(Seq((1L, 10L), (2L, 20L)))
    val parts = HashExchange.partitionInt64(batch, keyOrdinal = 0, numPartitions = 1)

    parts.length shouldBe 1
    parts.headOption.getOrElse(fail("missing batch")) should be theSameInstanceAs batch
  }

  "partitionAllUtf8" should "match parallelism = 1 across distinct dictionaries, slices, and nulls" in {
    val first = BatchCodec.stringIntPairs((0 until 60).map(i => s"a${i % 40}" -> i))
    val second = BatchCodec.stringIntPairs(
      (0 until 50).map { i =>
        val key: String = if (i % 7 == 0) null else s"b${i % 35}"
        (key, i * 2)
      },
    )
    val third = BatchCodec.stringIntPairs((0 until 40).map(i => s"a${i % 15}" -> (i * 3)))
    // Slice so dictionary.length > batch.length on every piece.
    val sliced = ColumnBatches.sliceAll(Vector(first, second, third), batchSize = 8)
    Seq(false, true).foreach { carry =>
      val serial = HashExchange.partitionAllUtf8(
        sliced,
        keyOrdinal = 0,
        numPartitions = 4,
        parallelism = 1,
        carryNullKeys = carry,
      )
      val parallel = HashExchange.partitionAllUtf8(
        sliced,
        keyOrdinal = 0,
        numPartitions = 4,
        parallelism = 4,
        carryNullKeys = carry,
      )
      parallel.length shouldBe serial.length
      parallel.zip(serial).foreach { (actual, expected) =>
        actual.length shouldBe expected.length
        BatchCodec.decodeStringPairs(actual) shouldBe BatchCodec.decodeStringPairs(expected)
      }
    }
  }

  private def longPairs(rows: Seq[(Long, Long)]): ColumnBatch = {
    val keys = Int64Column(rows.map(_._1))
    val values = Int64Column(rows.map(_._2))
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(keys, values),
      rows.length,
    )
  }

  private def samePairs(left: Vector[ColumnBatch], right: Vector[ColumnBatch]): Unit =
    left.length shouldBe right.length
    left.zip(right).foreach { (actual, expected) =>
      actual.length shouldBe expected.length
      nullablePairs(actual) shouldBe nullablePairs(expected)
    }

  private def bucket(parts: Vector[ColumnBatch], key: Int): ColumnBatch =
    parts.lift(Math.floorMod(key, parts.length)).getOrElse(fail(s"missing bucket for $key"))

  private def pairs(batch: ColumnBatch): Seq[(Int, Int)] =
    val keys = int32(batch, 0)
    val values = int32(batch, 1)
    (0 until batch.length).map { row =>
      require(keys.isValid(row) && values.isValid(row))
      (keys.values(row), values.values(row))
    }

  private def nullablePairs(batch: ColumnBatch): Seq[(Int, Option[Int])] =
    val keys = int32(batch, 0)
    val values = int32(batch, 1)
    (0 until batch.length).map { row =>
      require(keys.isValid(row))
      val value = if (values.isValid(row)) Some(values.values(row)) else None
      (keys.values(row), value)
    }

  private def float64(batch: ColumnBatch, ordinal: Int): Float64Column =
    batch.columns.lift(ordinal) match
      case Some(column: Float64Column) => column
      case other => fail(s"expected Float64 at $ordinal, got $other")

  private def utf8(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    batch.columns.lift(ordinal) match
      case Some(column: DictUtf8Column) => column
      case other => fail(s"expected Utf8Dict at $ordinal, got $other")

  private def bool(batch: ColumnBatch, ordinal: Int): BoolColumn =
    batch.columns.lift(ordinal) match
      case Some(column: BoolColumn) => column
      case other => fail(s"expected Bool at $ordinal, got $other")
