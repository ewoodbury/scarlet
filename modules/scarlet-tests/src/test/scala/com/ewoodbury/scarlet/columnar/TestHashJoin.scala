package com.ewoodbury.scarlet.columnar
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.BatchColumns.int32
import com.ewoodbury.scarlet.execution.ConfLifecycleNoClear

class TestHashJoin
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  "inner join" should "match the row-path join, including duplicate keys" in {
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val buildRows = Seq((1, 10), (1, 11), (2, 20), (4, 1), (Int.MinValue, 7), (0, -1))
    val probeRows = Seq((1, 100), (3, 30), (2, 200), (1, 101), (0, 5), (Int.MinValue, 8))
    val fromEngine = DatasetPlans
      .fromIterable(buildRows, 4)
      .join(DatasetPlans.fromIterable(probeRows, 3))
      .collect()
      .map { case (key, (buildValue, probeValue)) => (key, Some(buildValue), Some(probeValue)) }
      .toSeq
      .sorted

    val joined = join(
      pairs(buildRows.map { case (key, value) => (Some(key), Some(value)) }),
      pairs(probeRows.map { case (key, value) => (Some(key), Some(value)) }),
    )

    sorted(joined) shouldBe fromEngine
  }

  it should "match the row-path join across collisions and duplicate keys" in {
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val buildRows = (0 until 3000).map { row =>
      val key = if (row % 17 == 0) row % 64 else row * 31
      (key, row)
    }
    val probeRows = (0 until 3000).map { row =>
      val key = if (row % 13 == 0) row % 64 else row * 17
      (key, -row)
    }
    val fromEngine = DatasetPlans
      .fromIterable(buildRows, 4)
      .join(DatasetPlans.fromIterable(probeRows, 4))
      .collect()
      .map { case (key, (buildValue, probeValue)) => (key, Some(buildValue), Some(probeValue)) }
      .toSeq
      .sorted

    sorted(
      join(
        pairs(buildRows.map { case (key, value) => (Some(key), Some(value)) }),
        pairs(probeRows.map { case (key, value) => (Some(key), Some(value)) }),
      ),
    ) shouldBe fromEngine
  }

  it should "walk the build chain newest-first, a kernel detail and not a public contract" in {
    val buildRows = Seq(
      (Some(1), Some(10)),
      (Some(2), Some(20)),
      (Some(1), Some(11)),
      (Some(1), Some(12)),
    )
    val probeRows = Seq((Some(2), Some(200)), (Some(1), Some(100)), (Some(2), Some(201)))

    inOrder(join(pairs(buildRows), pairs(probeRows))) shouldBe Seq(
      (2, Some(20), Some(200)),
      (1, Some(12), Some(100)),
      (1, Some(11), Some(100)),
      (1, Some(10), Some(100)),
      (2, Some(20), Some(201)),
    )
  }

  it should "preserve null values and drop null keys" in {
    val buildRows =
      Seq((Some(1), Some(10)), (Some(1), None), (None, Some(99)), (Some(2), Some(20)))
    val probeRows = Seq((Some(1), None), (None, Some(7)), (Some(3), Some(3)))

    val expected: Seq[(Int, Option[Int], Option[Int])] = Seq(
      (1, None, None),
      (1, Some(10), None),
    )
    sorted(join(pairs(buildRows), pairs(probeRows))) shouldBe expected.sorted
  }

  it should "grow the output and keep value validity past a bitmap word" in {
    val buildRows = (0 until 80).map { row =>
      (Some(1), if (row == 9) None else Some(row))
    }
    val joined = join(pairs(buildRows), pairs(Seq((Some(1), Some(7)))))

    joined.length shouldBe 80
    val ordered = inOrder(joined)
    ordered.map(_._3).distinct shouldBe Seq(Some(7))
    ordered.map(_._2) shouldBe (79 to 0 by -1).map { row =>
      if (row == 9) None else Some(row)
    }
  }

  it should "copy ten present matches at one and four partitions" in {
    val build = (0 until 40).flatMap { key =>
      (0 until 10).map(copy => (Some(key), Some(copy)))
    }
    val probe = (0 until 40).flatMap { key =>
      Seq((Some(key), Some(100)), (Some(key), Some(101)))
    }
    val expected = rowJoin(build, probe)
    val once = join(pairs(build), pairs(probe))

    sorted(once) shouldBe expected
    inOrder(join(pairs(build), pairs(Seq((Some(0), Some(5)), (Some(0), Some(6))))))
      .map(_._2) shouldBe
      (9 to 0 by -1).map(Some(_)) ++ (9 to 0 by -1).map(Some(_))
    Seq(0, 1, 2).foreach { ordinal =>
      int32(once, ordinal).values.length shouldBe once.length
    }
    Seq(1, 4).foreach { parts =>
      val joined = ColumnPipeline.innerJoin(
        Vector(pairs(build)),
        Vector(pairs(probe)),
        numPartitions = parts,
        parallelism = 2,
        batchSize = 16,
      )
      sortedBatches(joined) shouldBe expected
    }
  }

  it should "double a dense chain and keep the grown capacity" in {
    val count = 80
    val slots = new JoinSlots(count, Long.MaxValue)
    (0 until count).foreach(row => slots.insert(1, row))
    val written = JoinWrite.writeGrouped(
      slots,
      Array.tabulate(count)(identity),
      Int32Column.of(Array(1), Validity.allValid(1), 1),
      Int32Column.of(Array(7), Validity.allValid(1), 1),
      reserved = 8,
    )

    written.length shouldBe count
    Seq(0, 1, 2).foreach { ordinal =>
      val column = int32(written, ordinal)
      column.values.length shouldBe 128
      column.validity.capacity shouldBe 128
      column.validity.isValid(count) shouldBe false
      column.isValid(0) shouldBe true
    }
    inOrder(written).map(_._2) shouldBe (count - 1 to 0 by -1).map(Some(_))
    inOrder(written).map(_._3).distinct shouldBe Seq(Some(7))
  }

  it should "emit nothing when duplicate build keys miss the probe" in {
    val build = pairs(Seq((Some(1), Some(10)), (Some(1), Some(11))))
    join(build, pairs(Seq((Some(2), Some(3))))).length shouldBe 0
  }

  it should "return an empty batch when a side is empty or nothing matches" in {
    val build = pairs(Seq((Some(1), Some(1))))
    val probe = pairs(Seq((Some(2), Some(2))))
    val empty = pairs(Seq.empty)

    join(empty, build).length shouldBe 0
    join(build, empty).length shouldBe 0
    sorted(join(build, probe)) shouldBe Seq.empty[(Int, Option[Int], Option[Int])]
  }

  it should "not read past the live length" in {
    val buildKeys = Int32Column.of(Array(1, 1), Validity.allValid(2), 2)
    val buildValues = Int32Column.of(Array(10, 11), Validity.allValid(2), 2)
    val probeKeys = Int32Column.of(Array(1, 9), Validity.allValid(2), length = 1)
    val probeValues = Int32Column.of(Array(100, 999), Validity.allValid(2), length = 1)
    val build = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(buildKeys, buildValues),
      2,
    )
    val probe = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(probeKeys, probeValues),
      1,
    )

    inOrder(join(build, probe)).map(_._2) shouldBe Seq(Some(11), Some(10))
  }

  it should "match a row join at one and four partitions, including ten matches" in {
    val build = (0 until 40).flatMap { key =>
      (0 until 10).map(copy => (Some(key), Some(copy)))
    } ++ Seq((None, Some(1)), (Some(1), None))
    val probe = (0 until 40).map(key => (Some(key), Some(1000 + key))) ++ Seq(
      (None, Some(7)),
      (Some(99), Some(8)),
      (Some(1), None),
    )
    val expected = rowJoin(build, probe)

    sorted(join(pairs(build), pairs(probe))) shouldBe expected
    Seq(1, 4).foreach { parts =>
      val joined = ColumnPipeline.innerJoin(
        Vector(pairs(build)),
        Vector(pairs(probe)),
        numPartitions = parts,
        parallelism = 2,
        batchSize = 16,
      )
      sortedBatches(joined) shouldBe expected
    }
    // Ten build copies of key 0, plus the extra null value on key 1 only.
    expected.count(_._1 == 0) shouldBe 10
  }

  it should "return an empty batch for an empty side at one and four partitions" in {
    val build = pairs(Seq((Some(1), Some(1))))
    val empty = pairs(Seq.empty)
    Seq(1, 4).foreach { parts =>
      val noBuild = ColumnPipeline.innerJoin(
        Vector(empty),
        Vector(build),
        numPartitions = parts,
        parallelism = 1,
        batchSize = 8,
      )
      val noProbe = ColumnPipeline.innerJoin(
        Vector(build),
        Vector(empty),
        numPartitions = parts,
        parallelism = 1,
        batchSize = 8,
      )
      noBuild.map(_.length).sum shouldBe 0
      noProbe.map(_.length).sum shouldBe 0
    }
  }

  it should "rehash once the distinct keys pass the initial capacity" in {
    val lead = Seq((Some(7), Some(10)), (Some(7), Some(11)), (Some(7), Some(12)))
    val rest = (0 until 2049).filterNot(_ == 7).map(key => (Some(key), Some(key)))
    val buildRows = lead ++ rest
    val probeRows = Seq((Some(7), Some(100))) ++ rest.map { case (key, _) => (key, Some(-1)) }
    val build = pairs(buildRows)
    val probe = pairs(probeRows)

    sorted(join(build, probe)) shouldBe rowJoin(buildRows, probeRows)
    inOrder(join(build, pairs(Seq((Some(7), Some(100)))))) shouldBe Seq(
      (7, Some(12), Some(100)),
      (7, Some(11), Some(100)),
      (7, Some(10), Some(100)),
    )
    val slots = HashJoin.innerSlotCount(HashJoin.JoinSide(build, key = 0, value = 1))
    slots should be > HashJoin.InitialBuildSlots
    slots shouldBe ColumnHash.tableSize(buildRows.size)
  }

  it should "keep a duplicate-heavy build near its distinct keys" in {
    val rows = 50000
    val distinct = 40
    val build = pairs((0 until rows).map(row => (Some(row % distinct), Some(row))))
    val side = HashJoin.JoinSide(build, key = 0, value = 1)
    val slots = HashJoin.innerSlotCount(side)

    slots shouldBe HashJoin.InitialBuildSlots
    slots should be < rows / 10
    slots should be < ColumnHash.tableSize(rows) / 8

    val estimate = HashJoin.retainedBuildBytes(rows)
    HashJoin.retainedAt(rows, slots) should be < estimate
    val refused = intercept[IllegalStateException] {
      HashJoin.openInt32(Vector(side), estimate - 1L)
    }
    refused.getMessage shouldBe
      s"broadcast build table retains about $estimate bytes for $rows rows, above the budget of ${estimate - 1} bytes"

    val table = HashJoin.openInt32(Vector(side), estimate)
    table.slotCount shouldBe slots
    table.buildRows shouldBe rows
  }

  it should "accept a unique build that grows up to the row-count budget" in {
    val rows = 3000
    val build = pairs((0 until rows).map(row => (Some(row), Some(row))))
    val side = HashJoin.JoinSide(build, key = 0, value = 1)
    val estimate = HashJoin.retainedBuildBytes(rows)
    val table = HashJoin.openInt32(Vector(side), estimate)

    table.slotCount shouldBe ColumnHash.tableSize(rows)
    table.slotCount should be > HashJoin.InitialBuildSlots
    table.buildRows shouldBe rows
  }

  it should "keep a tiny unique build at the pre-sized table" in {
    val rows = 10
    val build = pairs((0 until rows).map(row => (Some(row), Some(row))))
    HashJoin.innerSlotCount(HashJoin.JoinSide(build, key = 0, value = 1)) shouldBe
      ColumnHash.tableSize(rows)
  }

  it should "scatter an all-absent payload column as nulls" in {
    val schema = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int32),
      ColumnField("s", ColumnKind.Utf8),
    )
    def batch(keys: Array[Int]): ColumnBatch =
      val absent = Validity.pack(keys.length, _ => false)
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Utf8Dict),
        Vector(
          Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
          Int32Column.of(new Array[Int](keys.length), absent, keys.length),
          DictUtf8Column.of(Array.empty[String], new Array[Int](keys.length), absent, keys.length),
        ),
        keys.length,
      )
    val (fields, parts) =
      WideJoin.hash(
        Seq(batch(Array(1, 2, 3))),
        Seq(batch(Array(1, 2))),
        schema,
        schema,
        0,
        0,
        2,
        EngineConfig.get,
      )
    fields shouldBe Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int32),
      ColumnField("s", ColumnKind.Utf8),
      ColumnField("v", ColumnKind.Int32),
      ColumnField("s", ColumnKind.Utf8),
    )
    val joined = parts.filter(_.length > 0)
    joined.iterator.map(_.length.toLong).sum shouldBe 2L
    joined.foreach { part =>
      (0 until part.length).foreach { row =>
        ColumnKernel.columnAt(part, 0).isValid(row) shouldBe true
        (1 until 5).foreach { ordinal =>
          ColumnKernel.columnAt(part, ordinal).isValid(row) shouldBe false
        }
      }
    }
  }

  it should "share all-absent arrays across scattered join columns with uneven parts" in {
    val schema = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("i1", ColumnKind.Int32),
      ColumnField("i2", ColumnKind.Int32),
      ColumnField("s1", ColumnKind.Utf8),
      ColumnField("s2", ColumnKind.Utf8),
      ColumnField("l1", ColumnKind.Int64),
      ColumnField("l2", ColumnKind.Int64),
    )
    def batch(keys: Array[Int]): ColumnBatch =
      val absent = Validity.pack(keys.length, _ => false)
      new ColumnBatch(
        Vector(
          LogicalType.Int32,
          LogicalType.Int32,
          LogicalType.Int32,
          LogicalType.Utf8Dict,
          LogicalType.Utf8Dict,
          LogicalType.Int64,
          LogicalType.Int64,
        ),
        Vector(
          Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
          Int32Column.of(new Array[Int](keys.length), absent, keys.length),
          Int32Column.of(new Array[Int](keys.length), absent, keys.length),
          DictUtf8Column.of(Array.empty[String], new Array[Int](keys.length), absent, keys.length),
          DictUtf8Column.of(Array.empty[String], new Array[Int](keys.length), absent, keys.length),
          Int64Column.of(new Array[Long](keys.length), absent, keys.length),
          Int64Column.of(new Array[Long](keys.length), absent, keys.length),
        ),
        keys.length,
      )
    def int32(part: ColumnBatch, ordinal: Int): Int32Column =
      ColumnKernel.columnAt(part, ordinal) match
        case column: Int32Column => column
        case other => fail(s"expected Int32 at $ordinal, got ${other.logicalType}")
    def int64(part: ColumnBatch, ordinal: Int): Int64Column =
      ColumnKernel.columnAt(part, ordinal) match
        case column: Int64Column => column
        case other => fail(s"expected Int64 at $ordinal, got ${other.logicalType}")
    def utf8(part: ColumnBatch, ordinal: Int): DictUtf8Column =
      ColumnKernel.columnAt(part, ordinal) match
        case column: DictUtf8Column => column
        case other => fail(s"expected Utf8 at $ordinal, got ${other.logicalType}")
    val (_, parts) =
      WideJoin.hash(
        Seq(batch(Array(1, 2, 3))),
        Seq(batch(Array(1, 2, 3))),
        schema,
        schema,
        0,
        0,
        2,
        EngineConfig.get,
      )
    val joined = parts.filter(_.length > 0)
    joined.map(_.length).toSet shouldBe Set(1, 2)
    joined.foreach { part =>
      ColumnKernel.columnAt(part, 0).validity.capacity shouldBe part.length
      (1 until part.columns.length).foreach { ordinal =>
        ColumnKernel.columnAt(part, ordinal).validity.capacity shouldBe 2
      }
      (0 until part.length).foreach { row =>
        ColumnKernel.columnAt(part, 0).isValid(row) shouldBe true
        (1 until part.columns.length).foreach { ordinal =>
          ColumnKernel.columnAt(part, ordinal).isValid(row) shouldBe false
        }
      }
      val probeValidity = ColumnKernel.columnAt(part, 1).validity
      val buildValidity = ColumnKernel.columnAt(part, 7).validity
      (1 to 6).foreach { ordinal =>
        (ColumnKernel.columnAt(part, ordinal).validity eq probeValidity) shouldBe true
      }
      (7 to 12).foreach { ordinal =>
        (ColumnKernel.columnAt(part, ordinal).validity eq buildValidity) shouldBe true
      }
      (int32(part, 1).values eq int32(part, 2).values) shouldBe true
      (utf8(part, 3).codes eq utf8(part, 4).codes) shouldBe true
      (int64(part, 5).values eq int64(part, 6).values) shouldBe true
      (int32(part, 7).values eq int32(part, 8).values) shouldBe true
      (utf8(part, 9).codes eq utf8(part, 10).codes) shouldBe true
      (int64(part, 11).values eq int64(part, 12).values) shouldBe true
    }
  }

  it should "share all-absent arrays when gather copies join payloads" in {
    val schema = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("i1", ColumnKind.Int32),
      ColumnField("i2", ColumnKind.Int32),
      ColumnField("s1", ColumnKind.Utf8),
      ColumnField("s2", ColumnKind.Utf8),
    )
    def batch(keys: Array[Int]): ColumnBatch =
      val absent = Validity.pack(keys.length, _ => false)
      new ColumnBatch(
        Vector(
          LogicalType.Int32,
          LogicalType.Int32,
          LogicalType.Int32,
          LogicalType.Utf8Dict,
          LogicalType.Utf8Dict,
        ),
        Vector(
          Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
          Int32Column.of(new Array[Int](keys.length), absent, keys.length),
          Int32Column.of(new Array[Int](keys.length), absent, keys.length),
          DictUtf8Column.of(Array.empty[String], new Array[Int](keys.length), absent, keys.length),
          DictUtf8Column.of(Array.empty[String], new Array[Int](keys.length), absent, keys.length),
        ),
        keys.length,
      )
    def int32(part: ColumnBatch, ordinal: Int): Int32Column =
      ColumnKernel.columnAt(part, ordinal) match
        case column: Int32Column => column
        case other => fail(s"expected Int32 at $ordinal, got ${other.logicalType}")
    def utf8(part: ColumnBatch, ordinal: Int): DictUtf8Column =
      ColumnKernel.columnAt(part, ordinal) match
        case column: DictUtf8Column => column
        case other => fail(s"expected Utf8 at $ordinal, got ${other.logicalType}")
    val (_, parts) =
      WideJoin.hash(
        Seq(batch(Array(1, 1, 2))),
        Seq(batch(Array(1, 2, 3))),
        schema,
        schema,
        0,
        0,
        2,
        EngineConfig.get,
      )
    val joined = parts.filter(_.length > 0)
    joined.map(_.length).toSet shouldBe Set(1, 2)
    joined.foreach { part =>
      (0 until part.columns.length).foreach { ordinal =>
        ColumnKernel.columnAt(part, ordinal).validity.capacity should be >= part.length
      }
      (0 until part.length).foreach { row =>
        ColumnKernel.columnAt(part, 0).isValid(row) shouldBe true
        (1 until part.columns.length).foreach { ordinal =>
          ColumnKernel.columnAt(part, ordinal).isValid(row) shouldBe false
        }
      }
      val probeValidity = ColumnKernel.columnAt(part, 1).validity
      val buildValidity = ColumnKernel.columnAt(part, 5).validity
      (1 to 4).foreach { ordinal =>
        (ColumnKernel.columnAt(part, ordinal).validity eq probeValidity) shouldBe true
      }
      (5 to 8).foreach { ordinal =>
        (ColumnKernel.columnAt(part, ordinal).validity eq buildValidity) shouldBe true
      }
      (int32(part, 1).values eq int32(part, 2).values) shouldBe true
      (utf8(part, 3).codes eq utf8(part, 4).codes) shouldBe true
      (int32(part, 5).values eq int32(part, 6).values) shouldBe true
      (utf8(part, 7).codes eq utf8(part, 8).codes) shouldBe true
    }
  }

  it should "reject a bad ordinal or a non-int key" in {
    val batch = pairs(Seq((Some(1), Some(1))))

    an[IllegalArgumentException] should be thrownBy {
      HashJoin.innerInt32(
        HashJoin.JoinSide(batch, key = 2, value = 0),
        HashJoin.JoinSide(batch, key = 0, value = 1),
      )
    }
    an[IllegalArgumentException] should be thrownBy {
      HashJoin.innerInt32(
        HashJoin.JoinSide(pairs(Seq.empty), key = 2, value = 0),
        HashJoin.JoinSide(batch, key = 0, value = 1),
      )
    }
    an[IllegalArgumentException] should be thrownBy {
      HashJoin.innerInt32(
        HashJoin.JoinSide(
          new ColumnBatch(Vector(LogicalType.Int64), Vector(Int64Column(Seq(1L))), 1),
          key = 0,
          value = 0,
        ),
        HashJoin.JoinSide(batch, key = 0, value = 1),
      )
    }
  }

  private def rowJoin(
      build: Seq[(Option[Int], Option[Int])],
      probe: Seq[(Option[Int], Option[Int])],
  ): Seq[(Int, Option[Int], Option[Int])] =
    val present = build.collect { case (Some(key), value) => (key, value) }
    val matched = probe.flatMap { case (key, probeValue) =>
      key match
        case None => Seq.empty[(Int, Option[Int], Option[Int])]
        case Some(probeKey) =>
          present.collect {
            case (buildKey, buildValue) if buildKey == probeKey =>
              (probeKey, buildValue, probeValue)
          }
    }
    matched.sorted

  private def sortedBatches(
      batches: Vector[ColumnBatch],
  ): Seq[(Int, Option[Int], Option[Int])] =
    batches.flatMap(inOrder).sorted

  private def join(build: ColumnBatch, probe: ColumnBatch): ColumnBatch =
    HashJoin.innerInt32(
      HashJoin.JoinSide(build, key = 0, value = 1),
      HashJoin.JoinSide(probe, key = 0, value = 1),
    )

  private def pairs(rows: Seq[(Option[Int], Option[Int])]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.fromNullable(rows.map(_._1)),
        Int32Column.fromNullable(rows.map(_._2)),
      ),
      rows.size,
    )

  private def sorted(batch: ColumnBatch): Seq[(Int, Option[Int], Option[Int])] =
    inOrder(batch).sorted

  private def inOrder(batch: ColumnBatch): Seq[(Int, Option[Int], Option[Int])] =
    val keys = int32(batch, 0)
    val buildValues = int32(batch, 1)
    val probeValues = int32(batch, 2)
    (0 until batch.length).map { row =>
      val buildValue = if (buildValues.isValid(row)) Some(buildValues.values(row)) else None
      val probeValue = if (probeValues.isValid(row)) Some(probeValues.values(row)) else None
      (keys.values(row), buildValue, probeValue)
    }
