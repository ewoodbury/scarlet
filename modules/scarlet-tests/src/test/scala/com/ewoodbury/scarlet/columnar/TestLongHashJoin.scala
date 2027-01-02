package com.ewoodbury.scarlet.columnar
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.BatchColumns.int64
import com.ewoodbury.scarlet.execution.ConfLifecycleNoClear

class TestLongHashJoin
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  private val wide = 1L << 32
  private val tripleSchema = Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64)

  "inner join" should "match the row-path join, including duplicate keys" in {
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val buildRows = Seq((1L, 10L), (1L, 11L), (2L, 20L), (-4L, 1L), (Long.MinValue, 7L), (0L, -1L))
    val probeRows =
      Seq((1L, 100L), (3L, 30L), (2L, 200L), (1L, 101L), (0L, 5L), (Long.MinValue, 8L))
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

    joined.schema shouldBe tripleSchema
    sorted(joined) shouldBe fromEngine
  }

  it should "not match keys that share a hash code" in {
    // `Long.hashCode` folds the high half, so these two keys share a code and must stay distinct.
    java.lang.Long.hashCode(1L) shouldBe java.lang.Long.hashCode(wide)
    val buildRows = Seq((1L, 10L), (wide, 11L), (wide, 12L))
    val probeRows = Seq((1L, 100L), (wide, 200L), (1L, 101L))
    val joined = join(
      pairs(buildRows.map { case (key, value) => (Some(key), Some(value)) }),
      pairs(probeRows.map { case (key, value) => (Some(key), Some(value)) }),
    )

    sorted(joined) shouldBe Seq(
      (1L, Some(10L), Some(100L)),
      (1L, Some(10L), Some(101L)),
      (wide, Some(12L), Some(200L)),
      (wide, Some(11L), Some(200L)),
    ).sorted
  }

  it should "walk the build chain newest-first, a kernel detail and not a public contract" in {
    val buildRows = Seq(
      (Some(1L), Some(10L)),
      (Some(2L), Some(20L)),
      (Some(1L), Some(11L)),
      (Some(1L), Some(12L)),
    )
    val probeRows = Seq((Some(2L), Some(200L)), (Some(1L), Some(100L)), (Some(2L), Some(201L)))

    inOrder(join(pairs(buildRows), pairs(probeRows))) shouldBe Seq(
      (2L, Some(20L), Some(200L)),
      (1L, Some(12L), Some(100L)),
      (1L, Some(11L), Some(100L)),
      (1L, Some(10L), Some(100L)),
      (2L, Some(20L), Some(201L)),
    )
  }

  it should "match a sparse int-range build key table" in {
    val buildRows = (0 until 200).map { i =>
      (Some(1000L + i.toLong * 10L), Some(i.toLong))
    }
    val probeRows = Seq(
      (Some(1000L), Some(1L)),
      (Some(1005L), Some(2L)),
      (Some(1990L), Some(3L)),
      (Some(2990L), Some(4L)),
    )
    val joined = join(pairs(buildRows), pairs(probeRows))
    sorted(joined) shouldBe Seq(
      (1000L, Some(0L), Some(1L)),
      (1990L, Some(99L), Some(3L)),
      (2990L, Some(199L), Some(4L)),
    ).sorted
    joined.length shouldBe 3
  }

  it should "match int-range build keys and skip out-of-range probe keys" in {
    val buildRows = Seq(
      (Some(1L), Some(10L)),
      (Some(1L), Some(11L)),
      (Some(-4L), Some(20L)),
      (None, Some(99L)),
    )
    val probeRows = Seq(
      (Some(1L), Some(100L)),
      (Some(1L << 32), Some(200L)),
      (Some(Long.MinValue), Some(300L)),
      (Some(-4L), Some(400L)),
      (None, Some(500L)),
    )
    val joined = join(pairs(buildRows), pairs(probeRows))
    sorted(joined) shouldBe Seq(
      (1L, Some(10L), Some(100L)),
      (1L, Some(11L), Some(100L)),
      (-4L, Some(20L), Some(400L)),
    ).sorted
    joined.length shouldBe 3
  }

  it should "preserve null values and drop null keys" in {
    val buildRows = Seq(
      (Some(1L), Some(10L)),
      (Some(1L), None),
      (None, Some(99L)),
      (Some(0L), Some(1L)),
      (Some(2L), Some(20L)),
    )
    val probeRows =
      Seq((Some(1L), None), (None, Some(7L)), (Some(0L), Some(5L)), (Some(3L), Some(3L)))
    val expected: Seq[(Long, Option[Long], Option[Long])] = Seq(
      (1L, None, None),
      (1L, Some(10L), None),
      (0L, Some(1L), Some(5L)),
    )

    val joined = join(pairs(buildRows), pairs(probeRows))
    sorted(joined) shouldBe expected.sorted
    sorted(joined).map(_._2) should not contain Some(99L)
    sorted(joined).map(_._3) should not contain Some(7L)
  }

  it should "grow the output and keep value validity past a bitmap word" in {
    val buildRows = (0 until 80).map { row =>
      (Some(1L), if (row == 9) None else Some(row.toLong))
    }
    val joined = join(pairs(buildRows), pairs(Seq((Some(1L), Some(7L)))))

    joined.length shouldBe 80
    joined.schema shouldBe tripleSchema
    val ordered = inOrder(joined)
    ordered.map(_._3).distinct shouldBe Seq(Some(7L))
    ordered.map(_._2) shouldBe (79 to 0 by -1).map { row =>
      if (row == 9) None else Some(row.toLong)
    }
    // Newest-first puts build row 9, the null value, at output index 70, past the first word.
    int64(joined, 0).isValid(70) shouldBe true
    int64(joined, 1).isValid(64) shouldBe true
    int64(joined, 1).isValid(70) shouldBe false
  }

  it should "return an empty batch when a side is empty or nothing matches" in {
    val build = pairs(Seq((Some(1L), Some(1L))))
    val probe = pairs(Seq((Some(2L), Some(2L))))
    val empty = pairs(Seq.empty)

    join(empty, build).length shouldBe 0
    join(build, empty).length shouldBe 0
    join(empty, empty).schema shouldBe tripleSchema
    sorted(join(build, probe)) shouldBe Seq.empty[(Long, Option[Long], Option[Long])]
  }

  it should "not read past the live length" in {
    val buildKeys = Int64Column.of(Array(1L, 1L), Validity.allValid(2), 2)
    val buildValues = Int64Column.of(Array(10L, 11L), Validity.allValid(2), 2)
    val probeKeys = Int64Column.of(Array(1L, 1L), Validity.allValid(2), length = 1)
    val probeValues = Int64Column.of(Array(100L, 999L), Validity.allValid(2), length = 1)
    val build = new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(buildKeys, buildValues),
      2,
    )
    val probe = new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(probeKeys, probeValues),
      1,
    )

    val joined = join(build, probe)
    joined.length shouldBe 2
    inOrder(joined).map(_._2) shouldBe Seq(Some(11L), Some(10L))
    inOrder(joined).map(_._3) shouldBe Seq(Some(100L), Some(100L))
  }

  it should "reject a bad ordinal or a non-long key" in {
    val batch = pairs(Seq((Some(1L), Some(1L))))

    an[IllegalArgumentException] should be thrownBy {
      LongHashJoin.innerInt64(
        HashJoin.JoinSide(batch, key = 2, value = 0),
        HashJoin.JoinSide(batch, key = 0, value = 1),
      )
    }
    an[IllegalArgumentException] should be thrownBy {
      LongHashJoin.innerInt64(
        HashJoin.JoinSide(pairs(Seq.empty), key = 2, value = 0),
        HashJoin.JoinSide(batch, key = 0, value = 1),
      )
    }
    an[IllegalArgumentException] should be thrownBy {
      LongHashJoin.innerInt64(
        HashJoin.JoinSide(
          new ColumnBatch(Vector(LogicalType.Int32), Vector(Int32Column(Seq(1))), 1),
          key = 0,
          value = 0,
        ),
        HashJoin.JoinSide(batch, key = 0, value = 1),
      )
    }
  }

  "indexed join" should "return build and probe row pairs with null keys and duplicates" in {
    val buildKeys = Int64Column.fromNullable(Seq(Some(1L), None, Some(1L), Some(wide), Some(2L)))
    val probeKeys = Int64Column.fromNullable(
      Seq(Some(1L), Some(3L), None, Some(2L), Some(wide), Some(1L)),
    )
    val (buildAt, probeAt, count) = LongHashJoin.innerIndices(buildKeys, probeKeys)
    count shouldBe 6
    buildAt.take(count).toSeq shouldBe Seq(2, 0, 4, 3, 2, 0)
    probeAt.take(count).toSeq shouldBe Seq(0, 0, 3, 4, 5, 5)
    val (emptyBuild, emptyProbe, emptyCount) =
      LongHashJoin.innerIndices(Int64Column(Seq.empty), probeKeys)
    emptyCount shouldBe 0
    emptyBuild.length shouldBe 0
    emptyProbe.length shouldBe 0
    val (noProbeBuild, noProbeProbe, noProbeCount) =
      LongHashJoin.innerIndices(buildKeys, Int64Column(Seq.empty))
    noProbeCount shouldBe 0
    noProbeBuild.length shouldBe 0
    noProbeProbe.length shouldBe 0
  }

  it should "reuse probe slots for repeated and missing keys" in {
    val buildKeys = Int64Column.fromNullable(Seq(Some(1L), Some(2L), Some(1L)))
    val probeKeys =
      Int64Column.fromNullable(
        Seq(Some(1L), Some(1L), Some(5L), Some(5L), None, Some(2L), Some(2L)),
      )
    val (buildAt, probeAt, count) = LongHashJoin.innerIndices(buildKeys, probeKeys)
    count shouldBe 6
    buildAt.take(count).toSeq shouldBe Seq(2, 0, 2, 0, 1, 1)
    probeAt.take(count).toSeq shouldBe Seq(0, 0, 1, 1, 5, 6)
  }

  it should "match a dense int range, including zero, negatives, and a miss" in {
    val buildKeys = Int64Column.fromNullable(Seq(Some(0L), None, Some(-2L), Some(-2L)))
    val probeKeys =
      Int64Column.fromNullable(Seq(Some(-2L), Some(0L), None, Some(4L), Some(-2L)))
    val (buildAt, probeAt, count) = LongHashJoin.innerIndices(buildKeys, probeKeys)
    count shouldBe 5
    buildAt.take(count).toSeq shouldBe Seq(3, 2, 0, 3, 2)
    probeAt.take(count).toSeq shouldBe Seq(0, 0, 1, 4, 4)
  }

  it should "hash int keys when the range is sparse" in {
    val buildKeys = Int64Column(Seq(0L, 1000000L))
    val probeKeys = Int64Column(Seq(1000000L, 1L, 0L))
    val (buildAt, probeAt, count) = LongHashJoin.innerIndices(buildKeys, probeKeys)
    count shouldBe 2
    buildAt.take(count).toSeq shouldBe Seq(1, 0)
    probeAt.take(count).toSeq shouldBe Seq(0, 2)
  }

  it should "join co-partitioned buckets across four partitions" in {
    val build = BatchCodec.longPairs(Seq((1L, 10L), (wide, 11L), (-4L, 20L), (Long.MinValue, 7L)))
    val probe = BatchCodec.longPairs(Seq((1L, 100L), (wide, 200L), (-4L, 30L), (5L, 40L)))
    val parts = ColumnPipeline.longInnerJoin(
      Vector(build),
      Vector(probe),
      numPartitions = 4,
      parallelism = 2,
      batchSize = 2,
    )

    parts.length shouldBe 4
    parts.zipWithIndex.foreach { (batch, index) =>
      batch.schema shouldBe tripleSchema
      val decoded = BatchCodec.decodeLongTriples(batch)
      decoded.length shouldBe batch.length
      (0 until 3).foreach { ordinal =>
        val column = int64(batch, ordinal)
        (0 until batch.length).foreach(row => column.isValid(row) shouldBe true)
      }
      decoded.foreach { case (key, _) =>
        Math.floorMod(java.lang.Long.hashCode(key), parts.length) shouldBe index
      }
    }
    val rows = parts.flatMap(batch => BatchCodec.decodeLongTriples(batch))
    rows should contain theSameElementsAs Seq(
      (1L, (10L, 100L)),
      (wide, (11L, 200L)),
      (-4L, (20L, 30L)),
    )
    Math.floorMod(java.lang.Long.hashCode(1L), 4) shouldBe Math.floorMod(
      java.lang.Long.hashCode(wide),
      4,
    )
  }

  private def join(build: ColumnBatch, probe: ColumnBatch): ColumnBatch =
    val batch = LongHashJoin.innerInt64(
      HashJoin.JoinSide(build, key = 0, value = 1),
      HashJoin.JoinSide(probe, key = 0, value = 1),
    )
    batch.schema shouldBe tripleSchema
    batch

  private def pairs(rows: Seq[(Option[Long], Option[Long])]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.fromNullable(rows.map(_._1)),
        Int64Column.fromNullable(rows.map(_._2)),
      ),
      rows.size,
    )

  private def sorted(batch: ColumnBatch): Seq[(Long, Option[Long], Option[Long])] =
    inOrder(batch).sorted

  private def inOrder(batch: ColumnBatch): Seq[(Long, Option[Long], Option[Long])] =
    val keys = int64(batch, 0)
    val buildValues = int64(batch, 1)
    val probeValues = int64(batch, 2)
    (0 until batch.length).map { row =>
      val buildValue = if (buildValues.isValid(row)) Some(buildValues.values(row)) else None
      val probeValue = if (probeValues.isValid(row)) Some(probeValues.values(row)) else None
      (keys.values(row), buildValue, probeValue)
    }
