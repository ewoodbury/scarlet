package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.support.Check

/**
 * Long outer joins. [[KeyedOuterJoinSuite]] registers the shared cases; this suite keeps the long
 * key data, the long kernels, decoders, and batch builders, and the one case only the long kind
 * has. A null value stays on the row path. A missing partner is an absence bit.
 */
class TestLongOuterJoin extends KeyedOuterJoinSuite[Long, Long]("long"):

  override protected def resetHashSpill(): Unit = LongHashJoinSpill.resetForTest()

  override protected def outerKind: PhysicalOp.Kind = PhysicalOp.Kind.LongOuter
  override protected def triplesKind: PhysicalOp.Kind = PhysicalOp.Kind.LongTriples
  override protected def shapePrefix: String = "Long"

  override protected def keyValid(batch: ColumnBatch, row: Int): Boolean =
    int64(batch, 0).isValid(row)

  override protected def keyHashAt(batch: ColumnBatch, row: Int): Int =
    java.lang.Long.hashCode(int64(batch, 0).values(row))

  override protected def checkKeyRow(side: String, batch: ColumnBatch, row: Int): Unit =
    // An Int64 key column never carries an absence bit; a null key is a clear validity bit.
    int64(batch, 0).isAbsent(row) shouldBe false

  override protected def hashSpillFiles(): Long = LongHashJoinSpill.filesWrittenForTest
  override protected def hashSpillDir(): String = LongHashJoinSpill.lastDirectoryForTest

  override protected def kernelHashLeftOuter(clear: ColumnBatch, present: ColumnBatch): Unit =
    val _ = LongOuterPipeline.hashLeftOuterJoin(
      Vector(clear),
      Vector(present),
      numPartitions = 2,
      parallelism = 1,
      batchSize = 4,
      buildBudgetBytes = 1024L * 1024L,
    )

  override protected def kernelBroadcastLeftOuter(
      probes: Vector[ColumnBatch],
      build: ColumnBatch,
      buildBudgetBytes: Long,
  ): Vector[ColumnBatch] =
    LongOuterPipeline.broadcastLeftOuterJoin(
      probes,
      Vector(build),
      parallelism = 1,
      buildBudgetBytes = buildBudgetBytes,
    )

  override protected def kernelSortMergeLeftOuter(clear: ColumnBatch, present: ColumnBatch): Unit =
    val _ = LongSortMerge.leftOuter(clear, present)

  override protected def kernelClear: ColumnBatch =
    pairBatch(Array(1L), Array(0L), valuePresent = false)
  override protected def kernelPresent: ColumnBatch =
    pairBatch(Array(1L), Array(10L), valuePresent = true)
  override protected def kernelEmptyBatch: ColumnBatch =
    pairBatch(Array.empty[Long], Array.empty[Long], valuePresent = true)

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  override protected def decodeRows(batch: ColumnBatch, absent: AbsentSide): Seq[Any] =
    LongOuterDecode.decode(batch, absent)

  override protected def assertBudgetMessages(
      thrown: IllegalStateException,
      hashedThrow: IllegalStateException,
  ): Unit =
    val estimate = LongHashJoin.retainedBuildBytes(1)
    thrown.getMessage shouldBe
      s"broadcast build table retains about $estimate bytes for 1 rows, " +
      "above the budget of 1 bytes"
    hashedThrow.getMessage shouldBe thrown.getMessage

  override protected def checkRetainedBuild(): Unit =
    LongHashJoin.retainedBuildBytes(1) should be > 1L

  override protected def sortMergeSpillText: String =
    "long outer sort-merge spill retains about"

  override protected def presentPairs: DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array(1L, 2L), Array(10L, 20L), 4)
  override protected def otherPairs: DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array(1L, 3L), Array(100L, 30L), 4)
  override protected def rowPathLeft: DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array(1L, 1L, 2L, 0L), Array(10L, 11L, 20L, 0L), 4)
  override protected def rowPathRight: DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array(1L, 1L, 3L), Array(100L, 101L, 0L), 4)
  override protected def emptyPairs: DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array.empty[Long], Array.empty[Long], 4)
  override protected def budgetRight: DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array(1L), Array(100L), 4)
  override protected def nullValueLeft: DistCollection[(Long, Long)] =
    DistCollection(
      Seq(
        pair(longRef(1L), longRef(10L)),
        pair(longRef(2L), absent),
      ),
      1,
    )
  override protected def nullValueRight: DistCollection[(Long, Long)] =
    DistCollection(
      Seq(
        pair(longRef(2L), longRef(20L)),
        pair(longRef(3L), absent),
      ),
      1,
    )
  override protected def nullKeyLeft: DistCollection[(Long, Long)] =
    DistCollection(
      Seq(
        pair(longRef(1L), longRef(10L)),
        pair(absent, longRef(20L)),
      ),
      1,
    )
  override protected def nullKeyRight: DistCollection[(Long, Long)] =
    DistCollection(
      Seq(
        pair(longRef(0L), longRef(30L)),
        pair(longRef(Long.MinValue), longRef(40L)),
      ),
      1,
    )

  it should "not match a null build key to probe key 0" in {
    val probeZero = DistCollection(Seq(pair(longRef(0L), longRef(10L))), 1)
    // The present pair is first so the source classifies as `(Long, Long)`.
    val buildNull = DistCollection(
      Seq(
        pair(longRef(1L), longRef(30L)),
        pair(absent, longRef(20L)),
      ),
      1,
    )
    // Left and right broadcast insert the build side. Full hash separates null build keys.
    Seq(
      ("left", Some(Plan.JoinStrategy.Broadcast), probeZero, buildNull),
      ("right", Some(Plan.JoinStrategy.Broadcast), buildNull, probeZero),
      ("full", Some(Plan.JoinStrategy.Broadcast), probeZero, buildNull),
      ("full", None, probeZero, buildNull),
    ).foreach { (side, strategy, left, right) =>
      val plan = outerPlan(side, left, right, strategy)
      ran(plan) should be > 0
      same(DistCollection(plan))
      val (parts, absentSide) = outerColumns(plan, "long")
      assertZeroMissesNull(side, parts, absentSide)
    }
  }

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def assertZeroMissesNull(
      side: String,
      parts: Vector[ColumnBatch],
      absentSide: AbsentSide,
  ): Unit =
    val rows = parts.flatMap(batch => LongOuterDecode.decode(batch, absentSide))
    val zero = rows.collect { case (0L, partner) => partner }
    zero should not be empty
    zero.foreach {
      case (_: Long, None) if Check.same(side, "left") => ()
      case (None, _: Long) if Check.same(side, "right") => ()
      case (Some(_: Long), None) if Check.same(side, "full") => ()
      case other => fail(s"$side paired key 0 with $other")
    }
    val nullKey = rows.exists {
      case (null, _) => true
      case _ => false
    }
    // Right outer drops an unmatched left row, so a null key on the left is not preserved.
    if (Check.same(side, "full")) then nullKey shouldBe true else nullKey shouldBe false

  private def int64(batch: ColumnBatch, ordinal: Int): Int64Column =
    batch.columns.lift(ordinal) match
      case Some(column: Int64Column) => column
      case other => fail(s"expected Int64 at $ordinal, got $other")

  private def pairBatch(
      keys: Array[Long],
      values: Array[Long],
      valuePresent: Boolean,
  ): ColumnBatch =
    val keyColumn = Int64Column.of(keys, Validity.allValid(keys.length), keys.length)
    val valueColumn =
      Int64Column.of(values, Validity.pack(values.length, _ => valuePresent), values.length)
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(keyColumn, valueColumn),
      keys.length,
    )

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def pair(key: java.lang.Long, value: java.lang.Long): (Long, Long) =
    Tuple2(key, value).asInstanceOf[(Long, Long)]

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def absent: java.lang.Long = null

  private def longRef(value: Long): java.lang.Long = java.lang.Long.valueOf(value)