package com.ewoodbury.scarlet.columnar.internal
import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Outer joins of one key kind's `(key, value)` pairs. [[LongOuterPipeline]] and
 * [[StringOuterPipeline]] supply the kind: the exchange, the hash outer table, the sort-merge
 * kernels, the value presence check, and the sorted-side estimate. The kernels are not shared;
 * this class only routes batches to them.
 *
 * Hash and broadcast build one table per call to [[open]] and do not spill. A null key on the
 * preserved side is carried to partition 0. A null build key is not inserted. Sort-merge
 * hash-partitions both sides and runs the kind's sort-merge kernel in memory. With spill on, a
 * partition whose present-key estimate is above `spillBudgetBytes` throws before any directory is
 * created. [[sortMergeInnerJoin]] uses that same gate and keeps a null value. An outer method
 * refuses a null value instead.
 *
 * A null value is not absence. Each outer entry checks [[valuesFullyPresent]] and throws
 * `IllegalArgumentException` when a value bit is clear. The arm throws [[ColumnarFallback]] before
 * those methods see that batch. [[sortMergeInnerJoin]] does not. It copies the clear bit.
 */
private[scarlet] abstract class OuterPipeline:

  /** One kind's open build table. */
  protected trait Build:
    def buildRows: Int
    def probe(batch: ColumnBatch, preserveProbe: Boolean): ColumnBatch
    def probeFull(batch: ColumnBatch, matched: Array[Long]): ColumnBatch
    def unmatchedBuild(matched: Array[Long]): Option[ColumnBatch]

  /** Key kind in sort-merge refusal labels, for example `"string"`. */
  protected def kindLabel: String

  /** True when every live value cell is present. An empty batch is present. */
  private[scarlet] def valuesFullyPresent(batches: Vector[ColumnBatch]): Boolean

  protected def partition(
      batches: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean,
  ): Vector[ColumnBatch]

  protected def open(build: Vector[ColumnBatch], buildBudgetBytes: Long): Build

  /**
   * Present-key build batches and the null-key rows, as the kind's hash outer table splits them.
   */
  protected def separateNullBuildKeys(
      build: Vector[ColumnBatch],
  ): (Vector[ColumnBatch], Option[ColumnBatch])

  protected def emitNull(batch: ColumnBatch): ColumnBatch

  /** Sorted-side bytes for the present keys of `batch`. Zero present keys retain nothing. */
  protected def retainedSide(batch: ColumnBatch): Long

  protected def sortMergeInner(left: ColumnBatch, right: ColumnBatch): ColumnBatch
  protected def sortMergeLeft(left: ColumnBatch, right: ColumnBatch): ColumnBatch
  protected def sortMergeRight(left: ColumnBatch, right: ColumnBatch): ColumnBatch
  protected def sortMergeFull(left: ColumnBatch, right: ColumnBatch): ColumnBatch

  /**
   * Left outer join with no exchange. `probe` is the left input. An empty probe returns no batches
   * and does not allocate a table. An empty build emits every probe row with the build value
   * absent. Output columns are `(key, probe value, build value)`.
   */
  def broadcastLeftOuterJoin(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
      parallelism: Int,
      buildBudgetBytes: Long,
  ): Vector[ColumnBatch] =
    requirePresent(probe, build, "left")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    // A zero-length batch is an empty probe too. Opening the table would charge the build.
    if (probe.isEmpty || probe.forall(_.length == 0)) then Vector.empty
    else
      val table = open(build, buildBudgetBytes)
      MorselScheduler.map(probe, parallelism) { (_, probeBatch) =>
        table.probe(probeBatch, preserveProbe = true)
      }

  /**
   * Shuffle-hash left outer join. The probe exchange carries a null key. The build exchange drops
   * one, so it is not inserted and does not match a probe key. Each partition builds one table.
   * `buildBudgetBytes` bounds that table only.
   */
  def hashLeftOuterJoin(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
      buildBudgetBytes: Long,
  ): Vector[ColumnBatch] =
    requirePresent(probe, build, "left")
    val probeBuckets = exchange(probe, numPartitions, parallelism, batchSize, carry = true)
    val buildBuckets = exchange(build, numPartitions, parallelism, batchSize, carry = false)
    MorselScheduler.map(probeBuckets, parallelism) { (part, probeBatch) =>
      val table = open(Vector(ColumnBatches.bucketAt(buildBuckets, part)), buildBudgetBytes)
      table.probe(probeBatch, preserveProbe = true)
    }

  /**
   * Full outer join with no exchange. An empty probe does not return early: every build row,
   * including a null key, is emitted. The matched-row bitmaps and the present-key copy are not
   * part of `buildBudgetBytes`.
   */
  def broadcastFullOuterJoin(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
      parallelism: Int,
      buildBudgetBytes: Long,
  ): Vector[ColumnBatch] =
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    requirePresent(probe, build, "full")
    val (present, nullKeys) = separateNullBuildKeys(build)
    val table = open(present, buildBudgetBytes)
    val bitsets =
      if (probe.isEmpty) then Array(Validity.allocate(table.buildRows))
      else Array.fill(parallelism)(Validity.allocate(table.buildRows))
    val probed: Vector[ColumnBatch] =
      if (probe.isEmpty) then Vector.empty
      else
        MorselScheduler.mapByThread(probe, parallelism) { (worker, probeBatch) =>
          table.probeFull(probeBatch, bitsets(worker))
        }
    val matched = Validity.orMatched(bitsets)
    ColumnBatches.withLeftovers(
      probed,
      table.unmatchedBuild(matched).toVector ++ nullKeys.toVector.map(emitNull),
    )

  /**
   * Shuffle-hash full outer join. Both exchanges carry a null key. Each partition keeps its own
   * bitmap. There is no cross-partition OR.
   */
  def hashFullOuterJoin(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
      buildBudgetBytes: Long,
  ): Vector[ColumnBatch] =
    requirePresent(probe, build, "full")
    val probeBuckets = exchange(probe, numPartitions, parallelism, batchSize, carry = true)
    val buildBuckets = exchange(build, numPartitions, parallelism, batchSize, carry = true)
    MorselScheduler.map(probeBuckets, parallelism) { (part, probeBatch) =>
      fullOuterPartition(probeBatch, ColumnBatches.bucketAt(buildBuckets, part), buildBudgetBytes)
    }

  /**
   * Inner sort-merge. Both exchanges drop a null key. A null value stays on the batch. Over the
   * budget, with spill on, this throws and writes nothing. At or under the budget, and whenever
   * spill is off, the partition stays in memory.
   */
  def sortMergeInnerJoin(
      left: Vector[ColumnBatch],
      right: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    sortMerge(left, right, numPartitions, parallelism, batchSize, false, false, "inner")(
      sortMergeInner,
    )

  /**
   * Left outer sort-merge. The left exchange carries a null key. The right exchange drops one.
   * Over the budget, with spill on, this throws and writes nothing.
   */
  def sortMergeLeftOuterJoin(
      left: Vector[ColumnBatch],
      right: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    requirePresent(left, right, "left")
    sortMerge(left, right, numPartitions, parallelism, batchSize, true, false, "outer")(
      sortMergeLeft,
    )

  /**
   * Right outer sort-merge. The kind's right-outer kernel swaps the value columns back. This
   * method does not swap again.
   */
  def sortMergeRightOuterJoin(
      left: Vector[ColumnBatch],
      right: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    requirePresent(left, right, "right")
    sortMerge(left, right, numPartitions, parallelism, batchSize, false, true, "outer")(
      sortMergeRight,
    )

  /**
   * Full outer sort-merge. Both exchanges carry a null key. An empty side emits every row of the
   * other side.
   */
  def sortMergeFullOuterJoin(
      left: Vector[ColumnBatch],
      right: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    requirePresent(left, right, "full")
    sortMerge(left, right, numPartitions, parallelism, batchSize, true, true, "outer")(
      sortMergeFull,
    )

  private def fullOuterPartition(
      probe: ColumnBatch,
      build: ColumnBatch,
      buildBudgetBytes: Long,
  ): ColumnBatch =
    val (present, nullKeys) = separateNullBuildKeys(Vector(build))
    val table = open(present, buildBudgetBytes)
    val matched = Validity.allocate(table.buildRows)
    val probed = table.probeFull(probe, matched)
    val pieces =
      probed +: (table.unmatchedBuild(matched).toVector ++ nullKeys.toVector.map(emitNull))
    val live = pieces.filter(_.length > 0)
    live match
      case Vector() => probed
      case Vector(only) => only
      case many => ColumnBatches.concat(many)

  private def requirePresent(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
      side: String,
  ): Unit =
    require(
      valuesFullyPresent(probe) && valuesFullyPresent(build),
      s"a $side outer join needs fully present value columns",
    )

  private def exchange(
      batches: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
      carry: Boolean,
  ): Vector[ColumnBatch] =
    partition(ColumnBatches.sliceAll(batches, batchSize), numPartitions, parallelism, carry)

  private def sortMerge(
      left: Vector[ColumnBatch],
      right: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
      carryLeft: Boolean,
      carryRight: Boolean,
      shape: String,
  )(join: (ColumnBatch, ColumnBatch) => ColumnBatch): Vector[ColumnBatch] =
    val leftBuckets = exchange(left, numPartitions, parallelism, batchSize, carryLeft)
    val rightBuckets = exchange(right, numPartitions, parallelism, batchSize, carryRight)
    val conf = EngineConfig.get
    MorselScheduler.map(leftBuckets, parallelism) { (part, leftBatch) =>
      val rightBatch = ColumnBatches.bucketAt(rightBuckets, part)
      // Spill off does not read the estimate; a string side would sum its dictionary.
      if (conf.spillEnabled) then
        val estimate = retainedSide(leftBatch) + retainedSide(rightBatch)
        if (estimate > conf.spillBudgetBytes) then
          throw new IllegalStateException(
            s"$kindLabel $shape sort-merge spill retains about $estimate bytes, " +
              s"above the budget of ${conf.spillBudgetBytes} bytes",
          )
      join(leftBatch, rightBatch)
    }

/** Outer joins of `(String, Int)` pairs over [[StringHashOuter]] and [[StringSortMerge]]. */
private[scarlet] object StringOuterPipeline extends OuterPipeline:
  protected def kindLabel: String = "string"

  private[scarlet] def valuesFullyPresent(batches: Vector[ColumnBatch]): Boolean =
    ColumnPipeline.valuesFullyPresent(batches)

  protected def partition(
      batches: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean,
  ): Vector[ColumnBatch] =
    HashExchange.partitionAllUtf8(
      batches,
      keyOrdinal = 0,
      numPartitions,
      parallelism,
      carryNullKeys,
    )

  protected def open(build: Vector[ColumnBatch], buildBudgetBytes: Long): Build =
    val table = StringHashOuter.open(build, buildBudgetBytes)
    new Build:
      def buildRows: Int = table.buildRows
      def probe(batch: ColumnBatch, preserveProbe: Boolean): ColumnBatch =
        table.probe(batch, preserveProbe)
      def probeFull(batch: ColumnBatch, matched: Array[Long]): ColumnBatch =
        table.probeFull(batch, matched)
      def unmatchedBuild(matched: Array[Long]): Option[ColumnBatch] = table.unmatchedBuild(matched)

  protected def separateNullBuildKeys(
      build: Vector[ColumnBatch],
  ): (Vector[ColumnBatch], Option[ColumnBatch]) =
    StringHashOuter.separateNullBuildKeys(build)

  protected def emitNull(batch: ColumnBatch): ColumnBatch =
    StringHashOuter.emitNullBuildKeys(batch)

  /** Present keys plus [[StringHashCount.dictionaryBytes]]. A null key is not charged. */
  protected def retainedSide(batch: ColumnBatch): Long =
    val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, 0), 0)
    val rows = Validity.countSet(keys.validity.words, keys.length)
    if (rows <= 0) then 0L
    else rows.toLong * (8L + 4L + 4L + 1L) + StringHashCount.dictionaryBytes(batch) + 64L

  protected def sortMergeInner(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    StringSortMerge.inner(left, right)
  protected def sortMergeLeft(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    StringSortMerge.leftOuter(left, right)
  protected def sortMergeRight(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    StringSortMerge.rightOuter(left, right)
  protected def sortMergeFull(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    StringSortMerge.fullOuter(left, right)

/** Outer joins of `(Long, Long)` pairs over [[LongHashOuter]] and [[LongSortMerge]]. */
private[scarlet] object LongOuterPipeline extends OuterPipeline:
  protected def kindLabel: String = "long"

  private[scarlet] def valuesFullyPresent(batches: Vector[ColumnBatch]): Boolean =
    batches.forall { batch =>
      val values = ColumnHash.int64At(batch, 1)
      Validity.livePresent(values.validity, values.length)
    }

  protected def partition(
      batches: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean,
  ): Vector[ColumnBatch] =
    HashExchange.partitionAllInt64(
      batches,
      keyOrdinal = 0,
      numPartitions,
      parallelism,
      carryNullKeys,
    )

  protected def open(build: Vector[ColumnBatch], buildBudgetBytes: Long): Build =
    val table = LongHashOuter.open(build.map(side), buildBudgetBytes)
    new Build:
      def buildRows: Int = table.buildRows
      def probe(batch: ColumnBatch, preserveProbe: Boolean): ColumnBatch =
        table.probe(side(batch), preserveProbe)
      def probeFull(batch: ColumnBatch, matched: Array[Long]): ColumnBatch =
        table.probeFull(side(batch), matched)
      def unmatchedBuild(matched: Array[Long]): Option[ColumnBatch] = table.unmatchedBuild(matched)

  protected def separateNullBuildKeys(
      build: Vector[ColumnBatch],
  ): (Vector[ColumnBatch], Option[ColumnBatch]) =
    val (present, nullKeys) = LongHashOuter.separateNullBuildKeys(build.map(side))
    (present.map(_.batch), nullKeys)

  protected def emitNull(batch: ColumnBatch): ColumnBatch =
    LongHashOuter.emitNullBuildKeys(batch)

  /** Present keys only. A null key is not charged and is not a match. */
  protected def retainedSide(batch: ColumnBatch): Long =
    val keys = ColumnHash.int64At(batch, 0)
    val rows = Validity.countSet(keys.validity.words, keys.length)
    if (rows <= 0) then 0L
    else rows.toLong * (8L + 8L + 1L) + 64L

  protected def sortMergeInner(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    LongSortMerge.inner(left, right)
  protected def sortMergeLeft(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    LongSortMerge.leftOuter(left, right)
  protected def sortMergeRight(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    LongSortMerge.rightOuter(left, right)
  protected def sortMergeFull(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    LongSortMerge.fullOuter(left, right)

  private def side(batch: ColumnBatch): HashJoin.JoinSide =
    HashJoin.JoinSide(batch, key = 0, value = 1)
