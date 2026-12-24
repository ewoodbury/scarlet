package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig

import ColumnPipeline.JoinInput

/**
 * The projected kernels over the same int inner hash join: [[projectedSum]], [[projectedVisit]],
 * and [[projectedCount]] for a triple project above it. Both sides are exchanged the way
 * [[ColumnPipeline.innerJoin]] exchanges them, and each probe bucket goes through
 * [[TripleProbeSum]] under the projected key. Those partials are exchanged again, because the map
 * may replace the join key. [[JoinWrite]] is not called. A build bucket over the spill budget
 * declines before a table is allocated, and the row path runs the plan.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Throw"))
private[execution] object JoinProbeAggregate:

  /** `reduceByKey(_ + _)` of the projected hits. */
  def projectedSum(
      build: JoinInput,
      probe: JoinInput,
      slice: Boolean,
      mapper: TripleToIntLong.TripleMap,
  ): Vector[ColumnBatch] =
    val (builds, probes) = buckets(build, probe, slice, "sum")
    val partials = MorselScheduler.map(probes, PhysicalPlanner.parallelism) { (part, batch) =>
      TripleProbeSum.sum(side(ColumnBatches.bucketAt(builds, part)), side(batch), mapper)
    }
    TripleIntLongSum.exchange(partials, PhysicalPlanner.shuffleWidth, PhysicalPlanner.parallelism)

  /**
   * Hits [[projectedSum]] would add, so a non-addition reducer can name a cell. Nothing is kept.
   */
  def projectedVisit(
      build: JoinInput,
      probe: JoinInput,
      slice: Boolean,
      mapper: TripleToIntLong.TripleMap,
  ): Unit =
    val (builds, probes) = buckets(build, probe, slice, "sum")
    val _ = MorselScheduler.map(probes, PhysicalPlanner.parallelism) { (part, batch) =>
      TripleProbeSum.visit(side(ColumnBatches.bucketAt(builds, part)), side(batch), mapper)
    }

  /**
   * `countByKey` of the projected hits. `keep` is `None` for the unfiltered probe; a present
   * `keep` drops hits that fail it. `dropNull` is the whole-row filter: a null component is
   * skipped and `keep` is not called. A slot filter passes `dropNull = false` and declines on that
   * null. `slot` keeps a projected key or value when `keep` is empty. The two filters are not
   * applied together. The partials are exchanged by [[HashCount.exchange]].
   */
  def projectedCount(
      build: JoinInput,
      probe: JoinInput,
      slice: Boolean,
      mapper: TripleToIntLong.TripleMap,
      keep: Option[PairKernel.IntTriplePredicate],
      dropNull: Boolean,
      slot: Option[TripleToIntLong.IntLongSlot],
  ): Vector[ColumnBatch] =
    if keep.isDefined && slot.isDefined then
      throw new ColumnarFallback("a projected join count applies one filter")
    try
      val (builds, probes) = buckets(build, probe, slice, "count")
      val partials = MorselScheduler.map(probes, PhysicalPlanner.parallelism) { (part, batch) =>
        val buildSide = side(ColumnBatches.bucketAt(builds, part))
        keep match
          case Some(predicate) =>
            TripleProbeSum.countKept(buildSide, side(batch), mapper, predicate, dropNull)
          case None => TripleProbeSum.count(buildSide, side(batch), mapper, slot)
      }
      HashCount.exchange(
        partials,
        PhysicalPlanner.shuffleWidth,
        PhysicalPlanner.parallelism,
        PhysicalPlanner.batchSize,
      )
    finally HashCount.releaseWorkers()

  private def buckets(
      build: JoinInput,
      probe: JoinInput,
      slice: Boolean,
      what: String,
  ): (Vector[ColumnBatch], Vector[ColumnBatch]) =
    val builds = exchange(build, slice)
    val probes = exchange(probe, slice)
    val conf = EngineConfig.get
    if builds.exists(bucket => HashJoinSpill.exceeds(bucket, conf)) then
      throw new ColumnarFallback(
        s"a projected join $what over the spill budget stays on the row path",
      )
    (builds, probes)

  private def exchange(input: JoinInput, slice: Boolean): Vector[ColumnBatch] =
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    input match
      case JoinInput.Dense(batches) if batches.isEmpty =>
        Vector.fill(width)(ColumnBatches.emptyIntPairs)
      case JoinInput.Dense(batches) =>
        val parts =
          if slice then ColumnBatches.sliceAll(batches, PhysicalPlanner.batchSize) else batches
        HashExchange.partitionAll(parts, keyOrdinal = 0, width, workers)
      case JoinInput.Selected(parts) if parts.isEmpty =>
        Vector.fill(width)(ColumnBatches.emptyIntPairs)
      case JoinInput.Selected(parts) =>
        HashExchange.partitionAllSelected(parts, keyOrdinal = 0, width, workers)

  private def side(batch: ColumnBatch): HashJoin.JoinSide =
    HashJoin.JoinSide(batch, key = 0, value = 1)
