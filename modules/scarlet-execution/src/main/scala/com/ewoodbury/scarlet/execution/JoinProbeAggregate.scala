package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.{JoinSumColumn, JoinSumProjection, LongSum}
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{AggKind, Partition, Plan, Rel, ScarletConf}

import ColumnPipeline.JoinInput

/**
 * Lowers a keyed sum of one int join column into [[PhysicalOp.JoinProbeSum]].
 *
 * The logical plan stays `map` then `reduceByKey`. Only [[JoinSumProjection]] and [[LongSum]] name
 * the column and the addition. Any other map or reducer returns `None`, and so does a join that is
 * not an int inner join with no hint, a shuffle-hash hint, an explicit sort-merge hint, or an
 * explicit broadcast hint. Sort-merge emits [[PhysicalOp.JoinProbeSum]] over two hash exchanges.
 * It does not sort and it does not emit [[PhysicalOp.SortMergeJoin]]. An explicit broadcast hint
 * emits the same node with no exchange. The left child stays the build, so
 * [[PhysicalOp.ProbeMeasure.Left]] is still the left column. A [[PhysicalOp.MapKey]] on either arm
 * is admitted. Its kind stays [[PhysicalOp.Kind.Pairs]]. A null key is not a probe hit. On a
 * shuffled arm the exchange drops it, and the key map is not called on it. The function is not
 * inspected. One key or value slot above that map is interpreted after the map. `keys` and
 * `values` above the map still decline. Execution reads the projection again and updates
 * [[com.ewoodbury.scarlet.columnar.HashAggregate]] from the probe. The published pairs are the
 * groups, not the match columns.
 *
 * [[projectedSum]], [[projectedVisit]] and [[projectedCount]] are the kernels for a triple project
 * over the same int inner hash join. Both sides are exchanged the way [[ColumnPipeline.innerJoin]]
 * exchanges them, and each probe bucket goes through [[TripleProbeSum]] under the projected key.
 * Those partials are exchanged again, because the map may replace the join key. [[JoinWrite]] is
 * not called. A build bucket over the spill budget declines before a table is allocated, and the
 * row path runs the plan.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Throw"))
private[execution] object JoinProbeAggregate:

  def lower(
      source: Plan[_],
      reduce: Any,
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    reduce match
      case LongSum =>
        source match
          case Plan.MapOp(AsJoin(left, right, strategy), projection: JoinSumProjection[?])
              if admits(strategy) =>
            (lowerChild(left), lowerChild(right)) match
              case (Some(leftOp), Some(rightOp)) if accepts(leftOp) && accepts(rightOp) =>
                val measure = measureOf(projection.column)
                val summed = strategy match
                  case Some(Plan.JoinStrategy.Broadcast) =>
                    PhysicalOp.JoinProbeSum(leftOp, rightOp, measure)
                  case None | Some(Plan.JoinStrategy.ShuffleHash) |
                      Some(Plan.JoinStrategy.SortMerge) =>
                    PhysicalOp.JoinProbeSum(
                      PhysicalOp.Exchange(leftOp),
                      PhysicalOp.Exchange(rightOp),
                      measure,
                    )
                Some(summed)
              case _ => None
          case _ => None
      case _ => None

  def partitions(plan: Plan[_], op: PhysicalOp): Seq[Partition[Any]] =
    batches(plan, op).map { batch =>
      Partition[Any](decodeSums(batch))
    }

  /** Number of groups. This does not decode the pairs. */
  def count(plan: Plan[_], op: PhysicalOp): Long =
    batches(plan, op).foldLeft(0L)((total, batch) => total + batch.length.toLong)

  /**
   * Groups in one sum batch. Every row must be present in both columns, and the columns must have
   * the same length. A hole is a bad batch, not a zero pair.
   */
  private[execution] def decodeSums(batch: ColumnBatch): Vector[(Int, Long)] =
    val keys = ColumnHash.int32At(batch, 0)
    val values = ColumnHash.int64At(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    val rows = keys.length
    Vector.tabulate(rows) { row =>
      require(keys.isValid(row) && values.isValid(row), s"null sum pair at row $row")
      (keys.values(row), values.values(row))
    }

  /**
   * No hint, shuffle-hash, an explicit sort-merge, or an explicit broadcast. Sort-merge is
   * admitted here only: both sides are hash-partitioned, and the merge is not run. Broadcast is
   * admitted without an exchange. The left child is still the build.
   */
  private def admits(strategy: Option[Plan.JoinStrategy]): Boolean =
    strategy match
      case None | Some(Plan.JoinStrategy.ShuffleHash) | Some(Plan.JoinStrategy.SortMerge) |
          Some(Plan.JoinStrategy.Broadcast) =>
        true

  /** Shuffle-hash and sort-merge. Broadcast is [[JoinArms.broadcastSum]], not an exchange. */
  private def admitsShuffled(strategy: Option[Plan.JoinStrategy]): Boolean =
    strategy match
      case None | Some(Plan.JoinStrategy.ShuffleHash) | Some(Plan.JoinStrategy.SortMerge) =>
        true
      case Some(Plan.JoinStrategy.Broadcast) => false

  /**
   * Int pairs, including a key map. This sum does not publish a null key, so it does not consult
   * [[MapIntKey.inTree]]. A parent that would publish that key still declines.
   */
  private def accepts(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Pairs => true
    case _ => false

  private def measureOf(column: JoinSumColumn): PhysicalOp.ProbeMeasure = column match
    case JoinSumColumn.Left => PhysicalOp.ProbeMeasure.Left
    case JoinSumColumn.Right => PhysicalOp.ProbeMeasure.Right

  private def batches(plan: Plan[_], op: PhysicalOp): Vector[ColumnBatch] = (plan, op) match
    case (
          Plan.RelOp(
            Rel.Aggregate(_, _, _, Some(AggKind.ReduceByKey(LongSum))),
            Vector(
              Plan.MapOp(AsJoin(left, right, strategy), projection: JoinSumProjection[?]),
            ),
          ),
          PhysicalOp.JoinProbeSum(leftChild, rightChild, measure),
        ) =>
      val kernel = kernelOf(projection, measure)
      val ordinals = ColumnUse.ordinals(plan, op)
      (strategy, leftChild, rightChild) match
        case (Some(Plan.JoinStrategy.Broadcast), leftOp, rightOp)
            if bare(leftOp) && bare(rightOp) =>
          JoinArms.broadcastSum(left, right, leftOp, rightOp, kernel, ordinals)
        case (shuffled, PhysicalOp.Exchange(leftOp), PhysicalOp.Exchange(rightOp))
            if admitsShuffled(shuffled) =>
          JoinArms.sum(left, right, leftOp, rightOp, kernel, ordinals)
        case _ =>
          throw new IllegalStateException("join probe sum is a witnessed reduce over an int join")
    case _ =>
      throw new IllegalStateException("join probe sum is a witnessed reduce over an int join")

  /** The physical measure has to name the same column the projection named. */
  private def kernelOf(
      projection: JoinSumProjection[?],
      measure: PhysicalOp.ProbeMeasure,
  ): JoinProbeSum.Measure =
    (measureOf(projection.column), measure) match
      case (PhysicalOp.ProbeMeasure.Left, PhysicalOp.ProbeMeasure.Left) =>
        JoinProbeSum.Measure.Left
      case (PhysicalOp.ProbeMeasure.Right, PhysicalOp.ProbeMeasure.Right) =>
        JoinProbeSum.Measure.Right
      case _ =>
        throw new IllegalStateException("join probe sum column does not match the plan")

  /** Broadcast children are the inputs. An exchange is the shuffled shape. */
  private def bare(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Exchange(_) => false
    case _ => true

  /** `reduceByKey(_ + _)` of the projected hits. */
  def projectedSum(
      build: JoinInput,
      probe: JoinInput,
      slice: Boolean,
      mapper: TripleToIntLong.TripleMap,
  ): Vector[ColumnBatch] =
    val (builds, probes) = buckets(build, probe, slice, "sum")
    val partials = MorselScheduler.map(probes, ColumnarPlanner.parallelism) { (part, batch) =>
      TripleProbeSum.sum(side(ColumnBatches.bucketAt(builds, part)), side(batch), mapper)
    }
    TripleIntLongSum.exchange(partials, ColumnarPlanner.shuffleWidth, ColumnarPlanner.parallelism)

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
    val _ = MorselScheduler.map(probes, ColumnarPlanner.parallelism) { (part, batch) =>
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
      val partials = MorselScheduler.map(probes, ColumnarPlanner.parallelism) { (part, batch) =>
        val buildSide = side(ColumnBatches.bucketAt(builds, part))
        keep match
          case Some(predicate) =>
            TripleProbeSum.countKept(buildSide, side(batch), mapper, predicate, dropNull)
          case None => TripleProbeSum.count(buildSide, side(batch), mapper, slot)
      }
      HashCount.exchange(
        partials,
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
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
    val conf = ScarletConf.get
    if builds.exists(bucket => HashJoinSpill.exceeds(bucket, conf)) then
      throw new ColumnarFallback(
        s"a projected join $what over the spill budget stays on the row path",
      )
    (builds, probes)

  private def exchange(input: JoinInput, slice: Boolean): Vector[ColumnBatch] =
    val width = ColumnarPlanner.shuffleWidth
    val workers = ColumnarPlanner.parallelism
    input match
      case JoinInput.Dense(batches) if batches.isEmpty =>
        Vector.fill(width)(ColumnBatches.emptyIntPairs)
      case JoinInput.Dense(batches) =>
        val parts =
          if slice then ColumnBatches.sliceAll(batches, ColumnarPlanner.batchSize) else batches
        HashExchange.partitionAll(parts, keyOrdinal = 0, width, workers)
      case JoinInput.Selected(parts) if parts.isEmpty =>
        Vector.fill(width)(ColumnBatches.emptyIntPairs)
      case JoinInput.Selected(parts) =>
        HashExchange.partitionAllSelected(parts, keyOrdinal = 0, width, workers)

  private def side(batch: ColumnBatch): HashJoin.JoinSide =
    HashJoin.JoinSide(batch, key = 0, value = 1)
