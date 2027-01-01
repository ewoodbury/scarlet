package com.ewoodbury.scarlet.execution

import scala.annotation.unused

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{Plan, Reservation}
import com.ewoodbury.scarlet.execution.schema.KernelChoice

import Executor.Columns
import RunColumns.interpretAt
import RunNarrow.{longPairsOf, pairsOf}
import ColumnPipeline.JoinInput

/**
 * Join run arms of [[Executor]]: [[run]] dispatches a lowered [[PhysicalOp.TypedJoin]]; the inner,
 * probe-aggregate, and outer arms follow.
 */
@SuppressWarnings(Array("org.wartremover.warts.Throw"))
private[execution] object RunJoin:
  /**
   * Runs a [[PhysicalOp.TypedJoin]] from the stored [[KernelChoice]].
   *
   * The plan place has to equal [[JoinNode.place]]. The plan hint has to pass
   * [[JoinNode.accepts]]. Hash and sort-merge children are exchanges. Broadcast children are the
   * lowered sides. The kernel is the one [[PlanJoin]] stored. This does not call
   * [[JoinCost.preferBroadcast]].
   */

  def run(
      leftChild: PhysicalOp,
      rightChild: PhysicalOp,
      choice: KernelChoice,
      buildSide: Option[PhysicalOp.BuildSide],
      hint: Option[Plan.JoinStrategy],
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val (place, how, family) = JoinNode.route(choice)
    hint match
      case requested if JoinNode.accepts(choice, requested) =>
        require(selectedPartition.isEmpty, "a partition selector cannot run a join")
        val (leftOp, rightOp) = lowered(family, how, leftChild, rightChild)
        family match
          case JoinNode.Family.IntPairs if place == PlanJoin.Place.Inner =>
            intInner(how, buildSide, leftOp, rightOp, preserveAbsence, ordinals)
          case JoinNode.Family.IntPairs =>
            RunOuterJoin.intOuter(place, how, leftOp, rightOp, ordinals)
          case JoinNode.Family.IntLong =>
            IntLongJoinColumns.columns(
              place,
              how,
              buildSide,
              leftOp,
              rightOp,
              preserveAbsence,
              ordinals,
            )
          case JoinNode.Family.LongPairs if place == PlanJoin.Place.Inner =>
            longInner(
              how,
              buildSide,
              leftOp,
              rightOp,
              selectedPartition,
              preserveAbsence,
              ordinals,
            )
          case JoinNode.Family.StringPairs if place == PlanJoin.Place.Inner =>
            stringInner(
              how,
              buildSide,
              leftOp,
              rightOp,
              selectedPartition,
              preserveAbsence,
              ordinals,
            )
          case JoinNode.Family.LongPairs | JoinNode.Family.StringPairs =>
            RunOuterJoin.outer(
              family,
              place,
              how,
              leftOp,
              rightOp,
              selectedPartition,
              ordinals,
            )
      case _ =>
        refuse()

  private def lowered(
      family: JoinNode.Family,
      how: JoinNode.How,
      left: PhysicalOp,
      right: PhysicalOp,
  ): (PhysicalOp, PhysicalOp) = how match
    case JoinNode.How.Broadcast => (left, right)
    case JoinNode.How.Hash | JoinNode.How.SortMerge =>
      (left, right) match
        case (PhysicalOp.Exchange(leftOp), PhysicalOp.Exchange(rightOp)) => (leftOp, rightOp)
        case _ if family == JoinNode.Family.IntLong =>
          throw new IllegalStateException("int-long join expected its lowered children")
        case _ => refuse()

  /**
   * Reserves the retained build-table estimate against the active query's memory account for the
   * duration of a kernel call that builds the table, so a `memoryLimitBytes` limit fails with
   * [[com.ewoodbury.scarlet.core.MemoryLimitExceededException]] instead of growing without bound.
   * Outside a query scope the compatibility context has no limit and the reservation is inert.
   */
  private[execution] def accountBuild[A](bytes: Long)(body: => A): A =
    PhysicalPlanner.activeQueryContext.memory.withReservation(bytes)(body)

  private[execution] def accountBuild[A](rows: Int, priced: Int => Long)(body: => A): A =
    accountBuild(priced(rows))(body)

  /**
   * Reserves the sorted copies of both sides of a sort-merge join, released on return or failure.
   */
  private[execution] def accountSorted[A](
      left: Vector[ColumnBatch],
      right: Vector[ColumnBatch],
      priced: Int => Long,
  )(body: => A): A =
    accountBuild(priced(rowCount(left)) + priced(rowCount(right)))(body)

  /** Retained bytes of one sorted long-pair side: key and value words plus a validity bit. */
  private def longSortedBytes(rows: Int): Long =
    if (rows <= 0) then 0L
    else rows.toLong * 17L + 256L

  private[execution] def rowCount(batches: Seq[ColumnBatch]): Int =
    batches.iterator.map(_.length).sum

  private def intInner(
      how: JoinNode.How,
      buildSide: Option[PhysicalOp.BuildSide],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = how match
    case JoinNode.How.Hash =>
      Columns.Triples(
        RunJoin.inner(leftOp, rightOp, None, preserveAbsence, ordinals),
      )
    case JoinNode.How.SortMerge =>
      val leftBatches = pairsOf(interpretAt(leftOp, None, preserveAbsence, ordinals))
      val rightBatches = pairsOf(interpretAt(rightOp, None, preserveAbsence, ordinals))
      Columns.Triples(
        accountSorted(leftBatches, rightBatches, SortMergeRuns.retainedBytes) {
          ColumnPipeline.sortMergeJoin(
            leftBatches,
            rightBatches,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
          )
        },
      )
    case JoinNode.How.Broadcast =>
      val side = buildSide match
        case Some(found) => found
        case None => throw new IllegalStateException("broadcast join expected a build side")
      val leftBatches = pairsOf(interpretAt(leftOp, None, preserveAbsence, ordinals))
      val rightBatches = pairsOf(interpretAt(rightOp, None, preserveAbsence, ordinals))
      val (probe, build) = side match
        case PhysicalOp.BuildSide.Right => (leftBatches, rightBatches)
        case PhysicalOp.BuildSide.Left => (rightBatches, leftBatches)
      val filteredProbe =
        if plainSource(leftOp) && plainSource(rightOp) then
          filterTyped(probe, build, ColumnKind.Int32)
        else probe
      val joined = accountBuild(rowCount(build), HashJoin.retainedBuildBytes) {
        ColumnPipeline.broadcastJoin(
          filteredProbe,
          build,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
        )
      }
      // The kernel writes (key, probe value, build value). Building the left child makes that
      // (key, right, left), so the value columns are swapped back to (key, left, right).
      val ordered = side match
        case PhysicalOp.BuildSide.Right => joined
        case PhysicalOp.BuildSide.Left => ColumnBatches.swapValueColumns(joined)
      Columns.Triples(ordered)

  private def longInner(
      how: JoinNode.How,
      buildSide: Option[PhysicalOp.BuildSide],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val leftBatches = longPairsOf(
      interpretAt(leftOp, selectedPartition, preserveAbsence, ordinals),
    )
    val rightBatches =
      longPairsOf(interpretAt(rightOp, selectedPartition, preserveAbsence, ordinals))
    how match
      case JoinNode.How.Hash =>
        // A clear validity bit is a null value, not an absence bit. The matched row is kept.
        val filteredRight =
          if plainSource(leftOp) && plainSource(rightOp) then
            filterTyped(rightBatches, leftBatches, ColumnKind.Int64)
          else rightBatches
        Columns.LongTriples(
          accountBuild(rowCount(leftBatches), LongHashJoin.retainedBuildBytes) {
            ColumnPipeline.longInnerJoin(
              leftBatches,
              filteredRight,
              PhysicalPlanner.shuffleWidth,
              PhysicalPlanner.parallelism,
              PhysicalPlanner.batchSize,
            )
          },
        )
      case JoinNode.How.SortMerge =>
        // A clear validity bit is a null value, not an absence bit. The matched row is kept.
        // Over the budget, with spill on, the pipeline throws and writes nothing.
        Columns.LongTriples(
          accountSorted(leftBatches, rightBatches, longSortedBytes) {
            LongOuterPipeline.sortMergeInnerJoin(
              leftBatches,
              rightBatches,
              PhysicalPlanner.shuffleWidth,
              PhysicalPlanner.parallelism,
              PhysicalPlanner.batchSize,
            )
          },
        )
      case JoinNode.How.Broadcast =>
        val side = buildSide match
          case Some(found) => found
          case None => throw new IllegalStateException("broadcast join expected a build side")
        val (probe, build) = side match
          case PhysicalOp.BuildSide.Right => (leftBatches, rightBatches)
          case PhysicalOp.BuildSide.Left => (rightBatches, leftBatches)
        val filteredProbe =
          if plainSource(leftOp) && plainSource(rightOp) then
            filterTyped(probe, build, ColumnKind.Int64)
          else probe
        val joined =
          if filteredProbe.isEmpty then Vector.empty[ColumnBatch]
          else
            val rows = build.iterator.map(_.length.toLong).sum
            if rows > 0L then
              require(rows <= Int.MaxValue.toLong, s"build side has $rows rows")
              val count = rows.toInt
              val estimate = LongHashJoin.retainedBuildBytes(count)
              val budget = PhysicalPlanner.activeConf.broadcastBuildBudgetBytes
              if estimate > budget then
                throw new IllegalStateException(
                  s"broadcast build table retains about $estimate bytes for $count rows, " +
                    s"above the budget of $budget bytes",
                )
            val buildBatch = ColumnBatches.concat(build)
            val probeEstimate =
              if rows > 0L then
                val count = rows.toInt
                LongHashJoin.retainedBuildBytes(count)
              else 0L
            accountBuild(probeEstimate) {
              val table = LongHashJoin.buildOnce(ColumnHash.int64At(buildBatch, 0))
              val buildValues = ColumnHash.int64At(buildBatch, 1)
              MorselScheduler.map(filteredProbe, PhysicalPlanner.parallelism) { (_, batch) =>
                table.probeBatch(buildValues, HashJoin.JoinSide(batch, key = 0, value = 1))
              }
            }
        // innerInt64 writes (key, build, probe). Building the right child publishes
        // (key, right, left), so those value columns swap back to (key, left, right).
        val ordered = side match
          case PhysicalOp.BuildSide.Right => ColumnBatches.swapValueColumns(joined)
          case PhysicalOp.BuildSide.Left => joined
        Columns.LongTriples(ordered)

  private def stringInner(
      how: JoinNode.How,
      buildSide: Option[PhysicalOp.BuildSide],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = how match
    case JoinNode.How.Hash =>
      // A key or value stack on either side keeps the survivor index, including one filter. Both
      // dense sides stay on the batch exchange. A null key is dropped by the exchange. "" is a
      // present key. A clear validity bit is a null value, and the matched row is kept. An
      // over-budget build bucket spills inside the kernel when spill is enabled.
      val width = PhysicalPlanner.shuffleWidth
      val workers = PhysicalPlanner.parallelism
      def picked(child: PhysicalOp): Option[Vector[Selected]] =
        FilterChain.selected(child, selectedPartition, preserveAbsence, ordinals)
      def dense(child: PhysicalOp): Vector[ColumnBatch] =
        StringPairWalk.batches(
          interpretAt(child, selectedPartition, preserveAbsence, ordinals),
        )
      def side(
          child: PhysicalOp,
          selected: Option[Vector[Selected]],
      ): StringHashJoin.StringJoinInput = selected match
        case Some(parts) => StringHashJoin.StringJoinInput.Selected(parts)
        case None => StringHashJoin.StringJoinInput.Dense(dense(child))
      val leftSelected = picked(leftOp)
      val rightSelected = picked(rightOp)
      Columns.StringTriples(
        (leftSelected, rightSelected) match
          case (None, None) =>
            val build = dense(leftOp)
            val probe =
              if plainSource(leftOp) && plainSource(rightOp) then
                filterTyped(dense(rightOp), build, ColumnKind.Utf8)
              else dense(rightOp)
            accountBuild(math.max(rowCount(build), rowCount(probe)).toLong * 32L + 1024L) {
              StringHashJoin.inner(build, probe, width, workers)
            }
          case _ =>
            // Selected-side inputs are already narrowed by the selection; re-reading them only
            // for a byte estimate would double-evaluate the child, so this arm stays unaccounted.
            StringHashJoin.inner(
              side(leftOp, leftSelected),
              side(rightOp, rightSelected),
              width,
              workers,
            ),
      )
    case JoinNode.How.SortMerge =>
      // A clear validity bit is a null value, not an absence bit. The matched row is kept.
      // Over the budget, with spill on, the pipeline throws and writes nothing.
      val leftBatches =
        StringPairWalk.batches(interpretAt(leftOp, selectedPartition, preserveAbsence, ordinals))
      val rightBatches =
        StringPairWalk.batches(interpretAt(rightOp, selectedPartition, preserveAbsence, ordinals))
      Columns.StringTriples(
        accountSorted(leftBatches, rightBatches, SortMergeRuns.retainedBytes) {
          StringOuterPipeline.sortMergeInnerJoin(
            leftBatches,
            rightBatches,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
          )
        },
      )
    case JoinNode.How.Broadcast =>
      val side = buildSide match
        case Some(found) => found
        case None => throw new IllegalStateException("broadcast join expected a build side")
      val leftBatches =
        StringPairWalk.batches(
          interpretAt(leftOp, selectedPartition, preserveAbsence, ordinals),
        )
      val rightBatches =
        StringPairWalk.batches(
          interpretAt(rightOp, selectedPartition, preserveAbsence, ordinals),
        )
      val (probe, build) = side match
        case PhysicalOp.BuildSide.Right => (leftBatches, rightBatches)
        case PhysicalOp.BuildSide.Left => (rightBatches, leftBatches)
      val filteredProbe =
        if plainSource(leftOp) && plainSource(rightOp) then
          filterTyped(probe, build, ColumnKind.Utf8)
        else probe
      val joined =
        if filteredProbe.isEmpty then Vector.empty[ColumnBatch]
        else
          val buildBatch = ColumnBatches.concat(build)
          val rows = buildBatch.length
          val estimate =
            if rows > 0 then
              val priced = StringHashJoinSpill.retainedBytes(
                rows,
                StringHashCount.dictionaryEntries(buildBatch),
                StringHashCount.dictionaryBytes(buildBatch),
              )
              val budget = PhysicalPlanner.activeConf.broadcastBuildBudgetBytes
              if priced > budget then
                throw new IllegalStateException(
                  s"broadcast build table retains about $priced bytes for $rows rows, " +
                    s"above the budget of $budget bytes",
                )
              priced
            else 0L
          accountBuild(estimate) {
            val table = StringHashJoin.buildOnce(buildBatch)
            MorselScheduler.map(filteredProbe, PhysicalPlanner.parallelism) { (_, batch) =>
              table.write(batch)
            }
          }
      // joinBucket writes (key, build value, probe value). Building the right child publishes
      // (key, right, left), so the value columns are swapped back to (key, left, right).
      val ordered = side match
        case PhysicalOp.BuildSide.Right => ColumnBatches.swapValueColumns(joined)
        case PhysicalOp.BuildSide.Left => joined
      Columns.StringTriples(ordered)

  private def refuse(): Nothing =
    throw new IllegalStateException("join hint does not admit the stored join class")

  /**
   * Int inner shuffle-hash join.
   *
   * A slot-filter stack on an owned int-pair scan is copied by [[IntPairFilterEncode]]: one pass,
   * survivors only, no survivor index. The build reads that encoded key column. A boxed source, a
   * null, or any other stack still scatters survivor ids, including a stack of one. An int-pair
   * row filter does the same. The exchange reads those rows and does not slice them. A child with
   * no selection steps stays on the sliced dense exchange. [[FilterChain.selected]] interprets a
   * stack once. The `None` path is the only one that interprets that child.
   *
   * A null value is a clear bit in the output, including a selection. It is not an absence bit. A
   * null key is dropped by the exchange. A selected side skips the slice; both dense sides use the
   * caller's flag and slice. An owned filter copy is already dense and is not sliced. [[count]] of
   * two owned int-pair sides multiplies per-key counts and does not copy values. Any other count
   * uses that same exchange and sums chain lengths. [[sumValuePair]] uses that same exchange and
   * adds `build * 31 + probe` per present match. It does not write the match columns.
   * [[projectSum]] uses that same exchange, projects each hit, and sums under the projected key.
   * [[projectCount]] uses that same exchange, offers each projected key, and counts. [[inner]]
   * still writes the match columns.
   */

  def inner(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    val batchSize = PhysicalPlanner.batchSize
    val build = arm(leftOp, selectedPartition, preserveAbsence, ordinals)
    val probe = arm(rightOp, selectedPartition, preserveAbsence, ordinals)
    val filtered =
      if plainSource(leftOp) && plainSource(rightOp) then
        filterArmedProbe(probe, build.batches, ColumnKind.Int32)
      else probe
    accountBuild(rowCount(build.batches), HashJoin.retainedBuildBytes) {
      if (build.slice && filtered.slice) then
        ColumnPipeline.innerJoin(build.batches, filtered.batches, width, workers, batchSize)
      else ColumnPipeline.innerJoin(build.input, filtered.input, width, workers)
    }

  /**
   * Rows [[inner]] would publish. The match columns are not written.
   *
   * Owned int pairs, filtered or not, multiply key counts. A boxed source, a null, or a slice of
   * one partition still exchanges and sums chain lengths.
   */
  def count(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Long =
    val multiplied =
      if (selectedPartition.nonEmpty) then None
      else IntPairFilterEncode.tryCount(leftOp, rightOp, ordinals)
    multiplied match
      case Some(total) => total
      case None =>
        val width = PhysicalPlanner.shuffleWidth
        val workers = PhysicalPlanner.parallelism
        val batchSize = PhysicalPlanner.batchSize
        val build = arm(leftOp, selectedPartition, preserveAbsence, ordinals)
        val probe = arm(rightOp, selectedPartition, preserveAbsence, ordinals)
        if (build.slice && probe.slice) then
          ColumnPipeline.countInner(build.batches, probe.batches, width, workers, batchSize)
        else ColumnPipeline.countInner(build.input, probe.input, width, workers)

  /**
   * `build * 31 + probe` over the rows [[inner]] would publish. The match columns are not written.
   * An empty side is zero. A null value on either side is skipped. The exchange is the non-product
   * arm of [[count]], including a selected side and a slice.
   */
  def sumValuePair(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Long =
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    val batchSize = PhysicalPlanner.batchSize
    val build = arm(leftOp, selectedPartition, preserveAbsence, ordinals)
    val probe = arm(rightOp, selectedPartition, preserveAbsence, ordinals)
    if (build.slice && probe.slice) then
      ColumnPipeline.sumValuePair(build.batches, probe.batches, width, workers, batchSize)
    else ColumnPipeline.sumValuePair(build.input, probe.input, width, workers)

  /**
   * Grouped sum of a triple project over the exchange [[inner]] uses. Match columns are not
   * written. An over-budget build bucket declines inside [[JoinProbeAggregate.projectedSum]].
   */
  def projectSum(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      mapper: TripleToIntLong.TripleMap,
  ): Vector[ColumnBatch] =
    val (build, probe, slice) = sides(leftOp, rightOp, preserveAbsence, ordinals)
    JoinProbeAggregate.projectedSum(build, probe, slice, mapper)

  /**
   * Grouped count of the join key. There is no user map. Each probe hit offers that key into
   * [[HashCount.partialKeys]]. Match columns are not written. An over-budget build bucket declines
   * inside [[JoinProbeAggregate.projectedCount]].
   */
  def projectCount(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    projectCounted(
      leftOp,
      rightOp,
      preserveAbsence,
      ordinals,
      ProbeKey,
      None,
      None,
      false,
    )

  /**
   * Grouped count of a triple project over the exchange [[inner]] uses. Match columns are not
   * written. Each probe hit offers its projected key into [[HashCount.partialKeys]]. Those
   * partials are exchanged the way [[HashCount.byKey]] exchanges them. One key or value slot above
   * the project is applied on the probe. An over-budget build bucket declines inside
   * [[JoinProbeAggregate.projectedCount]].
   */
  def projectCount(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      mapper: TripleToIntLong.TripleMap,
      slot: Option[TripleToIntLong.IntLongSlot] = None,
  ): Vector[ColumnBatch] =
    projectCounted(
      leftOp,
      rightOp,
      preserveAbsence,
      ordinals,
      mapper,
      slot,
      None,
      false,
    )

  /**
   * [[projectCount]] after one triple predicate. A hit that fails [[keep]] is not offered. A
   * whole-row filter drops a null component and does not call [[keep]]. A slot filter declines on
   * that null. Match columns are not written.
   */
  def projectCount(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      mapper: TripleToIntLong.TripleMap,
      keep: PairKernel.IntTriplePredicate,
      dropNull: Boolean,
  ): Vector[ColumnBatch] =
    projectCounted(
      leftOp,
      rightOp,
      preserveAbsence,
      ordinals,
      mapper,
      None,
      Some(keep),
      dropNull,
    )

  /**
   * The join key, as `(Int, Long)`, so [[TripleToIntLong.offer]] can drop the long. Not a user
   * function. The value cells are unused because the count does not read them.
   */
  private object ProbeKey extends TripleToIntLong.TripleMap:
    def apply(key: Int, @unused left: Int, @unused right: Int): Any = (key, 0L)

  private def projectCounted(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      mapper: TripleToIntLong.TripleMap,
      slot: Option[TripleToIntLong.IntLongSlot],
      keep: Option[PairKernel.IntTriplePredicate],
      dropNull: Boolean,
  ): Vector[ColumnBatch] =
    val (build, probe, slice) = sides(leftOp, rightOp, preserveAbsence, ordinals)
    JoinProbeAggregate.projectedCount(build, probe, slice, mapper, keep, dropNull, slot)

  /** Hits [[projectSum]] would add. Nothing is published. */
  def projectVisit(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      mapper: TripleToIntLong.TripleMap,
  ): Unit =
    val (build, probe, slice) = sides(leftOp, rightOp, preserveAbsence, ordinals)
    JoinProbeAggregate.projectedVisit(build, probe, slice, mapper)

  private def sides(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): (JoinInput, JoinInput, Boolean) =
    val build = arm(leftOp, None, preserveAbsence, ordinals)
    val probe = arm(rightOp, None, preserveAbsence, ordinals)
    (build.input, probe.input, build.slice && probe.slice)

  private final case class Armed(
      input: JoinInput,
      batches: Vector[ColumnBatch],
      slice: Boolean,
  )

  private def arm(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Armed =
    val copied =
      if (selectedPartition.nonEmpty) then None
      else IntPairFilterEncode.tryBatches(op, ordinals)
    copied match
      case Some(batches) => Armed(JoinInput.Dense(batches), batches, false)
      case None =>
        FilterChain.selected(op, selectedPartition, preserveAbsence = true, ordinals) match
          case Some(parts) =>
            Armed(JoinInput.Selected(parts), Vector.empty[ColumnBatch], false)
          case None =>
            val batches = RunNarrow.pairsOf(
              RunColumns.interpretAt(
                op,
                selectedPartition,
                preserveAbsence,
                ordinals,
              ),
            )
            Armed(JoinInput.Dense(batches), batches, true)

  /** Only a direct scan is filtered; a filtered or mapped side keeps its exact batch metrics. */
  private def plainSource(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Scan(_, _) => true
    case _ => false

  /** Applies a runtime filter built from `build` to dense probe batches of `kind`. */
  private def filterTyped(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
      kind: ColumnKind,
  ): Vector[ColumnBatch] =
    if probe.isEmpty || build.isEmpty then probe
    else withFilter(build, kind)(probe)(found => probe.map(found.filterBatch(_, 0)))

  private def filterArmedProbe(
      probe: Armed,
      build: Vector[ColumnBatch],
      kind: ColumnKind,
  ): Armed =
    if probe.batches.isEmpty || build.isEmpty then probe
    else
      withFilter(build, kind)(probe) { found =>
        val batches = probe.batches.map(batch => found.filterBatch(batch, 0))
        val input = probe.input match
          case JoinInput.Dense(_) => JoinInput.Dense(batches)
          case other => other
        Armed(input, batches, probe.slice)
      }

  /** Gives `filtered` of the filter that `build` makes, which is reserved until then. */
  private def withFilter[A](build: Vector[ColumnBatch], kind: ColumnKind)(plain: => A)(
      filtered: RuntimeFilter.JoinFilter => A,
  ): A =
    val held = new Reservation(Some(PhysicalPlanner.activeQueryContext.memory))
    try RuntimeFilter.build(build, 0, kind, held = held).fold(plain)(filtered)
    finally held.close()
