package com.ewoodbury.scarlet.execution

import scala.annotation.unused

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.Plan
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
            RunJoin.intOuter(place, how, leftOp, rightOp, ordinals)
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
            RunJoin.outer(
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
  private def accountBuild[A](bytes: Long)(body: => A): A =
    PhysicalPlanner.activeQueryContext.memory.withReservation(bytes)(body)

  private def accountBuild[A](rows: Int, priced: Int => Long)(body: => A): A =
    accountBuild(priced(rows))(body)

  /**
   * Reserves the sorted copies of both sides of a sort-merge join, released on return or failure.
   */
  private def accountSorted[A](
      left: Vector[ColumnBatch],
      right: Vector[ColumnBatch],
      priced: Int => Long,
  )(body: => A): A =
    accountBuild(priced(rowCount(left)) + priced(rowCount(right)))(body)

  /** Retained bytes of one sorted long-pair side: key and value words plus a validity bit. */
  private def longSortedBytes(rows: Int): Long =
    if (rows <= 0) then 0L
    else rows.toLong * 17L + 256L

  private def rowCount(batches: Seq[ColumnBatch]): Int =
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
    else
      RuntimeFilter.build(build, 0, kind) match
        case Some(found) => probe.map(batch => found.filterBatch(batch, 0))
        case None => probe

  private def filterArmedProbe(
      probe: Armed,
      build: Vector[ColumnBatch],
      kind: ColumnKind,
  ): Armed =
    if probe.batches.isEmpty || build.isEmpty then probe
    else
      RuntimeFilter.build(build, 0, kind) match
        case Some(found) =>
          val batches = probe.batches.map(batch => found.filterBatch(batch, 0))
          val input = probe.input match
            case JoinInput.Dense(_) => JoinInput.Dense(batches)
            case other => other
          Armed(input, batches, probe.slice)
        case None => probe

  /**
   * Outer joins of `(Long, Long)` and `(String, Int)` pairs.
   *
   * Each arm forces `preserveAbsence` on and does not read the flag the caller passed. A null
   * value throws [[ColumnarFallback]] before the kernel. The kind's outer decode throws on a clear
   * validity bit that is not an absence mark, so the null cannot be emitted. Hash and broadcast
   * right outer run the left-outer kernel on swapped inputs and swap the value columns back once.
   * Sort-merge right does not swap again: [[OuterPipeline.sortMergeRightOuterJoin]] already
   * restored `(key, left, right)`.
   */

  private enum Side:
    case Left, Right, Full

  private enum Strategy:
    case Broadcast, Hash, SortMerge

  private final case class OuterKind(
      pipeline: OuterPipeline,
      pairsOf: Columns => Vector[ColumnBatch],
      /** Retained bytes of one side's build table, or of one sorted copy when sorting. */
      retained: Int => Long,
  )

  private val long = OuterKind(LongOuterPipeline, longPairsOf, LongHashJoin.retainedBuildBytes)
  private val string =
    OuterKind(
      StringOuterPipeline,
      StringPairWalk.batches,
      rows => if (rows <= 0) then 0L else rows.toLong * 32L + 1024L,
    )

  def outer(
      family: JoinNode.Family,
      place: PlanJoin.Place,
      how: JoinNode.How,
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      ordinals: Set[Int],
  ): Columns =
    val kind = family match
      case JoinNode.Family.LongPairs => long
      case JoinNode.Family.StringPairs => string
      case JoinNode.Family.IntPairs | JoinNode.Family.IntLong =>
        throw new IllegalStateException("long or string outer join expected")
    val side = place match
      case PlanJoin.Place.Left => Side.Left
      case PlanJoin.Place.Right => Side.Right
      case PlanJoin.Place.Full => Side.Full
      case PlanJoin.Place.Inner =>
        throw new IllegalStateException("outer join expected an outer place")
    val strategy = how match
      case JoinNode.How.Broadcast => Strategy.Broadcast
      case JoinNode.How.Hash => Strategy.Hash
      case JoinNode.How.SortMerge => Strategy.SortMerge
    val pipeline = kind.pipeline
    val leftBatches = pairs(kind, leftOp, selectedPartition, ordinals)
    val rightBatches = pairs(kind, rightOp, selectedPartition, ordinals)
    val present =
      pipeline.valuesFullyPresent(leftBatches) && pipeline.valuesFullyPresent(rightBatches)
    if (!present) then
      val name = side match
        case Side.Left => "left"
        case Side.Right => "right"
        case Side.Full => "full"
      throw new ColumnarFallback(s"a null value on a $name outer join stays on the row path")
    (side, strategy) match
      case (Side.Left, found) =>
        Columns.Outer(leftJoin(kind, pipeline, found, leftBatches, rightBatches), AbsentSide.Right)
      case (Side.Right, Strategy.SortMerge) =>
        val joined = accountBuild(
          kind.retained(rowCount(leftBatches)) + kind.retained(rowCount(rightBatches)),
        ) {
          pipeline.sortMergeRightOuterJoin(
            leftBatches,
            rightBatches,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
          )
        }
        Columns.Outer(joined, AbsentSide.Left)
      case (Side.Right, found) =>
        // The right input is the probe. Absence moves with the left value.
        val joined = leftJoin(kind, pipeline, found, rightBatches, leftBatches)
        Columns.Outer(ColumnBatches.swapValueColumns(joined), AbsentSide.Left)
      case (Side.Full, found) =>
        Columns.Outer(fullJoin(kind, pipeline, found, leftBatches, rightBatches), AbsentSide.Both)

  private def pairs(
      kind: OuterKind,
      op: PhysicalOp,
      selectedPartition: Option[Int],
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    kind.pairsOf(interpretAt(op, selectedPartition, preserveAbsence = true, ordinals))

  private def leftJoin(
      kind: OuterKind,
      pipeline: OuterPipeline,
      strategy: Strategy,
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    val budget = PhysicalPlanner.activeConf.broadcastBuildBudgetBytes
    // Broadcast and hash retain the build side; sort-merge retains sorted copies of both sides.
    val retained =
      if (strategy == Strategy.SortMerge)
      then kind.retained(rowCount(probe)) + kind.retained(rowCount(build))
      else kind.retained(rowCount(build))
    accountBuild(retained) {
      strategy match
        case Strategy.Broadcast =>
          pipeline.broadcastLeftOuterJoin(probe, build, PhysicalPlanner.parallelism, budget)
        case Strategy.Hash =>
          pipeline.hashLeftOuterJoin(
            probe,
            build,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
            budget,
          )
        case Strategy.SortMerge =>
          pipeline.sortMergeLeftOuterJoin(
            probe,
            build,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
          )
    }

  /** The probe is the left input, so the kernel batch is already `(key, left, right)`. */
  private def fullJoin(
      kind: OuterKind,
      pipeline: OuterPipeline,
      strategy: Strategy,
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    val budget = PhysicalPlanner.activeConf.broadcastBuildBudgetBytes
    // Broadcast and hash retain the build side; sort-merge retains sorted copies of both sides.
    val retained =
      if (strategy == Strategy.SortMerge)
      then kind.retained(rowCount(probe)) + kind.retained(rowCount(build))
      else kind.retained(rowCount(build))
    accountBuild(retained) {
      strategy match
        case Strategy.Broadcast =>
          pipeline.broadcastFullOuterJoin(probe, build, PhysicalPlanner.parallelism, budget)
        case Strategy.Hash =>
          pipeline.hashFullOuterJoin(
            probe,
            build,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
            budget,
          )
        case Strategy.SortMerge =>
          pipeline.sortMergeFullOuterJoin(
            probe,
            build,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
          )
    }

  /**
   * Outer joins of `(Int, Int)` pairs.
   *
   * Each arm forces `preserveAbsence` on and does not read the flag the caller passed. A null
   * value is a clear validity bit. The kernel copies it. Long and string outer joins live in
   * [[RunJoin]] and throw [[ColumnarFallback]] on a null value, so they are not this match. Hash
   * and broadcast right outer run the left-outer kernel on swapped inputs and swap the value
   * columns back once. Sort-merge right does not swap again:
   * [[ColumnPipeline.sortMergeRightOuterJoin]] already restored `(key, left, right)`.
   */

  def intOuter(
      place: PlanJoin.Place,
      how: JoinNode.How,
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      ordinals: Set[Int],
  ): Columns =
    val side = place match
      case PlanJoin.Place.Left => Side.Left
      case PlanJoin.Place.Right => Side.Right
      case PlanJoin.Place.Full => Side.Full
      case PlanJoin.Place.Inner =>
        throw new IllegalStateException("int outer join expected an outer place")
    val strategy = how match
      case JoinNode.How.Broadcast => Strategy.Broadcast
      case JoinNode.How.Hash => Strategy.Hash
      case JoinNode.How.SortMerge => Strategy.SortMerge
    val (leftBatches, rightBatches) = outerSides(leftOp, rightOp, None, ordinals)
    (side, strategy) match
      case (Side.Left, Strategy.Broadcast) =>
        leftOuter(leftBatches, rightBatches)(broadcastLeftJoin)
      case (Side.Left, Strategy.Hash) => leftOuter(leftBatches, rightBatches)(hashLeftJoin)
      case (Side.Left, Strategy.SortMerge) =>
        leftOuter(leftBatches, rightBatches)(sortMergeLeftJoin)
      case (Side.Right, Strategy.Broadcast) => broadcastRight(leftBatches, rightBatches)
      case (Side.Right, Strategy.Hash) => hashRight(leftBatches, rightBatches)
      case (Side.Right, Strategy.SortMerge) => sortMergeRight(leftBatches, rightBatches)
      case (Side.Full, Strategy.Broadcast) => broadcastFull(leftBatches, rightBatches)
      case (Side.Full, Strategy.Hash) => hashFull(leftBatches, rightBatches)
      case (Side.Full, Strategy.SortMerge) => sortMergeFull(leftBatches, rightBatches)

  private def outerSides(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      ordinals: Set[Int],
  ): (Vector[ColumnBatch], Vector[ColumnBatch]) =
    val leftBatches =
      pairsOf(interpretAt(leftOp, selectedPartition, preserveAbsence = true, ordinals))
    val rightBatches =
      pairsOf(interpretAt(rightOp, selectedPartition, preserveAbsence = true, ordinals))
    (leftBatches, rightBatches)

  private def leftOuter(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  )(join: (Vector[ColumnBatch], Vector[ColumnBatch]) => Vector[ColumnBatch]): Columns =
    // preserveAbsence keeps null keys. The left input is the probe side; the right input is
    // the build side. A null value is a clear validity bit and the kernel copies it, writing
    // (key, probe value, build value) — already (key, left, right). The build value's absence
    // bit is set only for a missing partner, and its validity bit stays clear.
    Columns.Outer(join(probe, build), AbsentSide.Right)

  private def broadcastLeftJoin(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    accountBuild(rowCount(build), HashJoin.retainedBuildBytes) {
      ColumnPipeline.broadcastOuterKeepNull(
        probe,
        build,
        PhysicalPlanner.parallelism,
        PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
      )
    }

  private def hashLeftJoin(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    // The left exchange carries a null key; the right exchange drops one.
    accountBuild(rowCount(build), HashJoin.retainedBuildBytes) {
      ColumnPipeline.hashLeftOuterJoin(
        probe,
        build,
        PhysicalPlanner.shuffleWidth,
        PhysicalPlanner.parallelism,
        PhysicalPlanner.batchSize,
        PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
      )
    }

  private def broadcastRight(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. The left input is the build. The right input is the
    // probe, so unmatched right rows are kept.
    // A null value is a clear validity bit. The kernel copies it and writes
    // (key, probe value, build value). The probe is the right input and the build is the left,
    // so the columns arrive as (right, left). The swap restores (key, left, right). Absence is
    // the left value's absence bit, set only for a missing partner. Its validity bit stays clear.
    rightOuter(rightBatches, leftBatches) { (probeBatches, buildBatches) =>
      accountBuild(rowCount(buildBatches), HashJoin.retainedBuildBytes) {
        ColumnPipeline.broadcastOuterKeepNull(
          probeBatches,
          buildBatches,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
        )
      }
    }

  private def hashRight(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. The right input is the probe side. Its exchange carries
    // a null key. The left input is the build side. Its exchange drops a null key.
    // A null value is a clear validity bit. The kernel copies it and writes
    // (key, probe value, build value). The probe is the right input and the build is the left,
    // so the columns arrive as (right, left). The swap restores (key, left, right). Absence is
    // the left value's absence bit, set only for a missing partner. Its validity bit stays clear.
    rightOuter(rightBatches, leftBatches) { (probeBatches, buildBatches) =>
      accountBuild(rowCount(buildBatches), HashJoin.retainedBuildBytes) {
        ColumnPipeline.hashLeftOuterJoin(
          probeBatches,
          buildBatches,
          PhysicalPlanner.shuffleWidth,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.batchSize,
          PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
        )
      }
    }

  private def broadcastFull(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. The left input is the probe. The right input is the build.
    fullOuter(leftBatches, rightBatches) { (probeBatches, buildBatches) =>
      accountBuild(rowCount(buildBatches), HashJoin.retainedBuildBytes) {
        ColumnPipeline.broadcastFullOuterJoin(
          probeBatches,
          buildBatches,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
        )
      }
    }

  private def hashFull(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. Both exchanges carry a null key. The right input is the
    // build side. A null build key is carried outside the table.
    fullOuter(leftBatches, rightBatches) { (probeBatches, buildBatches) =>
      accountBuild(rowCount(buildBatches), HashJoin.retainedBuildBytes) {
        ColumnPipeline.hashFullOuterJoin(
          probeBatches,
          buildBatches,
          PhysicalPlanner.shuffleWidth,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.batchSize,
          PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
        )
      }
    }

  private def sortMergeLeftJoin(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    // The left exchange carries a null key; the right exchange drops one.
    accountSorted(probe, build, SortMergeRuns.retainedBytes) {
      ColumnPipeline.sortMergeLeftOuterJoin(
        probe,
        build,
        PhysicalPlanner.shuffleWidth,
        PhysicalPlanner.parallelism,
        PhysicalPlanner.batchSize,
      )
    }

  private def sortMergeRight(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. The kernel swaps the value columns back. Do not swap
    // again here. A null value is a clear validity bit on either column. The kernel copies it.
    // Absence is the left value's absence bit, set only for a missing partner.
    Columns.Outer(
      accountSorted(leftBatches, rightBatches, SortMergeRuns.retainedBytes) {
        ColumnPipeline.sortMergeRightOuterJoin(
          leftBatches,
          rightBatches,
          PhysicalPlanner.shuffleWidth,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.batchSize,
        )
      },
      AbsentSide.Left,
    )

  private def sortMergeFull(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. Both exchanges carry a null key.
    fullOuter(leftBatches, rightBatches) { (probeBatches, buildBatches) =>
      accountSorted(probeBatches, buildBatches, SortMergeRuns.retainedBytes) {
        ColumnPipeline.sortMergeFullOuterJoin(
          probeBatches,
          buildBatches,
          PhysicalPlanner.shuffleWidth,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.batchSize,
        )
      }
    }

  /**
   * Run the left-outer kernel with `probe` as the right input and `build` as the left input, then
   * restore `(key, left, right)`. The kernel writes `(key, probe value, build value)`, so the
   * value columns arrive as `(right, left)`. The build value's absence bit moves with the left
   * column. A null value is a clear validity bit. Shuffle-hash and broadcast both call this.
   * Sort-merge right swaps inside the kernel and does not swap again here.
   */
  private def rightOuter(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  )(join: (Vector[ColumnBatch], Vector[ColumnBatch]) => Vector[ColumnBatch]): Columns =
    Columns.Outer(ColumnBatches.swapValueColumns(join(probe, build)), AbsentSide.Left)

  /**
   * Run a full outer join. The kernel writes `(key, probe value, build value)`. The probe is the
   * left input, so the batch is already `(key, left, right)`. A null value is a clear validity bit
   * on that value column and the row is kept. Either value's absence bit marks a missing partner,
   * and that bit stays clear. A null value is not that absence bit.
   */
  private def fullOuter(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  )(join: (Vector[ColumnBatch], Vector[ColumnBatch]) => Vector[ColumnBatch]): Columns =
    Columns.Outer(join(probe, build), AbsentSide.Both)
