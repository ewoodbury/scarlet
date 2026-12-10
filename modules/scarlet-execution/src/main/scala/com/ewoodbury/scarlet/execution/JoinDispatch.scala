package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.execution.schema.KernelChoice

import ColumnarInterpreter.{Columns, interpretAt, longPairsOf, pairsOf}

/**
 * Runs a [[PhysicalOp.TypedJoin]] from the stored [[KernelChoice]].
 *
 * The plan place has to equal [[JoinNode.place]]. The plan hint has to pass [[JoinNode.accepts]].
 * Hash and sort-merge children are exchanges. Broadcast children are the lowered sides. The kernel
 * is the one [[JoinClass]] stored. This does not call [[JoinCost.preferBroadcast]].
 */
private[execution] object JoinDispatch:

  def run(
      plan: Plan[_],
      leftChild: PhysicalOp,
      rightChild: PhysicalOp,
      choice: KernelChoice,
      buildSide: Option[PhysicalOp.BuildSide],
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val (place, how, family) = JoinNode.route(choice)
    plan match
      case AsPlaced(found, left, right, requested)
          if found == place && JoinNode.accepts(choice, requested) =>
        require(selectedPartition.isEmpty, "a partition selector cannot run a join")
        val (leftOp, rightOp) = lowered(plan, family, how, leftChild, rightChild)
        family match
          case JoinNode.Family.IntPairs if place == JoinClass.Place.Inner =>
            intInner(how, buildSide, left, right, leftOp, rightOp, preserveAbsence, ordinals)
          case JoinNode.Family.IntPairs =>
            IntOuterArms.run(place, how, left, right, leftOp, rightOp, ordinals)
          case JoinNode.Family.IntLong =>
            IntLongJoinColumns.columns(
              place,
              how,
              buildSide,
              left,
              right,
              leftOp,
              rightOp,
              preserveAbsence,
              ordinals,
            )
          case JoinNode.Family.LongPairs if place == JoinClass.Place.Inner =>
            longInner(
              how,
              buildSide,
              left,
              right,
              leftOp,
              rightOp,
              selectedPartition,
              preserveAbsence,
              ordinals,
            )
          case JoinNode.Family.StringPairs if place == JoinClass.Place.Inner =>
            stringInner(
              how,
              buildSide,
              left,
              right,
              leftOp,
              rightOp,
              selectedPartition,
              preserveAbsence,
              ordinals,
            )
          case JoinNode.Family.LongPairs | JoinNode.Family.StringPairs =>
            OuterArms.run(
              family,
              place,
              how,
              left,
              right,
              leftOp,
              rightOp,
              selectedPartition,
              ordinals,
            )
      case _ =>
        refuse(plan)

  private def lowered(
      plan: Plan[_],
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
        case _ => refuse(plan)

  private def intInner(
      how: JoinNode.How,
      buildSide: Option[PhysicalOp.BuildSide],
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = how match
    case JoinNode.How.Hash =>
      Columns.Triples(
        JoinArms.inner(left, right, leftOp, rightOp, None, preserveAbsence, ordinals),
      )
    case JoinNode.How.SortMerge =>
      Columns.Triples(
        ColumnPipeline.sortMergeJoin(
          pairsOf(interpretAt(left, leftOp, None, preserveAbsence, ordinals)),
          pairsOf(interpretAt(right, rightOp, None, preserveAbsence, ordinals)),
          ColumnarPlanner.shuffleWidth,
          ColumnarPlanner.parallelism,
          ColumnarPlanner.batchSize,
        ),
      )
    case JoinNode.How.Broadcast =>
      val side = buildSide match
        case Some(found) => found
        case None => throw new IllegalStateException("broadcast join expected a build side")
      val leftBatches = pairsOf(interpretAt(left, leftOp, None, preserveAbsence, ordinals))
      val rightBatches = pairsOf(interpretAt(right, rightOp, None, preserveAbsence, ordinals))
      val (probe, build) = side match
        case PhysicalOp.BuildSide.Right => (leftBatches, rightBatches)
        case PhysicalOp.BuildSide.Left => (rightBatches, leftBatches)
      val joined = ColumnPipeline.broadcastJoin(
        probe,
        build,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.activeConf.broadcastBuildBudgetBytes,
      )
      // The kernel writes (key, probe value, build value). Building the left child makes that
      // (key, right, left), so the value columns are swapped back to (key, left, right).
      val ordered = side match
        case PhysicalOp.BuildSide.Right => joined
        case PhysicalOp.BuildSide.Left => ColumnBatches.swapValueColumns(joined)
      Columns.Triples(ordered)

  private def longInner(
      how: JoinNode.How,
      buildSide: Option[PhysicalOp.BuildSide],
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val leftBatches = longPairsOf(
      interpretAt(left, leftOp, selectedPartition, preserveAbsence, ordinals),
    )
    val rightBatches =
      longPairsOf(interpretAt(right, rightOp, selectedPartition, preserveAbsence, ordinals))
    how match
      case JoinNode.How.Hash =>
        // A clear validity bit is a null value, not an absence bit. The matched row is kept.
        Columns.LongTriples(
          ColumnPipeline.longInnerJoin(
            leftBatches,
            rightBatches,
            ColumnarPlanner.shuffleWidth,
            ColumnarPlanner.parallelism,
            ColumnarPlanner.batchSize,
          ),
        )
      case JoinNode.How.SortMerge =>
        // A clear validity bit is a null value, not an absence bit. The matched row is kept.
        // Over the budget, with spill on, the pipeline throws and writes nothing.
        Columns.LongTriples(
          LongOuterPipeline.sortMergeInnerJoin(
            leftBatches,
            rightBatches,
            ColumnarPlanner.shuffleWidth,
            ColumnarPlanner.parallelism,
            ColumnarPlanner.batchSize,
          ),
        )
      case JoinNode.How.Broadcast =>
        val side = buildSide match
          case Some(found) => found
          case None => throw new IllegalStateException("broadcast join expected a build side")
        val (probe, build) = side match
          case PhysicalOp.BuildSide.Right => (leftBatches, rightBatches)
          case PhysicalOp.BuildSide.Left => (rightBatches, leftBatches)
        val joined =
          if probe.isEmpty then Vector.empty[ColumnBatch]
          else
            val rows = build.iterator.map(_.length.toLong).sum
            if rows > 0L then
              require(rows <= Int.MaxValue.toLong, s"build side has $rows rows")
              val count = rows.toInt
              val estimate = LongHashJoin.retainedBuildBytes(count)
              val budget = ColumnarPlanner.activeConf.broadcastBuildBudgetBytes
              if estimate > budget then
                throw new IllegalStateException(
                  s"broadcast build table retains about $estimate bytes for $count rows, " +
                    s"above the budget of $budget bytes",
                )
            val buildBatch = ColumnBatches.concat(build)
            val table = HashJoin.JoinSide(buildBatch, key = 0, value = 1)
            probe.map { batch =>
              LongHashJoin.innerInt64(table, HashJoin.JoinSide(batch, key = 0, value = 1))
            }
        // innerInt64 writes (key, build value, probe value). The int broadcast kernel writes
        // (key, probe value, build value), so this swap is the other way around: building the
        /* right child publishes (key, right, left) and has to be swapped back to (key, left,
         * right). */
        val ordered = side match
          case PhysicalOp.BuildSide.Right => ColumnBatches.swapValueColumns(joined)
          case PhysicalOp.BuildSide.Left => joined
        Columns.LongTriples(ordered)

  private def stringInner(
      how: JoinNode.How,
      buildSide: Option[PhysicalOp.BuildSide],
      left: Plan[_],
      right: Plan[_],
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
      val width = ColumnarPlanner.shuffleWidth
      val workers = ColumnarPlanner.parallelism
      def picked(plan: Plan[_], child: PhysicalOp): Option[Vector[Selected]] =
        FilterChain.selected(plan, child, selectedPartition, preserveAbsence, ordinals)
      def dense(plan: Plan[_], child: PhysicalOp): Vector[ColumnBatch] =
        StringPairWalk.batches(
          interpretAt(plan, child, selectedPartition, preserveAbsence, ordinals),
        )
      def side(
          plan: Plan[_],
          child: PhysicalOp,
          selected: Option[Vector[Selected]],
      ): StringHashJoin.StringJoinInput = selected match
        case Some(parts) => StringHashJoin.StringJoinInput.Selected(parts)
        case None => StringHashJoin.StringJoinInput.Dense(dense(plan, child))
      val leftSelected = picked(left, leftOp)
      val rightSelected = picked(right, rightOp)
      Columns.StringTriples(
        (leftSelected, rightSelected) match
          case (None, None) =>
            StringHashJoin.inner(dense(left, leftOp), dense(right, rightOp), width, workers)
          case _ =>
            StringHashJoin.inner(
              side(left, leftOp, leftSelected),
              side(right, rightOp, rightSelected),
              width,
              workers,
            ),
      )
    case JoinNode.How.SortMerge =>
      // A clear validity bit is a null value, not an absence bit. The matched row is kept.
      // Over the budget, with spill on, the pipeline throws and writes nothing.
      Columns.StringTriples(
        StringOuterPipeline.sortMergeInnerJoin(
          StringPairWalk.batches(
            interpretAt(left, leftOp, selectedPartition, preserveAbsence, ordinals),
          ),
          StringPairWalk.batches(
            interpretAt(right, rightOp, selectedPartition, preserveAbsence, ordinals),
          ),
          ColumnarPlanner.shuffleWidth,
          ColumnarPlanner.parallelism,
          ColumnarPlanner.batchSize,
        ),
      )
    case JoinNode.How.Broadcast =>
      val side = buildSide match
        case Some(found) => found
        case None => throw new IllegalStateException("broadcast join expected a build side")
      val leftBatches =
        StringPairWalk.batches(
          interpretAt(left, leftOp, selectedPartition, preserveAbsence, ordinals),
        )
      val rightBatches =
        StringPairWalk.batches(
          interpretAt(right, rightOp, selectedPartition, preserveAbsence, ordinals),
        )
      val (probe, build) = side match
        case PhysicalOp.BuildSide.Right => (leftBatches, rightBatches)
        case PhysicalOp.BuildSide.Left => (rightBatches, leftBatches)
      val joined =
        if probe.isEmpty then Vector.empty[ColumnBatch]
        else
          val buildBatch = ColumnBatches.concat(build)
          val rows = buildBatch.length
          if rows > 0 then
            val estimate = StringHashJoinSpill.retainedBytes(
              rows,
              StringHashCount.dictionaryEntries(buildBatch),
              StringHashCount.dictionaryBytes(buildBatch),
            )
            val budget = ColumnarPlanner.activeConf.broadcastBuildBudgetBytes
            if estimate > budget then
              throw new IllegalStateException(
                s"broadcast build table retains about $estimate bytes for $rows rows, " +
                  s"above the budget of $budget bytes",
              )
          probe.map(batch => StringHashJoin.joinBucket(buildBatch, batch))
      // joinBucket writes (key, build value, probe value). Building the right child publishes
      // (key, right, left), so the value columns are swapped back to (key, left, right).
      val ordered = side match
        case PhysicalOp.BuildSide.Right => ColumnBatches.swapValueColumns(joined)
        case PhysicalOp.BuildSide.Left => joined
      Columns.StringTriples(ordered)

  private def refuse(plan: Plan[_]): Nothing =
    throw new IllegalStateException(
      s"physical tree does not match ${plan.getClass.getSimpleName}",
    )
