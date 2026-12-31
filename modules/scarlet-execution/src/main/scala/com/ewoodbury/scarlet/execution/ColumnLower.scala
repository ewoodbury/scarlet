package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{GroupShape, JoinKey, Measure, Schema}

/**
 * Builds the wide join and group nodes for already-lowered children. [[lowerJoin]] rebuilds the
 * wide join the planner chooses, including the broadcast decision. An unhinted inner join whose
 * both sides have a post-filter row estimate puts the smaller side on the right and projects back
 * to the original output; inner-join keys are equal, so the surviving key stands in for the
 * dropped left key. The swap stays off when those keys differ in kind, including decimal scale. A
 * left join is not reordered. [[lowerGroup]] rebuilds [[PhysicalOp.WideGroup]] or
 * [[PhysicalOp.WideGroupList]] from the same [[com.ewoodbury.scarlet.core.internal.GroupShape]]
 * rules. Nothing here replaces the default planner.
 */
private[scarlet] object ColumnLower:

  /** The wide join node [[WideLowering]] would build for these already-lowered children. */
  def lowerJoin(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: JoinKey,
      rightKey: JoinKey,
      broadcast: Option[Boolean],
      outer: Boolean,
  ): PhysicalOp =
    if !outer && broadcast.isEmpty then orderedJoin(left, right, leftKey, rightKey)
    else emitJoin(left, right, leftKey, rightKey, broadcast, outer)

  private def orderedJoin(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: JoinKey,
      rightKey: JoinKey,
  ): PhysicalOp =
    (
      JoinCost.estimatedRows(left),
      JoinCost.estimatedRows(right),
      WideLowering.fieldsOf(left),
      WideLowering.fieldsOf(right),
    ) match
      case (Some(leftRows), Some(rightRows), Some(leftFields), Some(rightFields))
          if leftRows < rightRows && worthSwapping(left, right, rightRows) && sameKeyKind(
            leftFields,
            rightFields,
            leftKey.ordinal,
            rightKey.ordinal,
          ) =>
        val swapped = emitJoin(right, left, rightKey, leftKey, None, outer = false)
        val spec = restoreSpec(leftFields, rightFields, leftKey.ordinal, rightKey.ordinal)
        WideLowering
          .fieldsOf(swapped)
          .fold(emitJoin(left, right, leftKey, rightKey, None, false)) { joined =>
            PhysicalOp.WideProject(
              swapped,
              Vector(com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step.Project(spec)),
              spec.map((ordinal, name) =>
                joined
                  .lift(ordinal)
                  .getOrElse(
                    throw new IllegalArgumentException(
                      s"column $ordinal outside width ${joined.size}",
                    ),
                  )
                  .copy(name = name),
              ),
            )
          }
      case _ =>
        emitJoin(left, right, leftKey, rightKey, None, outer = false)

  /**
   * A group or a join has only a guess for its size, so a small one stays where it was written.
   */
  private def worthSwapping(left: PhysicalOp, right: PhysicalOp, rightRows: Long): Boolean =
    (JoinCost.knownRows(left).isDefined && JoinCost.knownRows(right).isDefined) ||
      rightRows > PhysicalPlanner.activeConf.broadcastJoinThreshold

  private[execution] def emitJoin(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: JoinKey,
      rightKey: JoinKey,
      broadcast: Option[Boolean],
      outer: Boolean,
  ): PhysicalOp =
    val useBroadcast = broadcast.getOrElse(JoinCost.preferBroadcast(right))
    val kind = (outer, useBroadcast) match
      case (true, true) => WideJoinKind.BroadcastLeft
      case (true, false) => WideJoinKind.HashLeft
      case (false, true) => WideJoinKind.BroadcastInner
      case (false, false) => WideJoinKind.HashInner
    PhysicalOp.WideJoin(
      left,
      right,
      leftKey.ordinal,
      rightKey.ordinal,
      kind,
      leftKey.more.zip(rightKey.more),
    )

  private def sameKeyKind(
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): Boolean = (leftFields.lift(leftKey), rightFields.lift(rightKey)) match
    case (Some(leftField), Some(rightField)) => Schema.sameKind(leftField.kind, rightField.kind)
    case _ => false

  /** Original output: left columns, then right columns except the right key. */
  private def restoreSpec(
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): Vector[(Int, String)] =
    val rightWidth = rightFields.size
    val leftPart = leftFields.zipWithIndex.map { (field, ordinal) =>
      val source =
        if ordinal == leftKey then rightKey
        else rightWidth + (if ordinal < leftKey then ordinal else ordinal - 1)
      (source, field.name)
    }
    val rightPart = rightFields.zipWithIndex.collect {
      case (field, ordinal) if ordinal != rightKey => (ordinal, field.name)
    }
    leftPart ++ rightPart

  /** The wide group node [[WideLowering]] would build for this already-lowered child. */
  def lowerGroup(
      child: PhysicalOp,
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[PhysicalOp] =
    DistinctGroup
      .lower(child, fields, keys, measures)
      .orElse(oneGroup(child, fields, keys, measures))

  private def oneGroup(
      child: PhysicalOp,
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[PhysicalOp] =
    GroupShape.kernel(fields, keys, measures) match
      case Some(shape) =>
        Some(
          PhysicalOp.WideGroup(
            child,
            shape.key,
            shape.measure,
            shape.key2,
            shape.distinct,
            shape.textMin,
          ),
        )
      case None =>
        val output = GroupShape.output(fields, keys, measures)
        output.flatMap { out =>
          val at = measures.indexWhere(_.isInstanceOf[Measure.Distinct])
          val distincts = measures.count(_.isInstanceOf[Measure.Distinct])
          if distincts == 1 && at >= 0 && at != measures.length - 1 then
            // WideGroup.listed handles a Distinct only as the last measure. Move it last and
            // project the columns back so the output keeps the plan's measure order.
            measures.lift(at).flatMap { distinct =>
              val reordered = measures.patch(at, Nil, 1) :+ distinct
              GroupShape.output(fields, keys, reordered).map { _ =>
                val base = keys.size + 1
                val spec = (0 until out.size).flatMap { ordinal =>
                  out.lift(ordinal).map { field =>
                    val source =
                      if ordinal < base then ordinal
                      else
                        val measure = ordinal - base
                        if measure < at then base + measure
                        else if measure == at then base + measures.size - 1
                        else base + measure - 1
                    (source, field.name)
                  }
                }.toVector
                PhysicalOp.WideProject(
                  PhysicalOp.WideGroupList(child, keys, reordered),
                  Vector(
                    com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step.Project(spec),
                  ),
                  out,
                )
              }
            }
          else Some(PhysicalOp.WideGroupList(child, keys, measures))
        }
