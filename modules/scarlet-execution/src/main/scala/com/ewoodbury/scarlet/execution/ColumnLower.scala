package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{ColumnField, GroupShape, JoinKey, Measure, Schema}

/**
 * Builds the wide join and group nodes for already-lowered children. [[lowerJoin]] rebuilds the
 * wide join the planner chooses, including the broadcast decision. An unhinted inner join whose
 * both sides have a known row count puts the smaller side on the right and projects back to the
 * original output; inner-join keys are equal, so the surviving key stands in for the dropped left
 * key. The swap stays off when those keys differ in kind, including decimal scale. A left join is
 * not reordered. [[lowerGroup]] rebuilds [[PhysicalOp.WideGroup]] or [[PhysicalOp.WideGroupList]]
 * from the same [[com.ewoodbury.scarlet.core.GroupShape]] rules. Nothing here replaces the default
 * planner.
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
      JoinCost.knownRows(left),
      JoinCost.knownRows(right),
      WideLowering.fieldsOf(left),
      WideLowering.fieldsOf(right),
    ) match
      case (Some(leftRows), Some(rightRows), Some(leftFields), Some(rightFields))
          if leftRows < rightRows && sameKeyKind(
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
              Vector(com.ewoodbury.scarlet.columnar.NarrowPipeline.Step.Project(spec)),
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

  private def emitJoin(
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
    PhysicalOp.WideJoin(left, right, leftKey.ordinal, rightKey.ordinal, kind)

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
      case None if GroupShape.output(fields, keys, measures).isDefined =>
        Some(PhysicalOp.WideGroupList(child, keys, measures))
      case None => None
