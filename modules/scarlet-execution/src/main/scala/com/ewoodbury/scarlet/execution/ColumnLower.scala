package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{ColumnField, GroupShape, JoinKey, Measure, Schema}

/**
 * Builds the existing wide physical nodes from a [[ColumnOp]].
 *
 * The scan is the physical source the caller already lowered. Filter, project, compute, limit, and
 * a sort of one or more keys wrap that scan. [[lowerJoin]] rebuilds the wide join the planner
 * chooses, including the broadcast decision. An unhinted inner join whose both sides have a known
 * row count puts the smaller side on the right and projects back to the original output;
 * inner-join keys are equal, so the surviving key stands in for the dropped left key. The swap
 * stays off when those keys differ in kind, including decimal scale. A left join is not reordered.
 * [[lowerGroup]] rebuilds [[PhysicalOp.WideGroup]] or [[PhysicalOp.WideGroupList]] from the same
 * [[GroupShape]] rules. A sort of one or more supported keys lowers; an empty key list stays out.
 * Nothing here replaces the default planner.
 */
object ColumnLower:

  def lower(op: ColumnOp, scan: PhysicalOp): Option[PhysicalOp] = op match
    case ColumnOp.Scan(_) => Some(scan)
    case ColumnOp.Filter(input, column, compare) =>
      lower(input, scan).map(child => PhysicalOp.WideFilter(child, column, compare))
    case ColumnOp.Project(input, spec) =>
      lower(input, scan).map(child => PhysicalOp.WideProject(child, spec))
    case ColumnOp.Compute(input, expr, name) =>
      lower(input, scan).map(child => PhysicalOp.WideCompute(child, expr, name))
    case ColumnOp.Limit(input, count, skip) =>
      lower(input, scan).map(child => PhysicalOp.WideLimit(child, count, skip))
    case ColumnOp.Sort(input, keys) if keys.nonEmpty =>
      lower(input, scan).map(child => PhysicalOp.WideSort(child, keys))
    case ColumnOp.Join(_, _, _, _, _, _) | ColumnOp.Aggregate(_, _, _) | ColumnOp.Sort(_, _) =>
      None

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
        PhysicalOp.WideProject(
          swapped,
          restoreSpec(leftFields, rightFields, leftKey.ordinal, rightKey.ordinal),
        )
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
    if outer && useBroadcast then
      PhysicalOp.WideBroadcastLeftJoin(left, right, leftKey.ordinal, rightKey.ordinal)
    else if outer then PhysicalOp.WideHashLeftJoin(left, right, leftKey.ordinal, rightKey.ordinal)
    else if useBroadcast then
      PhysicalOp.WideBroadcastJoin(left, right, leftKey.ordinal, rightKey.ordinal)
    else PhysicalOp.WideHashJoin(left, right, leftKey.ordinal, rightKey.ordinal)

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
            shape.sum2,
          ),
        )
      case None if GroupShape.output(fields, keys, measures).isDefined =>
        Some(PhysicalOp.WideGroupList(child, keys, measures))
      case None => None
