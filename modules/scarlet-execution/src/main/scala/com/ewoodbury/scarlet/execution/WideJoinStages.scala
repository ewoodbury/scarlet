package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{WideBatch, WideJoin}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.api.RunnableTask

/**
 * Runs a wide join on already-produced child partitions, or on hash-shuffled `(key, row)` slices.
 * Uses [[WideJoin.probe]] only when the keys are int or long, matching the kernel gate; every
 * other shape is refused with the [[WideJoinRows]] message, not a crash inside the kernel. The
 * result is one [[WideColumns]] partition. A repeated output name is uniquified so a SQL join that
 * keeps both copies of a column can still feed a later compute or project.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Var",
  ),
)
private[execution] object WideJoinStages:

  /**
   * Map child partitions to `(key, (index, row))` pairs for a job-scoped keyed shuffle write. A
   * null key is dropped, matching [[WideJoin]]. Indices are `Long` encounter positions in
   * input-partition order.
   */
  def toKeyed(
      inputs: Seq[Partition[_]],
      key: Int,
  ): Seq[Partition[(Any, Any)]] =
    var at = 0L
    inputs.map { part =>
      val pairs = rowsOf(part.data).flatMap { row =>
        keyOf(row, key).map { hashed =>
          val pair: (Any, Any) = (hashed, (at, row))
          at += 1L
          pair
        }
      }.toVector
      Partition(pairs)
    }

  /**
   * When `tryRun` of the join misses, reuse lowered children in the same job. Stage the whole tree
   * only when a child also misses.
   */
  def joinAfterMiss[A](
      plan: Plan[A],
      join: Plan.WideJoinOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    afterMiss(
      plan,
      join.left,
      join.right,
      query,
      (left, right, leftFields, rightFields) =>
        joinSides(
          WideColumnJoinOp(
            join.leftKey,
            join.rightKey,
            leftFields,
            rightFields,
            outer = false,
            broadcast = join.broadcast.getOrElse(
              ColumnarPlanner.lower(join.right, query).exists(JoinCost.preferBroadcast),
            ),
          ),
          left,
          right,
        ),
      staged,
      WideJoinRows.partitions(join).asInstanceOf[Seq[Partition[A]]],
    )

  def leftJoinAfterMiss[A](
      plan: Plan[A],
      join: Plan.WideLeftJoinOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    afterMiss(
      plan,
      join.left,
      join.right,
      query,
      (left, right, leftFields, rightFields) =>
        joinSides(
          WideColumnJoinOp(
            join.leftKey,
            join.rightKey,
            leftFields,
            rightFields,
            outer = true,
            broadcast = join.broadcast.getOrElse(
              ColumnarPlanner.lower(join.right, query).exists(JoinCost.preferBroadcast),
            ),
          ),
          left,
          right,
        ),
      staged,
      WideJoinRows.leftPartitions(join).asInstanceOf[Seq[Partition[A]]],
    )

  /**
   * Per-shuffle-partition probe of already-hashed slices, or a broadcast build against each left
   * slice. Each task is a [[RunnableTask]] submitted with `submitWithRetry`.
   */
  def probeTask(
      op: WideColumnJoinOp,
      left: Partition[_],
      right: Iterable[(Long, WideRow)],
  ): RunnableTask[Any, (Long, WideRow)] =
    ProbeTask(op, left, right.toVector)

  def rightRows(part: Partition[_]): Iterator[(Long, WideRow)] =
    numberedRows(part)

  /** Concatenate per-task outputs and sort by left first-seen index (O(J log J)). */
  def mergeSlices(
      op: WideColumnJoinOp,
      inputs: Seq[Partition[_]],
  ): Seq[Partition[WideRow]] =
    val groups = inputs.iterator.flatMap(part => numberedGroups(part)).toArray
    groups.sortInPlaceBy(_._1)
    val fields = outputSchema(op)
    if groups.isEmpty then empty(fields)
    else
      columnsOf(
        Vector.from(groups.iterator.map(_._2)),
        if fields.nonEmpty then fields
        else groups.headOption.map(_._2.fields).getOrElse(Vector.empty[ColumnField]),
      )

  private final case class ProbeTask(
      op: WideColumnJoinOp,
      left: Partition[_],
      right: Vector[(Long, WideRow)],
  ) extends RunnableTask[Any, (Long, WideRow)]:
    def run(): Partition[(Long, WideRow)] =
      val numbered = numberedRows(left).toArray
      numbered.sortInPlaceBy(_._1)
      if numbered.isEmpty then Partition(Vector.empty[(Long, WideRow)])
      else Partition(probeSlice(op, numbered, right))

  private def afterMiss[A](
      plan: Plan[A],
      left: Plan[WideRow],
      right: Plan[WideRow],
      query: QueryContext,
      apply: (
          Seq[Partition[WideRow]],
          Seq[Partition[WideRow]],
          Vector[ColumnField],
          Vector[ColumnField],
      ) => Seq[Partition[WideRow]],
      staged: => Seq[Partition[A]],
      rows: => Seq[Partition[A]],
  ): Seq[Partition[A]] =
    /* tryRun hits when the join missed but a child still lowers (columnar on, lowerable scan or
     * filter). */
    val leftParts =
      if ColumnarPlanner.lower(left, query).isDefined then ColumnarPlanner.tryRun(left, query)
      else None
    val rightParts =
      if ColumnarPlanner.lower(right, query).isDefined then ColumnarPlanner.tryRun(right, query)
      else None
    (leftParts, rightParts) match
      case (Some(leftOut), Some(rightOut)) =>
        val leftFields = WideFields.known(left).getOrElse(Vector.empty[ColumnField])
        val rightFields = WideFields.known(right).getOrElse(Vector.empty[ColumnField])
        apply(leftOut, rightOut, leftFields, rightFields).asInstanceOf[Seq[Partition[A]]]
      case _ =>
        if StageBuilderWide.stageable(plan) then staged else rows

  private def joinSides(
      op: WideColumnJoinOp,
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
  ): Seq[Partition[WideRow]] =
    val leftRows = gather(left, op.leftFields)
    val rightRows = gather(right, op.rightFields)
    emit(op, leftRows.rows, leftRows.fields, rightRows.rows, rightRows.fields)

  private def probeSlice(
      op: WideColumnJoinOp,
      left: Array[(Long, WideRow)],
      right: Vector[(Long, WideRow)],
  ): Vector[(Long, WideRow)] =
    val leftFields =
      if op.leftFields.nonEmpty then op.leftFields
      else left.headOption.map(_._2.fields).getOrElse(Vector.empty[ColumnField])
    val rightFields =
      if op.rightFields.nonEmpty then op.rightFields
      else right.headOption.map(_._2.fields).getOrElse(Vector.empty[ColumnField])
    val leftRows = Vector.from(left.iterator.map(_._2))
    val rightRows = right.map(_._2)
    kernelProbe(op, left, leftFields, rightRows, rightFields).getOrElse {
      val folded =
        if op.outer then
          WideJoinRows.leftJoinRows(
            leftRows,
            leftFields,
            rightRows,
            rightFields,
            op.leftKey,
            op.rightKey,
          )
        else
          WideJoinRows.joinRows(
            leftRows,
            leftFields,
            rightRows,
            rightFields,
            op.leftKey,
            op.rightKey,
          )
      attachIndices(left, folded.iterator.flatMap(part => rowsOf(part.data)).toVector, op.leftKey)
    }

  private def kernelProbe(
      op: WideColumnJoinOp,
      left: Array[(Long, WideRow)],
      leftFields: Vector[ColumnField],
      rightRows: Vector[WideRow],
      rightFields: Vector[ColumnField],
  ): Option[Vector[(Long, WideRow)]] =
    if !joinable(leftFields, rightFields, op.leftKey, op.rightKey) then None
    else
      val indexField = ColumnField("__join_idx", ColumnKind.Int64)
      val indexedFields = indexField +: leftFields
      val indexedRows = Vector.from(left.iterator.map { case (at, row) =>
        WideRow(indexedFields, Cell.Int64(at) +: row.cells)
      })
      val leftBatch = WideBatch.encode(WideStepRows.toColumns(indexedRows, indexedFields))
      val rightBatch = WideBatch.encode(WideStepRows.toColumns(rightRows, rightFields))
      val (out, batch) =
        if op.outer then
          WideJoin.probeLeft(
            Seq(leftBatch),
            Seq(rightBatch),
            indexedFields,
            rightFields,
            op.leftKey + 1,
            op.rightKey,
          )
        else
          WideJoin.probe(
            Seq(leftBatch),
            Seq(rightBatch),
            indexedFields,
            rightFields,
            op.leftKey + 1,
            op.rightKey,
          )
      val fields = out.drop(1)
      Some(
        WideBatch
          .decode(batch, out)
          .map { row =>
            val at = row.cells.headOption match
              case Some(Cell.Int64(index)) => index
              case other =>
                throw new IllegalStateException(
                  s"expected an Int64 join index, found $other",
                )
            (at, WideRow(fields, row.cells.drop(1)))
          },
      )

  private def emit(
      op: WideColumnJoinOp,
      leftRows: Vector[WideRow],
      leftFields: Vector[ColumnField],
      rightRows: Vector[WideRow],
      rightFields: Vector[ColumnField],
  ): Seq[Partition[WideRow]] =
    if joinable(leftFields, rightFields, op.leftKey, op.rightKey) then
      val leftBatch = WideBatch.encode(WideStepRows.toColumns(leftRows, leftFields))
      val rightBatch = WideBatch.encode(WideStepRows.toColumns(rightRows, rightFields))
      val (out, batch) =
        if op.outer && op.broadcast then
          WideJoin.broadcastLeft(
            Seq(leftBatch),
            Seq(rightBatch),
            leftFields,
            rightFields,
            op.leftKey,
            op.rightKey,
          )
        else if op.outer then
          WideJoin.hashLeft(
            Seq(leftBatch),
            Seq(rightBatch),
            leftFields,
            rightFields,
            op.leftKey,
            op.rightKey,
          )
        else if op.broadcast then
          WideJoin.broadcast(
            Seq(leftBatch),
            Seq(rightBatch),
            leftFields,
            rightFields,
            op.leftKey,
            op.rightKey,
          )
        else
          WideJoin.hash(
            Seq(leftBatch),
            Seq(rightBatch),
            leftFields,
            rightFields,
            op.leftKey,
            op.rightKey,
          )
      columnsOf(WideBatch.decode(batch, out), out)
    else if op.outer then
      WideJoinRows.leftJoinRows(
        leftRows,
        leftFields,
        rightRows,
        rightFields,
        op.leftKey,
        op.rightKey,
      )
    else
      WideJoinRows.joinRows(
        leftRows,
        leftFields,
        rightRows,
        rightFields,
        op.leftKey,
        op.rightKey,
      )

  private def attachIndices(
      left: Array[(Long, WideRow)],
      output: Vector[WideRow],
      leftKey: Int,
  ): Vector[(Long, WideRow)] =
    val pending = left.iterator.filter { case (_, row) => keyOf(row, leftKey).isDefined }.toArray
    var at = 0
    output.map { row =>
      val index =
        if at < pending.length then
          val current = pending(at)._1
          at += 1
          current
        else 0L
      (index, row)
    }

  private def joinable(
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): Boolean =
    def kind(fields: Vector[ColumnField], ordinal: Int): Option[ColumnKind] =
      if ordinal >= 0 && ordinal < fields.size then Some(fields(ordinal).kind) else None
    (kind(leftFields, leftKey), kind(rightFields, rightKey)) match
      case (Some(ColumnKind.Int32), Some(ColumnKind.Int32)) => true
      case (Some(ColumnKind.Int64), Some(ColumnKind.Int64)) => true
      case _ => false

  private def outputSchema(op: WideColumnJoinOp): Vector[ColumnField] =
    if op.leftFields.isEmpty || op.rightFields.isEmpty then Vector.empty
    else
      try WideJoinRows.outputFields(op.leftFields, op.rightFields, op.leftKey, op.rightKey)
      catch case _: IllegalArgumentException => Vector.empty

  private final case class Gathered(rows: Vector[WideRow], fields: Vector[ColumnField])

  private def gather(inputs: Seq[Partition[_]], schema: Vector[ColumnField]): Gathered =
    val acc = inputs.foldLeft(Gathered(Vector.empty[WideRow], Vector.empty[ColumnField])) {
      (state, part) =>
        val (partRows, partFields) = part.data match
          case columns: WideColumns =>
            (columns.iterator.toVector, columns.fields)
          case other =>
            val taken = rowsOf(other).toVector
            (taken, taken.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField]))
        val fields =
          if state.fields.nonEmpty then state.fields
          else if partFields.nonEmpty then partFields
          else state.fields
        Gathered(state.rows ++ partRows, fields)
    }
    Gathered(acc.rows, if acc.fields.nonEmpty then acc.fields else schema)

  private def columnsOf(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
  ): Seq[Partition[WideRow]] =
    if rows.isEmpty then empty(fields)
    else
      val schema =
        if fields.nonEmpty then fields
        else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      Seq(Partition(WideStepRows.toColumns(rows, schema)))

  private def empty(fields: Vector[ColumnField]): Seq[Partition[WideRow]] =
    if fields.isEmpty then Seq(Partition(Vector.empty[WideRow]))
    else Seq(Partition(WideStepRows.toColumns(Vector.empty, fields)))

  private def keyOf(row: WideRow, key: Int): Option[Any] =
    row.cells.lift(key) match
      case Some(Cell.Null) | None => None
      case Some(cell) => Some(cellValue(cell))

  private def cellValue(cell: Cell): Any = cell match
    case Cell.Int32(value) => value
    case Cell.Int64(value) => value
    case other => other

  private def numberedRows(part: Partition[_]): Iterator[(Long, WideRow)] =
    part.data.iterator.map {
      case (_, (index: Long, row: WideRow)) => (index, row)
      case other =>
        throw new IllegalStateException(
          s"expected (key, (Long, WideRow)), found ${other.getClass.getName}",
        )
    }

  private def numberedGroups(part: Partition[_]): Iterator[(Long, WideRow)] =
    part.data.iterator.map {
      case (index: Long, row: WideRow) => (index, row)
      case other =>
        throw new IllegalStateException(
          s"expected (Long, WideRow), found ${other.getClass.getName}",
        )
    }

  private def rowsOf(data: Iterable[?]): Iterator[WideRow] =
    data.iterator.flatMap {
      case row: WideRow => Some(row)
      case _ => None
    }
