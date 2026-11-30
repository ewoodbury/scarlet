package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{WideBatch, WideOrder}
import com.ewoodbury.scarlet.core.*

/**
 * Runs a gathered wide sort or limit on already-produced child partitions. Uses [[WideOrder]] for
 * the 1- and 2-key kernels the columnar path already has; the second key may be Int32, Int64, or
 * Utf8 only. More keys, a decimal key, or a Float64 second key fall back to the [[WideOrderRows]]
 * comparators without re-executing the child. The result stays a [[WideColumns]] partition so a
 * later wide filter or project can chain.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
private[execution] object WideOrderStages:

  def sort(
      op: WideColumnSortOp,
      inputs: Seq[Partition[_]],
      schema: Vector[ColumnField] = Vector.empty,
  ): Seq[Partition[WideRow]] =
    val gathered = gather(inputs, schema)
    if gathered.rows.isEmpty then empty(gathered.fields)
    else
      kernelSort(gathered.rows, gathered.fields, op.keys)
        .getOrElse(
          columnsOf(
            WideOrderRows.sortRows(gathered.rows, op.keys, gathered.fields),
            gathered.fields,
          ),
        )

  def limit(
      op: WideColumnLimitOp,
      inputs: Seq[Partition[_]],
      schema: Vector[ColumnField] = Vector.empty,
  ): Seq[Partition[WideRow]] =
    require(op.count >= 0, "limit must not be negative")
    require(op.skip >= 0, "offset must not be negative")
    val gathered = gather(inputs, schema)
    val sliced = gathered.rows.iterator.drop(op.skip).take(op.count).toVector
    if sliced.isEmpty then empty(gathered.fields)
    else Seq(Partition(WideStepRows.toColumns(sliced, gathered.fields)))

  /**
   * When `tryRun` of the sort misses, reuse a lowered child in the same job. Stage the whole tree
   * only when the child also misses.
   */
  def sortAfterMiss[A](
      plan: Plan[A],
      sort: Plan.WideSortOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    afterMiss(
      plan,
      sort.source,
      query,
      (parts, fields) => WideOrderStages.sort(WideColumnSortOp(sort.keys, fields), parts, fields),
      staged,
      WideOrderRows.sort(sort).asInstanceOf[Seq[Partition[A]]],
    )

  /** Same child-first miss path for a wide limit. */
  def limitAfterMiss[A](
      plan: Plan[A],
      limit: Plan.WideLimitOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    afterMiss(
      plan,
      limit.source,
      query,
      (parts, fields) =>
        WideOrderStages.limit(WideColumnLimitOp(limit.count, limit.skip, fields), parts, fields),
      staged,
      WideOrderRows.limit(limit).asInstanceOf[Seq[Partition[A]]],
    )

  private def afterMiss[A](
      plan: Plan[A],
      source: Plan[WideRow],
      query: QueryContext,
      apply: (Seq[Partition[WideRow]], Vector[ColumnField]) => Seq[Partition[WideRow]],
      staged: => Seq[Partition[A]],
      rows: => Seq[Partition[A]],
  ): Seq[Partition[A]] =
    ColumnarPlanner.tryRun(source, query) match
      case Some(parts) =>
        apply(parts, WideFields.known(source).getOrElse(Vector.empty[ColumnField]))
          .asInstanceOf[Seq[Partition[A]]]
      case None =>
        if StageBuilderWide.stageable(plan) then staged else rows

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

  private def empty(fields: Vector[ColumnField]): Seq[Partition[WideRow]] =
    if fields.isEmpty then Seq(Partition(Vector.empty[WideRow]))
    else Seq(Partition(WideStepRows.toColumns(Vector.empty, fields)))

  private def columnsOf(
      parts: Seq[Partition[WideRow]],
      fields: Vector[ColumnField],
  ): Seq[Partition[WideRow]] =
    val rows = parts.iterator.flatMap(_.data.iterator).toVector
    if rows.isEmpty then empty(fields)
    else
      val schema =
        if fields.nonEmpty then fields
        else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      Seq(Partition(WideStepRows.toColumns(rows, schema)))

  private def kernelSort(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[(Int, Boolean)],
  ): Option[Seq[Partition[WideRow]]] =
    keys match
      case Vector((ordinal, descending)) if kernelSortable(fields, ordinal) =>
        Some(runSort(rows, fields, ordinal, descending, None, false))
      case Vector((ordinal, descending), (second, secondDescending))
          if kernelSortable(fields, ordinal) && kernelSecondSortable(fields, second) =>
        Some(runSort(rows, fields, ordinal, descending, Some(second), secondDescending))
      case _ =>
        None

  private def runSort(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      ordinal: Int,
      descending: Boolean,
      second: Option[Int],
      secondDescending: Boolean,
  ): Seq[Partition[WideRow]] =
    val batch = WideOrder.sort(
      Seq(WideBatch.encode(WideStepRows.toColumns(rows, fields))),
      ordinal,
      descending,
      second,
      secondDescending,
    )
    Seq(Partition(WideStepRows.toColumns(WideBatch.decode(batch, fields), fields)))

  private def kernelSortable(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists { field =>
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Utf8 => true
        case _ => false
    }

  /** The WideOrder 2-key kernel does not accept a Float64 second key. */
  private def kernelSecondSortable(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists { field =>
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 => true
        case _ => false
    }

  private def rowsOf(data: Iterable[?]): Iterator[WideRow] =
    data.iterator.flatMap {
      case row: WideRow => Some(row)
      case _ => None
    }
