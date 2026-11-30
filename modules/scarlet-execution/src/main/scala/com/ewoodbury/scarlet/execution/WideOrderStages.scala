package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{WideBatch, WideOrder}
import com.ewoodbury.scarlet.core.*

/**
 * Runs a gathered wide sort or limit on already-produced child partitions. Uses [[WideOrder]] for
 * the 1- and 2-key kernels the columnar path already has; the second key may be Int32, Int64, or
 * Utf8 only. More keys, a decimal key, or a Float64 second key use the in-memory comparators
 * without re-executing the child. The result stays a [[WideColumns]] partition so a later wide
 * filter or project can chain.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
private[execution] object WideOrderStages:

  def sort(
      op: WideColumnSortOp,
      inputs: Seq[Partition[_]],
      schema: Vector[ColumnField],
      query: QueryContext,
  ): Seq[Partition[WideRow]] =
    WideOrderSpill.sort(op, inputs, schema, query.conf, query.metrics).getOrElse {
      val gathered = gather(inputs, schema)
      if gathered.rows.isEmpty then empty(gathered.fields)
      else
        kernelSort(gathered.rows, gathered.fields, op.keys)
          .getOrElse(columnsOf(sortRows(gathered.rows, op.keys, gathered.fields), gathered.fields))
    }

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
    else columnsOf(sliced, gathered.fields)

  /**
   * When `tryRun` of the sort misses, reuse a lowered child in the same job. Stage the whole tree
   * only when the child also misses.
   */
  def sortAfterMiss[A](
      plan: Plan[A],
      sort: Plan.WideSortOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    WideAfterMiss.one(
      plan,
      sort.source,
      query,
      (parts, fields) =>
        WideOrderStages.sort(WideColumnSortOp(sort.keys, fields), parts, fields, query),
      staged,
    )

  /** Same child-first miss path for a wide limit. */
  def limitAfterMiss[A](
      plan: Plan[A],
      limit: Plan.WideLimitOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    WideAfterMiss.one(
      plan,
      limit.source,
      query,
      (parts, fields) =>
        WideOrderStages.limit(WideColumnLimitOp(limit.count, limit.skip, fields), parts, fields),
      staged,
    )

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

  private[execution] def compareRows(
      left: WideRow,
      right: WideRow,
      keys: Vector[(Int, Boolean)],
      fields: Vector[ColumnField],
  ): Int =
    keys.foldLeft(0) { (state, key) =>
      if state != 0 then state
      else
        val (ordinal, descending) = key
        keyOrder(left, right, ordinal, descending, kindAt(fields, ordinal))
    }

  private[execution] def packed(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
  ): Seq[Partition[WideRow]] =
    columnsOf(rows, fields)

  private[execution] def packed(
      rows: Iterator[WideRow],
      fields: Vector[ColumnField],
  ): Seq[Partition[WideRow]] =
    if fields.nonEmpty && WidePack.unique(fields) then
      val columns = WidePack.toColumns(rows, fields)
      if columns.length == 0 then empty(fields) else Seq(Partition(columns))
    else packed(rows.toVector, fields)

  private def empty(fields: Vector[ColumnField]): Seq[Partition[WideRow]] =
    if fields.isEmpty || !WidePack.unique(fields) then Seq(Partition(Vector.empty[WideRow]))
    else Seq(Partition(WidePack.toColumns(Vector.empty, fields)))

  private def columnsOf(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
  ): Seq[Partition[WideRow]] =
    if rows.isEmpty then empty(fields)
    else
      val schema =
        if fields.nonEmpty then fields
        else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      if WidePack.unique(schema) then Seq(Partition(WidePack.toColumns(rows, schema)))
      else Seq(Partition(rows))

  private def kernelSort(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[(Int, Boolean)],
  ): Option[Seq[Partition[WideRow]]] =
    if !WidePack.unique(fields) then None
    else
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
      Seq(WideBatch.encode(WidePack.toColumns(rows, fields))),
      ordinal,
      descending,
      second,
      secondDescending,
    )
    Seq(Partition(WidePack.toColumns(WideBatch.decode(batch, fields), fields)))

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

  private[execution] def sortRows(
      rows: Vector[WideRow],
      keys: Vector[(Int, Boolean)],
      fields: Vector[ColumnField],
  ): Vector[WideRow] =
    keys match
      case Vector((ordinal, descending)) =>
        orderedKind(rows, ordinal, descending, kindAt(fields, ordinal))
      case Vector((ordinal, descending), (second, secondDescending)) =>
        val kind = kindAt(fields, ordinal)
        val secondKind = kindAt(fields, second)
        orderedPair(rows, ordinal, descending, kind, second, secondDescending, secondKind)
      case other if other.size > 2 =>
        val kinds = other.map((ordinal, _) => kindAt(fields, ordinal))
        orderedKeys(rows, other, kinds)
      case other =>
        throw new IllegalArgumentException(s"sort of ${other.size} keys is not supported")

  private def orderedKind(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
  ): Vector[WideRow] = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => ordered(rows, ordinal, descending)
    case ColumnKind.Utf8 => orderedText(rows, ordinal, descending)
    case ColumnKind.Float64 => orderedDouble(rows, ordinal, descending)
    case ColumnKind.Decimal(_, _) => orderedDecimal(rows, ordinal, descending)
    case other => throw new IllegalArgumentException(s"sort column $ordinal is $other")

  private def ordered(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
  ): Vector[WideRow] =
    val values = if descending then Ordering.Long.reverse else Ordering.Long
    val ordering = Ordering.Tuple3(Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), keyOf(row, ordinal), index))(ordering)
      .map((row, _) => row)

  private val doubleAscending: Ordering[Double] =
    Ordering.fromLessThan((left, right) => java.lang.Double.compare(left, right) < 0)

  private val doubleDescending: Ordering[Double] =
    Ordering.fromLessThan((left, right) => java.lang.Double.compare(right, left) < 0)

  private def orderedDouble(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
  ): Vector[WideRow] =
    val values = if descending then doubleDescending else doubleAscending
    val ordering = Ordering.Tuple3(Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), doubleKey(row, ordinal), index))(ordering)
      .map((row, _) => row)

  private val textAscending: Ordering[String] =
    Ordering.fromLessThan((left, right) => TextRule.compare(left, right) < 0)

  private val textDescending: Ordering[String] =
    Ordering.fromLessThan((left, right) => TextRule.compare(right, left) < 0)

  private def orderedText(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
  ): Vector[WideRow] =
    val values = if descending then textDescending else textAscending
    val ordering = Ordering.Tuple3(Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), textKey(row, ordinal), index))(ordering)
      .map((row, _) => row)

  private def orderedPair(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
      second: Int,
      secondDescending: Boolean,
      secondKind: ColumnKind,
  ): Vector[WideRow] =
    rows.zipWithIndex
      .sortWith { case ((left, leftAt), (right, rightAt)) =>
        val primary = cellOrder(left, right, ordinal, descending, kind)
        if primary != 0 then primary < 0
        else
          val next = cellOrder(left, right, second, secondDescending, secondKind)
          if next != 0 then next < 0 else leftAt < rightAt
      }
      .map((row, _) => row)

  /** Later keys apply while earlier keys tie. Input order is the last key. */
  private def orderedKeys(
      rows: Vector[WideRow],
      keys: Vector[(Int, Boolean)],
      kinds: Vector[ColumnKind],
  ): Vector[WideRow] =
    rows.zipWithIndex
      .sortWith { case ((left, leftAt), (right, rightAt)) =>
        val compared = keys.zip(kinds).foldLeft(0) { (state, key) =>
          if state != 0 then state
          else
            val ((ordinal, descending), kind) = key
            keyOrder(left, right, ordinal, descending, kind)
        }
        if compared != 0 then compared < 0 else leftAt < rightAt
      }
      .map((row, _) => row)

  private def keyOrder(
      left: WideRow,
      right: WideRow,
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
  ): Int =
    val rank = absentRank(left, right, ordinal)
    if rank != 0 then rank
    else
      kind match
        case ColumnKind.Float64 =>
          val compared =
            java.lang.Double.compare(doubleKey(left, ordinal), doubleKey(right, ordinal))
          if descending then -compared else compared
        case _ => cellOrder(left, right, ordinal, descending, kind)

  private def cellOrder(
      left: WideRow,
      right: WideRow,
      ordinal: Int,
      descending: Boolean,
      kind: ColumnKind,
  ): Int =
    val rank = absentRank(left, right, ordinal)
    if rank != 0 then rank
    else
      val compared = kind match
        case ColumnKind.Int32 | ColumnKind.Int64 =>
          java.lang.Long.compare(keyOf(left, ordinal), keyOf(right, ordinal))
        case ColumnKind.Utf8 =>
          TextRule.compare(textKey(left, ordinal), textKey(right, ordinal))
        case ColumnKind.Float64 =>
          java.lang.Double.compare(doubleKey(left, ordinal), doubleKey(right, ordinal))
        case ColumnKind.Decimal(_, _) =>
          val leftKey = decimalKey(left, ordinal)
          val rightKey = decimalKey(right, ordinal)
          DecimalRules.compare(leftKey._1, leftKey._2, rightKey._1, rightKey._2)
        case other =>
          throw new IllegalArgumentException(s"sort column $ordinal is $other")
      if descending then -compared else compared

  private def kindAt(fields: Vector[ColumnField], ordinal: Int): ColumnKind =
    fields.lift(ordinal).map(_.kind).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
    }

  private val decimalAscending: Ordering[(Long, Int)] =
    Ordering.fromLessThan { (left, right) =>
      DecimalRules.compare(left._1, left._2, right._1, right._2) < 0
    }

  private val decimalDescending: Ordering[(Long, Int)] =
    Ordering.fromLessThan { (left, right) =>
      DecimalRules.compare(right._1, right._2, left._1, left._2) < 0
    }

  private def orderedDecimal(
      rows: Vector[WideRow],
      ordinal: Int,
      descending: Boolean,
  ): Vector[WideRow] =
    val values = if descending then decimalDescending else decimalAscending
    val ordering = Ordering.Tuple3(Ordering.Boolean, values, Ordering.Int)
    rows.zipWithIndex
      .sortBy((row, index) => (absent(row, ordinal), decimalKey(row, ordinal), index))(ordering)
      .map((row, _) => row)

  /** True when this cell is null. A missing ordinal is not a null key. */
  private def absent(row: WideRow, ordinal: Int): Boolean = row.cells.lift(ordinal) match
    case Some(Cell.Null) => true
    case Some(_) => false
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  /** A null sorts after a present value in both directions. Two nulls tie. */
  private def absentRank(left: WideRow, right: WideRow, ordinal: Int): Int =
    val leftAbsent = absent(left, ordinal)
    val rightAbsent = absent(right, ordinal)
    if leftAbsent == rightAbsent then 0
    else if leftAbsent then 1
    else -1

  private def decimalKey(row: WideRow, ordinal: Int): (Long, Int) = row.cells.lift(ordinal) match
    case Some(Cell.Decimal(_, scale, value)) => (value, scale)
    case Some(Cell.Null) => (0L, 0)
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def doubleKey(row: WideRow, ordinal: Int): Double = row.cells.lift(ordinal) match
    case Some(Cell.Float64(value)) => value
    case Some(Cell.Null) => 0.0
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def textKey(row: WideRow, ordinal: Int): String = row.cells.lift(ordinal) match
    case Some(Cell.Utf8(value)) => value
    case Some(Cell.Null) => ""
    case Some(other) =>
      throw new IllegalArgumentException(s"sort cell is $other")
    case None =>
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def keyOf(row: WideRow, ordinal: Int): Long =
    row.cells.lift(ordinal) match
      case Some(Cell.Int32(value)) => value.toLong
      case Some(Cell.Int64(value)) => value
      case Some(Cell.Null) => 0L
      case Some(other) =>
        throw new IllegalArgumentException(s"sort cell is $other")
      case None =>
        throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")

  private def rowsOf(data: Iterable[?]): Iterator[WideRow] =
    data.iterator.flatMap {
      case row: WideRow => Some(row)
      case _ => None
    }
