package com.ewoodbury.scarlet.parquet.internal

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.TextRule

/**
 * Exact footer aggregates for a [[ParquetReaderInternal.ParquetTable]]. `None` means the scan must
 * run. A decided SQL null is [[Cell.Null]], not `None`.
 */
private[scarlet] object ParquetAggregates:

  def countRows(source: TableSource): Option[Long] =
    meta(source).flatMap(countOf)

  def countPresent(source: TableSource, ordinal: Int): Option[Long] =
    meta(source).flatMap(presentOf(_, ordinal))

  def minimum(source: TableSource, ordinal: Int): Option[Cell] =
    written(source, ordinal).flatMap(extremum(_, source.schema, ordinal, least = true))

  def maximum(source: TableSource, ordinal: Int): Option[Cell] =
    written(source, ordinal).flatMap(extremum(_, source.schema, ordinal, least = false))

  /**
   * Sum of an integer column whose every present value is one constant. `None` when a group is not
   * that constant, so the scan still runs. An empty column, or only nulls, is [[Cell.Null]]. The
   * product wraps the way a long sum of the same value wraps.
   */
  def integerSum(source: TableSource, ordinal: Int): Option[Cell] =
    constant(source, ordinal).flatMap { (present, cell) =>
      if present == 0L then Some(Cell.Null)
      else asLong(cell).map(value => Cell.Int64(value * present))
    }

  /**
   * Distinct count when every present value is one constant. Nulls are not values. `None` when a
   * group is not that constant.
   */
  def distinctCount(source: TableSource, ordinal: Int): Option[Long] =
    constant(source, ordinal).map { (present, _) =>
      if present == 0L then 0L else 1L
    }

  /** Present rows and the one value they share, or `None` when the footer cannot decide. */
  private def constant(source: TableSource, ordinal: Int): Option[(Long, Cell)] =
    for
      present <- countPresent(source, ordinal)
      low <- minimum(source, ordinal)
      high <- maximum(source, ordinal)
      if sameCell(low, high)
    yield (present, low)

  private def asLong(cell: Cell): Option[Long] = cell match
    case Cell.Int32(value) => Some(value.toLong)
    case Cell.Int64(value) => Some(value)
    case Cell.Date(value) => Some(value.toLong)
    case _ => None

  private def sameCell(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Null, Cell.Null) => true
    case (Cell.Int32(a), Cell.Int32(b)) => a == b
    case (Cell.Int64(a), Cell.Int64(b)) => a == b
    case (Cell.Date(a), Cell.Date(b)) => a == b
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case _ => false

  /**
   * The row groups' ranges of an integer-like column added up, over the range of the whole file.
   * It is about 1 when the file is in the column's order, and near the number of groups when each
   * group covers every value. `None` when a group lacks an exact bound.
   */
  def spread(source: TableSource, ordinal: Int): Option[Cell] =
    written(source, ordinal).flatMap { found =>
      def width(groups: Vector[ParquetMeta.RowGroupMeta]): Option[Double] =
        val part = found.copy(rowGroups = groups)
        for
          low <- extremum(part, source.schema, ordinal, least = true).flatMap(position)
          high <- extremum(part, source.schema, ordinal, least = false).flatMap(position)
        yield high - low + 1.0
      val groups = found.rowGroups.filter(_.numRows > 0L)
      val parts = groups.map(group => width(Vector(group)))
      width(groups)
        .filter(_ => parts.forall(_.isDefined))
        .map(whole => Cell.Float64(parts.flatten.sum / whole))
    }

  private def position(cell: Cell): Option[Double] = cell match
    case Cell.Int32(value) => Some(value.toDouble)
    case Cell.Int64(value) => Some(value.toDouble)
    case Cell.Date(days) => Some(days.toDouble)
    case Cell.Timestamp(micros) => Some(micros.toDouble)
    case Cell.Decimal(_, _, value) => Some(value.toDouble)
    case _ => None

  /**
   * Min or max of one leaf from row-group statistics. `None` when a non-empty group lacks an exact
   * bound the engine can order. Every group empty or all-null is [[Cell.Null]].
   */
  private[parquet] def extremum(
      meta: ParquetMeta.FileMeta,
      schema: Vector[ColumnField],
      ordinal: Int,
      least: Boolean,
  ): Option[Cell] =
    (schema.lift(ordinal), meta.leaves.lift(ordinal)) match
      case (Some(field), Some(leaf)) if leaf.kind == field.kind =>
        foldExtremum(meta, leaf, field, ordinal, least)
      case _ => None

  private def meta(source: TableSource): Option[ParquetMeta.FileMeta] = source match
    case table: ParquetReaderInternal.ParquetTable => Some(table.footer)
    case _ => None

  /** Only when the bounds of the column have one meaning in all files. */
  private def written(source: TableSource, ordinal: Int): Option[ParquetMeta.FileMeta] =
    source match
      case table: ParquetReaderInternal.ParquetTable => table.footerOf(ordinal)
      case _ => None

  private def countOf(meta: ParquetMeta.FileMeta): Option[Long] =
    meta.rowGroups.foldLeft(Option(0L)) { (total, group) =>
      total.flatMap { found =>
        if group.numRows < 0L then None else Some(found + group.numRows)
      }
    }

  private def presentOf(meta: ParquetMeta.FileMeta, ordinal: Int): Option[Long] =
    if ordinal < 0 || ordinal >= meta.leaves.length then None
    else
      meta.rowGroups.foldLeft(Option(0L)) { (acc, group) =>
        acc.flatMap { total =>
          if group.numRows == 0L then Some(total)
          else
            group.chunks.lift(ordinal).flatMap(_.statistics).flatMap(_.nullCount) match
              case Some(nulls) if nulls >= 0L && nulls <= group.numRows =>
                Some(total + (group.numRows - nulls))
              case _ => None
        }
      }

  private def foldExtremum(
      meta: ParquetMeta.FileMeta,
      leaf: LeafSchema,
      field: ColumnField,
      ordinal: Int,
      least: Boolean,
  ): Option[Cell] =
    field.kind match
      case ColumnKind.Float32 | ColumnKind.Float64 | ColumnKind.Bool => None
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time | ColumnKind.Decimal(_, _) | ColumnKind.Utf8 =>
        val orderKnown = meta.columnOrders.lift(ordinal).contains(true)
        val folded = meta.rowGroups.foldLeft(Option(Option.empty[Cell])) { (acc, group) =>
          acc.flatMap(best => absorb(group, leaf, field, ordinal, orderKnown, least, best))
        }
        folded.map(_.getOrElse(Cell.Null))
      case _ => None

  private def absorb(
      group: ParquetMeta.RowGroupMeta,
      leaf: LeafSchema,
      field: ColumnField,
      ordinal: Int,
      orderKnown: Boolean,
      least: Boolean,
      best: Option[Cell],
  ): Option[Option[Cell]] =
    if group.numRows == 0L then Some(best)
    else
      group.chunks.lift(ordinal) match
        case None => None
        case Some(chunk) =>
          val nulls = chunk.statistics.flatMap(_.nullCount)
          if nulls.exists(count => count < 0L || count > group.numRows) then None
          else if nulls.contains(group.numRows) then Some(best)
          else
            chunk.statistics.flatMap(sideCell(_, leaf, field, orderKnown, least)) match
              case None => None
              case Some(cell) => Some(Some(best.fold(cell)(tighter(_, cell, least))))

  private def sideCell(
      stats: ParquetMeta.ChunkStatistics,
      leaf: LeafSchema,
      field: ColumnField,
      orderKnown: Boolean,
      least: Boolean,
  ): Option[Cell] =
    field.kind match
      case ColumnKind.Utf8 =>
        val (minBytes, maxBytes) = ParquetPageEval.usableText(stats, orderKnown)
        val chosen = if least then minBytes else maxBytes
        chosen.flatMap(utf8).map(Cell.Utf8(_))
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time | ColumnKind.Decimal(_, _) =>
        val exact = if least then stats.minExact else stats.maxExact
        val bytes = if least then stats.minBytes else stats.maxBytes
        if exact then bytes.flatMap(integerCell(field.kind, _, leaf)) else None
      case _ => None

  private def integerCell(kind: ColumnKind, bytes: Array[Byte], leaf: LeafSchema): Option[Cell] =
    ParquetMeta.statLong(leaf.physical, bytes).flatMap { value =>
      kind match
        case ColumnKind.Int32 => Some(Cell.Int32(value.toInt))
        case ColumnKind.Int64 => Some(Cell.Int64(value))
        case ColumnKind.Date => Some(Cell.Date(value.toInt))
        case ColumnKind.Timestamp =>
          // Footer bounds are in the leaf's unit; Timestamp stores micros.
          Some(Cell.Timestamp(if leaf.timestampMillis then value * 1000L else value))
        case ColumnKind.Time =>
          Some(Cell.Time(if leaf.timeMillis then value * 1000L else value))
        case ColumnKind.Decimal(precision, scale) => Some(Cell.Decimal(precision, scale, value))
        case _ => None
    }

  private def utf8(bytes: Array[Byte]): Option[String] =
    val text = new String(bytes, StandardCharsets.UTF_8)
    val encoded = text.getBytes(StandardCharsets.UTF_8)
    if java.util.Arrays.equals(encoded, bytes) then Some(text) else None

  private def tighter(left: Cell, right: Cell, least: Boolean): Cell = (left, right) match
    case (Cell.Int32(a), Cell.Int32(b)) => Cell.Int32(pick(a.toLong, b.toLong, least).toInt)
    case (Cell.Int64(a), Cell.Int64(b)) => Cell.Int64(pick(a, b, least))
    case (Cell.Date(a), Cell.Date(b)) => Cell.Date(pick(a.toLong, b.toLong, least).toInt)
    case (Cell.Timestamp(a), Cell.Timestamp(b)) => Cell.Timestamp(pick(a, b, least))
    case (Cell.Decimal(precision, scale, a), Cell.Decimal(_, _, b)) =>
      Cell.Decimal(precision, scale, pick(a, b, least))
    case (Cell.Utf8(a), Cell.Utf8(b)) => Cell.Utf8(pickText(a, b, least))
    case _ => left

  private def pick(left: Long, right: Long, least: Boolean): Long =
    if least == (left <= right) then left else right

  private def pickText(left: String, right: String, least: Boolean): String =
    if least == (TextRule.compare(left, right) <= 0) then left else right
