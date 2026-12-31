package com.ewoodbury.scarlet.parquet.internal

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.ColumnStatistics

/**
 * Row-group and page pruning from a pushed [[TablePredicate]] and the file's page statistics. Kept
 * separate from [[ParquetPredicateEval]], which evaluates predicates over decoded columns. A
 * result of `None` means the predicate cannot be decided from the statistics; the caller keeps the
 * row group or page, so a group that might match is never dropped.
 */
private[parquet] object ParquetPageEval:
  /**
   * Usable UTF-8 bounds for one column. An inexact side is dropped, and so is a deprecated side
   * whose order is unknown.
   */
  final case class TextBound(name: String, min: Option[Array[Byte]], max: Option[Array[Byte]])

  /**
   * One row group's page indexes, already checked to share one first-row sequence. `orders` is
   * empty when the file did not name a column order.
   */
  final case class IndexedPages(
      leaves: Vector[LeafSchema],
      orders: Vector[Boolean],
      locations: Vector[Vector[ParquetMeta.PageLocation]],
      stats: Vector[Vector[ParquetMeta.PageStats]],
      numRows: Long,
  )

  /**
   * `min_value` / `max_value` are ordered by the type. Deprecated `min` / `max` are used only when
   * the column order is the type order. A truncated side is dropped so a bound never excludes a
   * row that could still match.
   */
  def usableText(
      stats: ParquetMeta.ChunkStatistics,
      orderKnown: Boolean,
  ): (Option[Array[Byte]], Option[Array[Byte]]) =
    val min = if stats.minExact && (stats.minIsValue || orderKnown) then stats.minBytes else None
    val max = if stats.maxExact && (stats.maxIsValue || orderKnown) then stats.maxBytes else None
    (min, max)

  /**
   * Whether a row group can contain a match. Integer-like bounds and UTF-8 bounds are decided in
   * one walk, so an `OR` across a string and an integer is not required to fail both. `NOT` is
   * never pruned. A missing bound keeps the group.
   */
  def groupMayMatch(
      predicate: TablePredicate,
      schema: Vector[ColumnField],
      stats: Vector[ColumnStatistics],
      text: Vector[TextBound],
  ): Boolean = predicate match
    case TablePredicate.Compare(column, op, value) =>
      compareGroup(column, op, value, schema, stats, text)
    case TablePredicate.IsNull(column) =>
      stats.find(_.name == column) match
        case Some(found) => !found.nullCount.contains(0L)
        case None => true
    case TablePredicate.IsNotNull(column) =>
      stats.find(_.name == column) match
        case Some(found) => !found.allNull
        case None => true
    case TablePredicate.And(left, right) =>
      groupMayMatch(left, schema, stats, text) && groupMayMatch(right, schema, stats, text)
    case TablePredicate.Or(left, right) =>
      groupMayMatch(left, schema, stats, text) || groupMayMatch(right, schema, stats, text)
    case TablePredicate.Not(_) => true

  /**
   * Pages to read, or `None` when the predicate cannot skip a page. A mask is returned only when
   * at least one page is dropped. `NOT` does not skip. `AND` intersects and `OR` unions.
   */
  def pageKeep(predicate: TablePredicate, indexed: IndexedPages): Option[Vector[Boolean]] =
    pagesOf(predicate, indexed).filter(_.exists(_ == false))

  private def compareGroup(
      column: String,
      op: TableCompareOp,
      value: Cell,
      schema: Vector[ColumnField],
      stats: Vector[ColumnStatistics],
      text: Vector[TextBound],
  ): Boolean =
    val decided =
      for
        field <- schema.find(_.name == column)
        found <- stats.find(_.name == column)
      yield numericBound(field.kind, value) match
        case Some(bound) => compareLong(op, bound, found.min, found.max, found.allNull)
        case None =>
          text.find(_.name == column) match
            case Some(bound) =>
              value match
                case Cell.Utf8(constant) =>
                  compareUnsigned(
                    op,
                    constant.getBytes(StandardCharsets.UTF_8),
                    bound.min,
                    bound.max,
                    found.allNull,
                  )
                case _ => keepWithoutBound(op, found.allNull)
            case None => keepWithoutBound(op, found.allNull)
    decided.getOrElse(true)

  private def keepWithoutBound(op: TableCompareOp, allNull: Boolean): Boolean =
    op match
      case TableCompareOp.Like | TableCompareOp.Unlike => true
      case _ => !allNull

  private def compareLong(
      op: TableCompareOp,
      bound: Long,
      min: Option[Long],
      max: Option[Long],
      allNull: Boolean,
  ): Boolean =
    if allNull then false
    else
      op match
        case TableCompareOp.Gt => max.forall(_ > bound)
        case TableCompareOp.Ge => max.forall(_ >= bound)
        case TableCompareOp.Lt => min.forall(_ < bound)
        case TableCompareOp.Le => min.forall(_ <= bound)
        case TableCompareOp.Eq => min.forall(_ <= bound) && max.forall(_ >= bound)
        case TableCompareOp.Ne => !(min.contains(bound) && max.contains(bound))
        case TableCompareOp.Like | TableCompareOp.Unlike => true

  private def compareUnsigned(
      op: TableCompareOp,
      bound: Array[Byte],
      min: Option[Array[Byte]],
      max: Option[Array[Byte]],
      allNull: Boolean,
  ): Boolean =
    if allNull then false
    else
      op match
        case TableCompareOp.Gt =>
          max.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) > 0)
        case TableCompareOp.Ge =>
          max.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) >= 0)
        case TableCompareOp.Lt =>
          min.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) < 0)
        case TableCompareOp.Le =>
          min.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) <= 0)
        case TableCompareOp.Eq =>
          min.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) <= 0) &&
          max.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) >= 0)
        case TableCompareOp.Ne =>
          !(min.exists(bytes => java.util.Arrays.compareUnsigned(bytes, bound) == 0) &&
            max.exists(bytes => java.util.Arrays.compareUnsigned(bytes, bound) == 0))
        case TableCompareOp.Like | TableCompareOp.Unlike => true

  private def pagesOf(
      predicate: TablePredicate,
      indexed: IndexedPages,
  ): Option[Vector[Boolean]] = predicate match
    case TablePredicate.Not(_) => None
    case TablePredicate.And(left, right) =>
      (pagesOf(left, indexed), pagesOf(right, indexed)) match
        case (Some(leftMask), Some(rightMask)) => zipMask(leftMask, rightMask, _ && _)
        case (Some(leftMask), None) => Some(leftMask)
        case (None, Some(rightMask)) => Some(rightMask)
        case (None, None) => None
    case TablePredicate.Or(left, right) =>
      (pagesOf(left, indexed), pagesOf(right, indexed)) match
        case (Some(leftMask), Some(rightMask)) => zipMask(leftMask, rightMask, _ || _)
        case _ => None
    case TablePredicate.Compare(column, op, value) => comparePages(column, op, value, indexed)
    case TablePredicate.IsNull(column) => nullPages(column, wantNull = true, indexed)
    case TablePredicate.IsNotNull(column) => nullPages(column, wantNull = false, indexed)

  private def zipMask(
      left: Vector[Boolean],
      right: Vector[Boolean],
      join: (Boolean, Boolean) => Boolean,
  ): Option[Vector[Boolean]] =
    if left.length != right.length then None
    else Some(left.zip(right).map { (leftBit, rightBit) => join(leftBit, rightBit) })

  private def comparePages(
      column: String,
      op: TableCompareOp,
      value: Cell,
      indexed: IndexedPages,
  ): Option[Vector[Boolean]] =
    if op == TableCompareOp.Like || op == TableCompareOp.Unlike then None
    else
      leafAt(indexed, column).flatMap { (leaf, index) =>
        val locations =
          indexed.locations.lift(index).getOrElse(Vector.empty[ParquetMeta.PageLocation])
        val pages = indexed.stats.lift(index).getOrElse(Vector.empty[ParquetMeta.PageStats])
        if locations.length != pages.length || locations.isEmpty then None
        else if leaf.kind == ColumnKind.Utf8 && !indexed.orders.lift(index).contains(true) then
          None
        else
          Some(locations.zip(pages).zipWithIndex.map { case ((_, page), at) =>
            val rows = pageRows(locations, at, indexed.numRows)
            val allNull = page.nullPage || page.nullCount.contains(rows)
            numericBound(leaf.kind, value) match
              case Some(bound) =>
                compareLong(
                  op,
                  bound,
                  statBound(leaf, page.min),
                  statBound(leaf, page.max),
                  allNull,
                )
              case None =>
                (leaf.kind, value) match
                  case (ColumnKind.Utf8, Cell.Utf8(constant)) =>
                    compareUnsigned(
                      op,
                      constant.getBytes(StandardCharsets.UTF_8),
                      Some(page.min),
                      Some(page.max),
                      allNull,
                    )
                  case _ => true
          })
      }

  private def nullPages(
      column: String,
      wantNull: Boolean,
      indexed: IndexedPages,
  ): Option[Vector[Boolean]] =
    leafAt(indexed, column).flatMap { (_, index) =>
      val locations =
        indexed.locations.lift(index).getOrElse(Vector.empty[ParquetMeta.PageLocation])
      val pages = indexed.stats.lift(index).getOrElse(Vector.empty[ParquetMeta.PageStats])
      if locations.length != pages.length || locations.isEmpty then None
      else
        Some(locations.zip(pages).zipWithIndex.map { case ((_, page), at) =>
          val rows = pageRows(locations, at, indexed.numRows)
          if wantNull then !page.nullCount.contains(0L)
          else !(page.nullPage || page.nullCount.contains(rows))
        })
    }

  private def leafAt(indexed: IndexedPages, column: String): Option[(LeafSchema, Int)] =
    indexed.leaves.zipWithIndex.collectFirst {
      case (leaf, index) if leaf.name == column =>
        (leaf, index)
    }

  private def pageRows(
      locations: Vector[ParquetMeta.PageLocation],
      index: Int,
      numRows: Long,
  ): Long =
    val start = locations.lift(index).map(_.firstRow).getOrElse(0L)
    val end = locations.lift(index + 1).map(_.firstRow).getOrElse(numRows)
    end - start

  /** A page-statistics bound in the wide kind's unit: timestamp leaves store millis. */
  private def statBound(leaf: LeafSchema, bytes: Array[Byte]): Option[Long] =
    ParquetMeta.statLong(leaf.physical, bytes).map { value =>
      if leaf.kind == ColumnKind.Timestamp && leaf.timestampMillis then value * 1000L
      else if leaf.kind == ColumnKind.Time && leaf.timeMillis then value * 1000L
      else value
    }

  private def numericBound(kind: ColumnKind, value: Cell): Option[Long] = (kind, value) match
    case (ColumnKind.Int32, Cell.Int32(v)) => Some(v.toLong)
    case (ColumnKind.Int64, Cell.Int64(v)) => Some(v)
    case (ColumnKind.Date, Cell.Date(days)) => Some(days.toLong)
    case (ColumnKind.Timestamp, Cell.Timestamp(micros)) => Some(micros)
    case (ColumnKind.Time, Cell.Time(micros)) => Some(micros)
    case (ColumnKind.Decimal(_, scale), Cell.Decimal(_, cellScale, v)) if scale == cellScale =>
      Some(v)
    case _ => None
