package com.ewoodbury.scarlet.parquet.internal

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumn, WideInput}

/**
 * One row group's batch, decoded through a given reader. The sequential iterator and the parallel
 * prefetch both decode groups through here, so pruning, predicate filtering, and page masks behave
 * identically whichever thread reads the group. A group that statistics or dictionary pruning
 * rules out, or whose pushed predicate keeps no rows, yields `None`.
 */
private[parquet] object ParquetGroupDecode:

  def batchFor(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
  ): Option[Vector[WideInput]] =
    if !kept(reader, group, schema, predicate) then None
    else
      predicate match
        case Some(pushed) if QueryOptions.current.maxInputRows.isEmpty =>
          filteredBatch(reader, group, schema, indices, pushed)
        case _ => plainBatch(reader, group, schema, indices, predicate)

  private def kept(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      predicate: Option[TablePredicate],
  ): Boolean = predicate match
    case None => true
    case Some(pushed) =>
      if QueryOptions.current.maxInputRows.isDefined then true
      else
        ParquetPredicateEval.groupMayMatch(
          pushed,
          schema,
          reader.statisticsOf(group),
          reader.textBounds(group),
          reader.doubleBounds(group),
        ) && dictionaryMayMatch(reader, group, schema, pushed)

  /**
   * A group is skipped when a dictionary-encoded UTF-8 column's dictionary has no entry matching
   * the predicate. Only chunks whose data pages are all dictionary-encoded are consulted, and a
   * leaf on any other column or chunk stays undecided, so the group is kept.
   */
  private def dictionaryMayMatch(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      pushed: TablePredicate,
  ): Boolean =
    val schemaArray = schema.toArray
    val dictionaries = predicateNames(pushed).distinct.flatMap { name =>
      val index = schema.indexWhere(_.name == name)
      if index >= 0 && schemaArray(index).kind == ColumnKind.Utf8 then
        reader.dictionaryOf(group, index).map(found => name -> found)
      else None
    }.toMap
    dictionaries.isEmpty || ParquetPredicateEval.dictionaryMayMatch(pushed, dictionaries)

  /** Row-group row count clamped to an Int capacity, so buffers start at final size. */
  private def expectedRows(reader: ParquetFileReader, group: Int): Int =
    math.min(reader.numRows(group), Int.MaxValue.toLong).toInt

  private def plainBatch(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
  ): Option[Vector[WideInput]] =
    val schemaArray = schema.toArray
    val buffers =
      indices.map(index =>
        ColumnBuffer.of(
          schemaArray(index),
          reader.leafOf(index),
          expectedRows = expectedRows(reader, group),
        ),
      )
    decode(reader, group, indices, buffers, predicate)
    Some(buffers.map(_.input))

  private def filteredBatch(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      pushed: TablePredicate,
  ): Option[Vector[WideInput]] =
    predicateLeaves(schema, pushed) match
      case None => plainBatch(reader, group, schema, indices, Some(pushed))
      case Some(leaves) =>
        val schemaArray = schema.toArray
        val predicateBuffers =
          leaves.map(index =>
            ColumnBuffer.of(
              schemaArray(index),
              reader.leafOf(index),
              true,
              expectedRows(reader, group),
            ),
          )
        decode(reader, group, leaves, predicateBuffers, Some(pushed))
        val rows = predicateBuffers.headOption.map(_.rows).getOrElse(0)
        val survivors = new Array[Int](rows)
        val count = codedColumns(schema, leaves, predicateBuffers).flatMap(coded =>
          ParquetPredicateEval.coded(pushed, coded),
        ) match
          case Some(fast) =>
            @tailrec
            def keep(row: Int, found: Int): Int =
              if row >= rows then found
              else if fast.eval(row) != ParquetPredicateEval.False then
                survivors(found) = row
                keep(row + 1, found + 1)
              else keep(row + 1, found)
            keep(0, 0)
          case None =>
            val columns: Map[String, WideColumn] =
              leaves
                .zip(predicateBuffers)
                .map { (leaf, buffer) =>
                  schemaArray(leaf).name -> buffer.input.toColumn
                }
                .toMap
            ParquetPredicateEval.select(pushed, columns, survivors, rows)
        if count == 0 then None
        else
          val decoded = leaves.zip(predicateBuffers).toMap
          val missing = indices.filterNot(decoded.contains)
          val missingBuffers =
            missing.map(index =>
              ColumnBuffer.of(
                schemaArray(index),
                reader.leafOf(index),
                expectedRows = expectedRows(reader, group),
              ),
            )
          if missing.nonEmpty then decode(reader, group, missing, missingBuffers, Some(pushed))
          val byLeaf = decoded ++ missing.zip(missingBuffers)
          Some(indices.map(index => byLeaf(index).select(survivors, count)))

  /** The dictionary view of every predicate column, or `None` when any column is not coded. */
  private def codedColumns(
      schema: Vector[ColumnField],
      leaves: Vector[Int],
      buffers: Vector[ColumnBuffer],
  ): Option[Map[String, CodedUtf8]] =
    val schemaArray = schema.toArray
    val collected = leaves.zip(buffers).map { (leaf, buffer) =>
      buffer match
        case utf8: Utf8Buffer => utf8.codedColumn.map(coded => schemaArray(leaf).name -> coded)
        case _ => None
    }
    if collected.forall(_.isDefined) then Some(collected.flatten.toMap) else None

  private def decode(
      reader: ParquetFileReader,
      group: Int,
      leafIndices: Vector[Int],
      buffers: Vector[ColumnBuffer],
      predicate: Option[TablePredicate],
  ): Unit =
    val mask =
      if QueryOptions.current.maxInputRows.isDefined then None
      else predicate.flatMap(pushed => reader.pageMask(group, pushed))
    mask match
      case Some(keep) => reader.readRowGroupPages(group, leafIndices, buffers, keep)
      case None => reader.readRowGroup(group, leafIndices, buffers)

  /** The distinct schema leaf indices named by `pushed`, or None when any name is unknown. */
  private def predicateLeaves(
      schema: Vector[ColumnField],
      pushed: TablePredicate,
  ): Option[Vector[Int]] =
    val names = predicateNames(pushed).distinct
    if names.isEmpty then None
    else
      val resolved = names.map { name =>
        val found = schema.indexWhere(_.name == name)
        if found < 0 then -1 else found
      }
      if resolved.contains(-1) then None else Some(resolved)

  private def predicateNames(pushed: TablePredicate): Vector[String] = pushed match
    case TablePredicate.Compare(column, _, _) => Vector(column)
    case TablePredicate.IsNull(column) => Vector(column)
    case TablePredicate.IsNotNull(column) => Vector(column)
    case TablePredicate.And(left, right) => predicateNames(left) ++ predicateNames(right)
    case TablePredicate.Or(left, right) => predicateNames(left) ++ predicateNames(right)
    case TablePredicate.Not(input) => predicateNames(input)
