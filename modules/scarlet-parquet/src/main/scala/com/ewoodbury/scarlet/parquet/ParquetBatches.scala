package com.ewoodbury.scarlet.parquet

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.*

/**
 * The chunked Parquet read: an iterator of column batches, one per row group, in file order. Each
 * batch holds the row group's projected columns; the iterator decodes group by group, so it holds
 * one group plus the file handle, never the whole file. It closes the file at the end of the file
 * and on [[close]], and a decode failure closes it too, so a failed batch read never leaks the
 * handle. At the end of the file [[hasNext]] keeps reporting false; after an explicit [[close]] it
 * refuses further reads.
 *
 * When a [[TablePredicate]] hint is present on a row group that survives statistics pruning, the
 * predicate columns are decoded first and evaluated row by row. A group with no surviving rows
 * decodes no payload column at all; otherwise the remaining projected columns are decoded and
 * compacted to the surviving rows before the batch is emitted. A row the predicate cannot decide
 * (or whose column is not in the schema) is kept, so the hint never drops a row the residual
 * filter would keep. When `maxInputRows` is set, the scan stays a full read so the engine counts
 * every leaf row exactly as a full scan does.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class ParquetBatches private[parquet] (
    reader: ParquetFileReader,
    schema: Vector[ColumnField],
    indices: Vector[Int],
    predicate: Option[TablePredicate],
) extends Iterator[Vector[WideInput]]
    with AutoCloseable:

  private val schemaArray: Array[ColumnField] = schema.toArray
  private var pending: Option[Vector[WideInput]] = None
  private var nextGroup = 0
  private var closed = false
  private var exhausted = false

  def hasNext: Boolean =
    if closed && !exhausted then throw new IllegalStateException("the batch iterator is closed")
    if pending.isEmpty then fill()
    pending.isDefined

  def next(): Vector[WideInput] =
    if !hasNext then throw new NoSuchElementException("no more batches")
    pending match
      case Some(batch) =>
        pending = None
        batch
      case None => throw new NoSuchElementException("no more batches")

  def close(): Unit =
    if !closed then
      closed = true
      pending = None
      reader.close()

  private def fill(): Unit =
    while pending.isEmpty && !closed do
      if nextGroup >= reader.groupCount then
        exhausted = true
        close()
      else
        val group = nextGroup
        nextGroup += 1
        if kept(group) then
          val batch = predicate match
            case Some(pushed) if QueryOptions.current.maxInputRows.isEmpty =>
              filteredBatch(group, pushed)
            case _ => plainBatch(group)
          batch.foreach(found => pending = Some(found))

  private def kept(group: Int): Boolean = predicate match
    case None => true
    case Some(pushed) =>
      if QueryOptions.current.maxInputRows.isDefined then true
      else
        ParquetPredicateEval.groupMayMatch(
          pushed,
          schema,
          reader.statisticsOf(group),
          reader.textBounds(group),
        ) && dictionaryMayMatch(group, pushed)

  /**
   * A group is skipped when a dictionary-encoded UTF-8 column's dictionary has no entry matching
   * the predicate. Only chunks whose data pages are all dictionary-encoded are consulted, and a
   * leaf on any other column or chunk stays undecided, so the group is kept.
   */
  private def dictionaryMayMatch(group: Int, pushed: TablePredicate): Boolean =
    val dictionaries = predicateNames(pushed).distinct.flatMap { name =>
      val index = schema.indexWhere(_.name == name)
      if index >= 0 && schemaArray(index).kind == ColumnKind.Utf8 then
        reader.dictionaryOf(group, index).map(found => name -> found)
      else None
    }.toMap
    dictionaries.isEmpty || ParquetPredicateEval.dictionaryMayMatch(pushed, dictionaries)

  /** Row-group row count clamped to an Int capacity, so buffers start at final size. */
  private def expectedRows(group: Int): Int =
    math.min(reader.numRows(group), Int.MaxValue.toLong).toInt

  private def plainBatch(group: Int): Option[Vector[WideInput]] =
    val buffers =
      indices.map(index =>
        ColumnBuffer.of(
          schemaArray(index),
          reader.leafOf(index),
          expectedRows = expectedRows(group),
        ),
      )
    decode(group, indices, buffers)
    Some(buffers.map(_.input))

  private def filteredBatch(group: Int, pushed: TablePredicate): Option[Vector[WideInput]] =
    predicateLeaves(pushed) match
      case None => plainBatch(group)
      case Some(leaves) =>
        val predicateBuffers =
          leaves.map(index =>
            ColumnBuffer.of(schemaArray(index), reader.leafOf(index), true, expectedRows(group)),
          )
        decode(group, leaves, predicateBuffers)
        val rows = predicateBuffers.headOption.map(_.rows).getOrElse(0)
        val survivors = new Array[Int](rows)
        var count = 0
        var row = 0
        codedColumns(leaves, predicateBuffers).flatMap(coded =>
          ParquetPredicateEval.coded(pushed, coded),
        ) match
          case Some(fast) =>
            while row < rows do
              if fast.eval(row) != ParquetPredicateEval.False then
                survivors(count) = row
                count += 1
              row += 1
          case None =>
            val columns: Map[String, WideColumn] =
              leaves
                .zip(predicateBuffers)
                .map { (leaf, buffer) =>
                  schemaArray(leaf).name -> buffer.input.toColumn
                }
                .toMap
            val evaluator = ParquetPredicateEval.compiled(pushed, columns)
            while row < rows do
              if evaluator.eval(row) != ParquetPredicateEval.False then
                survivors(count) = row
                count += 1
              row += 1
        if count == 0 then None
        else
          val decoded = leaves.zip(predicateBuffers).toMap
          val missing = indices.filterNot(decoded.contains)
          val missingBuffers =
            missing.map(index =>
              ColumnBuffer.of(
                schemaArray(index),
                reader.leafOf(index),
                expectedRows = expectedRows(group),
              ),
            )
          if missing.nonEmpty then decode(group, missing, missingBuffers)
          val byLeaf = decoded ++ missing.zip(missingBuffers)
          Some(indices.map(index => byLeaf(index).select(survivors, count)))

  /** The dictionary view of every predicate column, or `None` when any column is not coded. */
  private def codedColumns(
      leaves: Vector[Int],
      buffers: Vector[ColumnBuffer],
  ): Option[Map[String, CodedUtf8]] =
    val collected = leaves.zip(buffers).map { (leaf, buffer) =>
      buffer match
        case utf8: Utf8Buffer => utf8.codedColumn.map(coded => schemaArray(leaf).name -> coded)
        case _ => None
    }
    if collected.forall(_.isDefined) then Some(collected.flatten.toMap) else None

  private def decode(
      group: Int,
      leafIndices: Vector[Int],
      buffers: Vector[ColumnBuffer],
  ): Unit =
    val mask =
      if QueryOptions.current.maxInputRows.isDefined then None
      else predicate.flatMap(pushed => reader.pageMask(group, pushed))
    try
      mask match
        case Some(keep) => reader.readRowGroupPages(group, leafIndices, buffers, keep)
        case None => reader.readRowGroup(group, leafIndices, buffers)
    catch
      case NonFatal(error) =>
        // A malformed page can surface as a bounds or buffer error; still release the file.
        close()
        throw error

  /** The distinct schema leaf indices named by `pushed`, or None when any name is unknown. */
  private def predicateLeaves(pushed: TablePredicate): Option[Vector[Int]] =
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
