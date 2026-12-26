package com.ewoodbury.scarlet.parquet.internal

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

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
      bloom: Option[ScanBloom] = None,
      bloomColumn: Option[String] = None,
  ): Option[Vector[WideInput]] =
    if !kept(reader, group, schema, predicate) then None
    else
      val bloomLeaf = (bloom, bloomColumn) match
        case (Some(found), Some(name)) =>
          schema.indexWhere(_.name == name) match
            case index if index >= 0 =>
              schema
                .lift(index)
                .filter(_.kind == found.kind)
                .filter(_ => bloomSupported(found.kind))
                .map(_ => index)
            case _ => None
        case _ => None
      predicate match
        case Some(pushed) if QueryOptions.current.maxInputRows.isEmpty =>
          filteredBatch(reader, group, schema, indices, pushed, bloom, bloomLeaf)
        case _ =>
          bloomLeaf match
            case Some(leaf) if QueryOptions.current.maxInputRows.isEmpty && bloom.isDefined =>
              bloomBatch(reader, group, schema, indices, predicate, bloom.get, leaf)
            case _ => plainBatch(reader, group, schema, indices, predicate)

  private def bloomSupported(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Utf8 | ColumnKind.Binary | ColumnKind.Uuid =>
      true
    case _ => false

  /**
   * A null key is kept; otherwise the bloom hash is computed straight from the primitive array.
   */
  private def bloomKeeps(bloom: ScanBloom, column: WideColumn, row: Int): Boolean =
    column match
      case found: WideInt32 =>
        !found.present(row) || bloom.mightContain(ScanBloom.mix64(found.values(row).toLong))
      case found: WideInt64 =>
        !found.present(row) || bloom.mightContain(ScanBloom.mix64(found.values(row)))
      case found: WideDate =>
        !found.present(row) || bloom.mightContain(ScanBloom.mix64(found.values(row).toLong))
      case found: WideTimestamp =>
        !found.present(row) || bloom.mightContain(ScanBloom.mix64(found.values(row)))
      case found: WideTime =>
        !found.present(row) || bloom.mightContain(ScanBloom.mix64(found.values(row)))
      case found: WideUtf8 =>
        !found.present(row) || bloom.mightContain(ScanBloom.hashString(found.values(row)))
      case found: WideBinary =>
        if !found.present(row) then true
        else
          val data = found.values(row).toArray
          bloom.mightContain(ScanBloom.hashBytes(data, 0, data.length))
      case found: WideUuid =>
        !found.present(row) || bloom.mightContain(
          ScanBloom.hashUuid(found.msbs(row), found.lssbs(row)),
        )
      case _ =>
        if !column.isPresent(row) then true
        else ScanBloom.hashCell(column.cell(row)).forall(hash => bloom.mightContain(hash))

  /** Decode the bloom key first; payload columns are decoded only for surviving rows. */
  private def bloomBatch(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
      bloom: ScanBloom,
      leaf: Int,
  ): Option[Vector[WideInput]] =
    val schemaArray = schema.toArray
    val keyBuffer =
      ColumnBuffer.of(
        schemaArray(leaf),
        reader.leafOf(leaf),
        expectedRows = expectedRows(reader, group),
      )
    decode(reader, group, Vector(leaf), Vector(keyBuffer), predicate)
    val keyColumn = keyBuffer.input.toColumn
    val rows = keyBuffer.rows
    val survivors = new Array[Int](rows)
    @tailrec
    def collect(row: Int, found: Int): Int =
      if row >= rows then found
      else if bloomKeeps(bloom, keyColumn, row) then
        survivors(found) = row
        collect(row + 1, found + 1)
      else collect(row + 1, found)
    val count = collect(0, 0)
    if count == 0 then None
    else
      val early = Map(leaf -> keyBuffer)
      Some(selected(reader, group, schema, indices, early, predicate, survivors, count))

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
      bloom: Option[ScanBloom],
      bloomLeaf: Option[Int],
  ): Option[Vector[WideInput]] =
    predicateLeaves(schema, pushed) match
      case None =>
        bloomLeaf match
          case Some(leaf) if bloom.isDefined =>
            bloomBatch(reader, group, schema, indices, Some(pushed), bloom.get, leaf)
          case _ => plainBatch(reader, group, schema, indices, Some(pushed))
      case Some(baseLeaves) =>
        val leaves = bloomLeaf.fold(baseLeaves)(leaf =>
          if baseLeaves.contains(leaf) then baseLeaves else baseLeaves :+ leaf,
        )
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
        val finalCount = (bloom, bloomLeaf) match
          case (Some(found), Some(leaf)) =>
            leaves.zip(predicateBuffers).collectFirst {
              case (l, buffer) if l == leaf => buffer.input
            } match
              case Some(keyInput) =>
                val keyColumn = keyInput.toColumn
                @tailrec
                def keep(position: Int, keptCount: Int): Int =
                  if position >= count then keptCount
                  else if bloomKeeps(found, keyColumn, survivors(position)) then
                    survivors(keptCount) = survivors(position)
                    keep(position + 1, keptCount + 1)
                  else keep(position + 1, keptCount)
                keep(0, 0)
              case None => count
          case _ => count
        if finalCount == 0 then None
        else
          val decoded = leaves.zip(predicateBuffers).toMap
          Some(
            selected(reader, group, schema, indices, decoded, Some(pushed), survivors, finalCount),
          )

  /**
   * The survivor rows of each requested column. A column not already decoded is decoded and
   * gathered before the next one starts, so each reader holds at most one full payload column.
   * Holding them all until the last one decoded kept every column of the row group live at once.
   */
  private def selected(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      decoded: Map[Int, ColumnBuffer],
      predicate: Option[TablePredicate],
      survivors: Array[Int],
      count: Int,
  ): Vector[WideInput] =
    val schemaArray = schema.toArray
    val mask = pageSkips(reader, group, predicate)
    indices.map { index =>
      val buffer = decoded.getOrElse(
        index, {
          val late = ColumnBuffer.of(
            schemaArray(index),
            reader.leafOf(index),
            expectedRows = expectedRows(reader, group),
          )
          decodeMasked(reader, group, Vector(index), Vector(late), mask)
          late
        },
      )
      buffer.select(survivors, count)
    }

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
    decodeMasked(reader, group, leafIndices, buffers, pageSkips(reader, group, predicate))

  /** The statistics page mask, or `None` when every page is read. */
  private def pageSkips(
      reader: ParquetFileReader,
      group: Int,
      predicate: Option[TablePredicate],
  ): Option[Vector[Boolean]] =
    if QueryOptions.current.maxInputRows.isDefined then None
    else predicate.flatMap(pushed => reader.pageMask(group, pushed))

  private def decodeMasked(
      reader: ParquetFileReader,
      group: Int,
      leafIndices: Vector[Int],
      buffers: Vector[ColumnBuffer],
      mask: Option[Vector[Boolean]],
  ): Unit =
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
