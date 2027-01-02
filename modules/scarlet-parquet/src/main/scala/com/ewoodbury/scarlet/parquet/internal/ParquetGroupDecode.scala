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

  private[parquet] def resolveBloomLeaf(
      schema: Vector[ColumnField],
      bloom: Option[ScanBloom],
      bloomColumn: Option[String],
  ): Option[Int] =
    (bloom, bloomColumn) match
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

  /** The caller reserves what this gives, which until then the reader has. */
  def batchFor(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom] = None,
      bloomColumn: Option[String] = None,
      compares: Vector[ScanColumnCompare] = Vector.empty,
  ): Option[Vector[WideInput]] =
    val filtering = predicate.isDefined || bloom.isDefined || compares.nonEmpty
    def run: Option[Vector[WideInput]] =
      try
        DamagedFile.guard(s"${reader.path}, row group $group")(
          batchOf(reader, group, schema, indices, predicate, bloom, bloomColumn, compares),
        )
      finally reader.building.close()
    // A pushed test keeps rows inside this call. Dropping a lead first would hide a row it needs.
    if filtering && TextLeadGate.active.isDefined then TextLeadGate.suspended(run)
    else run

  private def batchOf(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomColumn: Option[String],
      compares: Vector[ScanColumnCompare],
  ): Option[Vector[WideInput]] =
    if !kept(reader, group, schema, predicate) then None
    else
      val bloomLeaf = resolveBloomLeaf(schema, bloom, bloomColumn)
      val useChunked =
        QueryOptions.current.maxInputRows.isEmpty &&
          !readsNested(schema, indices, predicate, compares) &&
          pageSkips(reader, group, predicate).isEmpty &&
          (predicate.isDefined || bloomLeaf.isDefined || compares.nonEmpty)
      if useChunked then
        ParquetChunkDecode.batchFor(
          reader,
          group,
          schema,
          indices,
          predicate,
          bloom,
          bloomLeaf,
          compares,
        )
      else
        predicate match
          case Some(pushed) if QueryOptions.current.maxInputRows.isEmpty =>
            filteredBatch(reader, group, schema, indices, pushed, bloom, bloomLeaf, compares)
          case _ if compares.nonEmpty && QueryOptions.current.maxInputRows.isEmpty =>
            compareBatch(reader, group, schema, indices, compares)
          case _ =>
            bloomLeaf match
              case Some(leaf) if QueryOptions.current.maxInputRows.isEmpty && bloom.isDefined =>
                bloomBatch(reader, group, schema, indices, predicate, bloom.get, leaf)
              case _ => plainBatch(reader, group, schema, indices, predicate)

  /** Whether a scan reads a struct, list or map. Those are decoded a whole row group at a time. */
  def readsNested(
      schema: Vector[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
      compares: Vector[ScanColumnCompare],
  ): Boolean =
    def nested(field: ColumnField): Boolean = field.kind match
      case _: ColumnKind.Nested => true
      case _ => false
    schema.exists(nested) && {
      val names = predicate.toVector.flatMap(predicateNames) ++
        compares.flatMap(compare => Vector(compare.left, compare.right))
      indices.flatMap(schema.lift(_)).exists(nested) ||
      schema.exists(field => nested(field) && names.contains(field.name))
    }

  /** Decode only the compared columns, keep the rows no compare rejects, then gather the rest. */
  private def compareBatch(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      compares: Vector[ScanColumnCompare],
  ): Option[Vector[WideInput]] =
    compareLeaves(schema, compares) match
      case None => plainBatch(reader, group, schema, indices, None)
      case Some(leaves) =>
        val schemaArray = schema.toArray
        val buffers = leaves.map(index => bufferFor(reader, group, schemaArray, index))
        decode(reader, group, leaves, buffers, None)
        val rows = buffers.headOption.map(_.rows).getOrElse(0)
        if rows == 0 then None
        else
          val all = identityRows(rows)
          val decoded = leaves.zip(buffers).toMap
          val columns = leaves
            .zip(buffers)
            .map { (leaf, buffer) =>
              schemaArray(leaf).name -> buffer.input.toColumn
            }
            .toMap
          val (survivors, count) =
            ParquetPredicateEval.selectCompares(compares, columns, all, rows)
          if count == 0 then None
          else Some(selected(reader, group, schema, indices, decoded, None, survivors, count))

  private def resolveLeaves(
      schema: Vector[ColumnField],
      names: Vector[String],
  ): Option[Vector[Int]] =
    val resolved = names.map(name => schema.indexWhere(_.name == name))
    if resolved.contains(-1) then None else Some(resolved)

  /** The distinct schema leaves named by `compares`, or `None` when any name is unknown. */
  private def compareLeaves(
      schema: Vector[ColumnField],
      compares: Vector[ScanColumnCompare],
  ): Option[Vector[Int]] =
    resolveLeaves(
      schema,
      compares.flatMap(compare => Vector(compare.left, compare.right)).distinct,
    )

  /**
   * Decodes any compared column not already decoded and filters `survivors` by every compare.
   * Returns the enlarged decoded map and the filtered survivors.
   */
  private def applyCompares(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      decoded: Map[Int, ColumnBuffer],
      predicate: Option[TablePredicate],
      survivors: Array[Int],
      count: Int,
      compares: Vector[ScanColumnCompare],
  ): (Map[Int, ColumnBuffer], Array[Int], Int) =
    compareLeaves(schema, compares) match
      case None => (decoded, survivors, count)
      case Some(leaves) =>
        val schemaArray = schema.toArray
        val missing = leaves.filterNot(decoded.contains)
        val missingBuffers = missing.map(index => bufferFor(reader, group, schemaArray, index))
        if missing.nonEmpty then decode(reader, group, missing, missingBuffers, predicate)
        val all = decoded ++ missing.zip(missingBuffers).toMap
        val columns = leaves.map(leaf => schemaArray(leaf).name -> all(leaf).input.toColumn).toMap
        val (filtered, finalCount) =
          ParquetPredicateEval.selectCompares(compares, columns, survivors, count)
        (all, filtered, finalCount)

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
        !found.present(row) || bloom.has(found.values(row).toLong)
      case found: WideInt64 =>
        !found.present(row) || bloom.has(found.values(row))
      case found: WideDate =>
        !found.present(row) || bloom.has(found.values(row).toLong)
      case found: WideTimestamp =>
        !found.present(row) || bloom.has(found.values(row))
      case found: WideTime =>
        !found.present(row) || bloom.has(found.values(row))
      case found: WideUtf8 =>
        !found.present(row) || bloom.mightContain(ScanBloom.hashString(found.text(row)))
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
    val keyBuffer = bufferFor(reader, group, schemaArray, leaf)
    decode(reader, group, Vector(leaf), Vector(keyBuffer), predicate)
    val keyColumn = keyBuffer.input.toColumn
    val (survivors, count) = keptRows(keyBuffer.rows)(row => bloomKeeps(bloom, keyColumn, row))
    if count == 0 then None
    else
      val early = Map(leaf -> keyBuffer)
      Some(selected(reader, group, schema, indices, early, predicate, survivors, count))

  private[parquet] def kept(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      predicate: Option[TablePredicate],
  ): Boolean = predicate match
    case None => true
    case Some(pushed) =>
      if QueryOptions.current.maxInputRows.isDefined then true
      else
        DamagedFile.guard(s"${reader.path}, row group $group") {
          ParquetPageEval.groupMayMatch(
            pushed,
            schema,
            reader.statisticsOf(group),
            reader.textBounds(group),
          ) && bloomMayMatch(reader, group, schema, pushed) && dictionaryMayMatch(
            reader,
            group,
            schema,
            pushed,
          )
        }

  /**
   * A bloom filter proves an `=` (or `IN`, as an `Or` of `=`) value absent from a row group only
   * when the filter parses and the value is a definite miss. Statistics already passed, so this
   * only ever prunes groups the min/max bounds kept. Missing, unparsable, or unknown-shape filters
   * keep the group.
   */
  private def bloomMayMatch(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      predicate: TablePredicate,
  ): Boolean = predicate match
    case TablePredicate.And(left, right) =>
      bloomMayMatch(reader, group, schema, left) && bloomMayMatch(reader, group, schema, right)
    case TablePredicate.Or(left, right) =>
      bloomMayMatch(reader, group, schema, left) || bloomMayMatch(reader, group, schema, right)
    case TablePredicate.Compare(column, TableCompareOp.Eq, value) =>
      schema
        .find(_.name == column)
        .flatMap { field =>
          val leafIndex = schema.indexOf(field)
          if reader.leafOf(leafIndex).name != column then None
          else
            reader.bloomBytes(group, leafIndex).flatMap(SplitBlockBloomFilter.parse) match
              case Some(filter) =>
                Some(field.kind match
                  case ColumnKind.Int32 =>
                    value match
                      case Cell.Int32(v) => filter.findInt(v)
                      case _ => true
                  case ColumnKind.Int64 =>
                    value match
                      case Cell.Int64(v) => filter.findLong(v)
                      case _ => true
                  case ColumnKind.Utf8 =>
                    value match
                      case Cell.Utf8(v) => filter.findText(v)
                      case _ => true
                  case _ => true)
              case None => Some(true)
        }
        .getOrElse(true)
    case _ => true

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

  /** A fresh buffer for `index`, sized for the whole group. */
  private def bufferFor(
      reader: ParquetFileReader,
      group: Int,
      schemaArray: Array[ColumnField],
      index: Int,
  ): ColumnBuffer =
    ColumnBuffer.of(
      schemaArray(index),
      reader.leafOf(index),
      expectedRows(reader, group),
      reader.building,
    )

  /** Every row in order, as a candidate set. */
  private def identityRows(rows: Int): Array[Int] = keptRows(rows)(_ => true)._1

  /** The rows in `[0, rows)` kept by `keeps`, packed into a fresh array with their count. */
  private def keptRows(rows: Int)(keeps: Int => Boolean): (Array[Int], Int) =
    val survivors = new Array[Int](rows)
    @tailrec
    def collect(row: Int, found: Int): Int =
      if row >= rows then found
      else if keeps(row) then
        survivors(found) = row
        collect(row + 1, found + 1)
      else collect(row + 1, found)
    (survivors, collect(0, 0))

  private def plainBatch(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
  ): Option[Vector[WideInput]] =
    val schemaArray = schema.toArray
    val lead = fixedLead(schemaArray, indices, predicate)
    if lead < 0 then
      val buffers = indices.map(index => bufferFor(reader, group, schemaArray, index))
      decode(reader, group, indices, buffers, predicate)
      LeadRows.emit(buffers)
    else fixedLeadBatch(reader, group, schema, schemaArray, indices, lead)

  /**
   * Schema index of an int, date, or text top-n lead, or -1 when the batch should be decoded
   * whole. A pushed predicate decodes every column, so the gate cannot hide a row it still needs.
   * Plain text drops a worse lead as each value is added. Other columns are read afterwards only
   * for rows that stayed.
   */
  private def fixedLead(
      schema: Array[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
  ): Int =
    if predicate.isDefined then -1
    else
      TextLeadGate.active match
        case Some(spec) => leafOf(schema, indices.toArray, spec.column, 0)
        case None => -1

  @tailrec
  private def leafOf(
      schema: Array[ColumnField],
      leaves: Array[Int],
      column: String,
      at: Int,
  ): Int =
    if at >= leaves.length then -1
    else
      val field = schema(leaves(at))
      field.kind match
        case ColumnKind.Date | ColumnKind.Int32 | ColumnKind.Utf8 if field.name == column =>
          leaves(at)
        case _ => leafOf(schema, leaves, column, at + 1)

  /**
   * Decodes the lead, keeps rows that can still win, and reads every other column only for those
   * rows when the survivors are a sparse subset. Ties stay. A batch whose every row survives is
   * decoded whole.
   */
  private def fixedLeadBatch(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      schemaArray: Array[ColumnField],
      indices: Vector[Int],
      lead: Int,
  ): Option[Vector[WideInput]] =
    val leadBuffer = bufferFor(reader, group, schemaArray, lead)
    decode(reader, group, Vector(lead), Vector(leadBuffer), None)
    val rows = leadBuffer.rows
    if rows == 0 then None
    else
      TextLeadGate.active match
        case Some(spec) =>
          leadBuffer match
            case ints: IntValueBuffer =>
              val (ids, count) = ints.leadIds(TextLeadGate.bind(spec))
              if count == 0 then None
              else if count == rows then
                Some(wholeGroup(reader, group, schemaArray, indices, lead, leadBuffer))
              else
                Some(
                  selected(
                    reader,
                    group,
                    schema,
                    indices,
                    Map(lead -> leadBuffer),
                    None,
                    ids,
                    count,
                  ),
                )
            case text: Utf8Buffer =>
              textLead(reader, group, schema, schemaArray, indices, lead, text, rows)
            case _ => Some(wholeGroup(reader, group, schemaArray, indices, lead, leadBuffer))
        case None => Some(wholeGroup(reader, group, schemaArray, indices, lead, leadBuffer))

  /**
   * Plain text already dropped a lead worse than the limit, one value at a time. Other columns are
   * read only for rows still present. A dictionary page is not gated, and rows kept before the
   * heap filled stay, so a batch whose every row is present is decoded whole. This does not record
   * the lead again.
   */
  private def textLead(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      schemaArray: Array[ColumnField],
      indices: Vector[Int],
      lead: Int,
      text: Utf8Buffer,
      rows: Int,
  ): Option[Vector[WideInput]] =
    if !TextLeadGate.full then Some(wholeGroup(reader, group, schemaArray, indices, lead, text))
    else
      val (ids, count) = text.presentIds()
      // An empty id array with count == rows means every row is present. Do not select it.
      if count == 0 then None
      else if count == rows then Some(wholeGroup(reader, group, schemaArray, indices, lead, text))
      else Some(selected(reader, group, schema, indices, Map(lead -> text), None, ids, count))

  /** The lead column is already decoded. Every other requested column is decoded in full. */
  private def wholeGroup(
      reader: ParquetFileReader,
      group: Int,
      schemaArray: Array[ColumnField],
      indices: Vector[Int],
      lead: Int,
      leadBuffer: ColumnBuffer,
  ): Vector[WideInput] =
    val restLeaves = indices.filterNot(_ == lead)
    val restBuffers = restLeaves.map(index => bufferFor(reader, group, schemaArray, index))
    if restLeaves.nonEmpty then decode(reader, group, restLeaves, restBuffers, None)
    val byLeaf = restLeaves.zip(restBuffers).toMap
    indices.map { index =>
      if index == lead then leadBuffer.input else byLeaf(index).input
    }

  /**
   * Predicate columns are decoded first and the pushed predicate keeps only rows it does not
   * reject. With a runtime bloom, the bloom key is decoded first and the bloom drops rows before
   * any predicate column is decoded or evaluated, so an expensive string or decimal predicate only
   * sees rows the join can still match. A conjunction is evaluated one conjunct at a time over the
   * rows still kept, so a later conjunct never sees a row an earlier one rejected.
   */
  private def filteredBatch(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      pushed: TablePredicate,
      bloom: Option[ScanBloom],
      bloomLeaf: Option[Int],
      compares: Vector[ScanColumnCompare],
  ): Option[Vector[WideInput]] =
    predicateLeaves(schema, pushed) match
      case None if compares.nonEmpty => compareBatch(reader, group, schema, indices, compares)
      case None =>
        bloomLeaf match
          case Some(leaf) if bloom.isDefined =>
            bloomBatch(reader, group, schema, indices, Some(pushed), bloom.get, leaf)
          case _ => plainBatch(reader, group, schema, indices, Some(pushed))
      case Some(baseLeaves) =>
        val schemaArray = schema.toArray
        val bloomFirst = (bloom, bloomLeaf) match
          case (Some(found), Some(leaf)) => Some((found, leaf))
          case _ => None
        val earlyBloom: Option[(Int, ColumnBuffer, Array[Int], Int)] = bloomFirst.map {
          (found, leaf) =>
            val keyBuffer = bufferFor(reader, group, schemaArray, leaf)
            decode(reader, group, Vector(leaf), Vector(keyBuffer), Some(pushed))
            val keyColumn = keyBuffer.input.toColumn
            val (survivors, count) =
              keptRows(keyBuffer.rows)(row => bloomKeeps(found, keyColumn, row))
            (leaf, keyBuffer, survivors, count)
        }
        if earlyBloom.exists(_._4 == 0) then None
        else
          val pending = earlyBloom match
            case Some((leaf, _, _, _)) => baseLeaves.filterNot(_ == leaf)
            case None => baseLeaves
          val pendingBuffers = pending.map(index => bufferFor(reader, group, schemaArray, index))
          if pending.nonEmpty then decode(reader, group, pending, pendingBuffers, Some(pushed))
          val decodedPredicates: Map[Int, ColumnBuffer] =
            pending.zip(pendingBuffers).toMap ++
              earlyBloom.filter((leaf, _, _, _) => baseLeaves.contains(leaf)).map {
                (leaf, keyBuffer, _, _) => leaf -> keyBuffer
              }
          val predicateBuffers = baseLeaves.map(decodedPredicates)
          val rows = earlyBloom
            .map(_._2.rows)
            .orElse(predicateBuffers.headOption.map(_.rows))
            .getOrElse(0)
          val (candidates, candidateCount) = earlyBloom match
            case Some((_, _, survivors, count)) => (survivors, count)
            case None => (identityRows(rows), rows)
          val coded = codedColumns(schema, baseLeaves, predicateBuffers)
          // Built once: a buffer hands its arrays out through `input`.
          lazy val columns: Map[String, WideColumn] =
            baseLeaves
              .zip(predicateBuffers)
              .map { (leaf, buffer) =>
                schemaArray(leaf).name -> buffer.input.toColumn
              }
              .toMap
          val utf8 = schemaNames(baseLeaves, predicateBuffers, schemaArray)
          def stages(parts: Vector[TablePredicate]): List[ParquetPredicateEval.Stage] =
            val names = parts.map {
              case TablePredicate.Compare(name, _, _) => name
              case _ => ""
            }
            val grouped = parts.zip(names).zipWithIndex.groupBy { case ((_, name), at) =>
              if name.isEmpty then s"#$at" else name
            }
            val ordered = grouped.values.toVector.sortBy(_.headOption.fold(0)(_._2))
            ordered.flatMap { group =>
              val members = group.map(_._1._1)
              val range = members.headOption match
                case Some(TablePredicate.Compare(name, _, _)) =>
                  columns.get(name).flatMap { column =>
                    ParquetPredicateEval.rangeStage(
                      column,
                      members.collect { case TablePredicate.Compare(_, op, cell) => (op, cell) },
                    )
                  }
                case _ => None
              range match
                case Some(stage) => Vector(stage)
                case None =>
                  members.map { part =>
                    ParquetPredicateEval.coded(part, utf8) match
                      case Some(fast) =>
                        ParquetPredicateEval.rowStage((row: Int) => fast.eval(row))
                      case None =>
                        ParquetPredicateEval.rowStage(ParquetPredicateEval.compiled(part, columns))
                  }
            }.toList
          val parts = conjuncts(pushed)
          val (survivors, finalCount) =
            if earlyBloom.isEmpty && parts.sizeIs == 1 && coded.isEmpty then
              // One conjunct over every row keeps the direct range loops of `select`.
              val out = new Array[Int](rows)
              (out, ParquetPredicateEval.select(pushed, columns, out, rows))
            else stagedSelect(stages(parts), candidates, candidateCount)
          if finalCount == 0 then None
          else
            val base = decodedPredicates ++ earlyBloom.map((leaf, b, _, _) => leaf -> b)
            val (decoded, keptSurvivors, keptCount) =
              if compares.isEmpty then (base, survivors, finalCount)
              else
                applyCompares(
                  reader,
                  group,
                  schema,
                  base,
                  Some(pushed),
                  survivors,
                  finalCount,
                  compares,
                )
            if keptCount == 0 then None
            else
              Some(
                selected(
                  reader,
                  group,
                  schema,
                  indices,
                  decoded,
                  Some(pushed),
                  keptSurvivors,
                  keptCount,
                ),
              )

  /** The leaves a scan reads: those it gives, and those its filters look at. */
  def readColumns(
      schema: Vector[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
      bloomLeaf: Option[Int],
  ): Vector[Int] =
    val filtered = predicate.toVector
      .flatMap(predicateNames)
      .map(name => schema.indexWhere(_.name == name))
      .filter(_ >= 0)
    (indices ++ filtered ++ bloomLeaf).distinct

  /** The conjuncts of `predicate`, left to right. */
  private def conjuncts(predicate: TablePredicate): Vector[TablePredicate] = predicate match
    case TablePredicate.And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other => Vector(other)

  /**
   * Keeps the candidate rows that `pushed` does not reject. A conjunction runs one conjunct at a
   * time, so each later conjunct only evaluates rows every earlier conjunct kept.
   */
  @tailrec
  private def stagedSelect(
      stages: List[ParquetPredicateEval.Stage],
      candidates: Array[Int],
      count: Int,
  ): (Array[Int], Int) =
    stages match
      case Nil => (candidates, count)
      case stage :: rest =>
        val out = new Array[Int](count)
        stagedSelect(rest, out, stage.keep(candidates, count, out))

  /** Each dictionary-coded UTF-8 predicate column by name. */
  private def codedEntries(
      leaves: Vector[Int],
      buffers: Vector[ColumnBuffer],
      schema: Array[ColumnField],
  ): Vector[Option[(String, CodedUtf8)]] =
    leaves.zip(buffers).map { (leaf, buffer) =>
      buffer match
        case utf8: Utf8Buffer => utf8.codedColumn.map(coded => schema(leaf).name -> coded)
        case _ => None
    }

  private def schemaNames(
      leaves: Vector[Int],
      buffers: Vector[ColumnBuffer],
      schema: Array[ColumnField],
  ): Map[String, CodedUtf8] =
    codedEntries(leaves, buffers, schema).flatten.toMap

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
    val rows = expectedRows(reader, group)
    val sparse =
      mask.isEmpty && count.toLong * 10 < rows.toLong * 9 &&
        decoded.valuesIterator.forall(_.rows == rows)
    indices.map { index =>
      if sparse && !decoded.contains(index) && reader.selectable(index) then
        val picked =
          ColumnBuffer.of(schemaArray(index), reader.leafOf(index), count, reader.building)
        reader.readSelected(group, index, picked, survivors, count)
        picked.input
      else
        val before = decoded.get(index)
        val buffer = before.getOrElse {
          val late = bufferFor(reader, group, schemaArray, index)
          decodeMasked(reader, group, Vector(index), Vector(late), mask)
          late
        }
        buffer.reserveSelected(count)
        val made = buffer.select(survivors, count)
        if before.isEmpty then buffer.drop()
        made
    }

  /** The dictionary view of every predicate column, or `None` when any column is not coded. */
  private def codedColumns(
      schema: Vector[ColumnField],
      leaves: Vector[Int],
      buffers: Vector[ColumnBuffer],
  ): Option[Map[String, CodedUtf8]] =
    val collected = codedEntries(leaves, buffers, schema.toArray)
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
    if names.isEmpty then None else resolveLeaves(schema, names)

  private def predicateNames(pushed: TablePredicate): Vector[String] = pushed match
    case TablePredicate.Compare(column, _, _) => Vector(column)
    case TablePredicate.IsNull(column) => Vector(column)
    case TablePredicate.IsNotNull(column) => Vector(column)
    case TablePredicate.And(left, right) => predicateNames(left) ++ predicateNames(right)
    case TablePredicate.Or(left, right) => predicateNames(left) ++ predicateNames(right)
    case TablePredicate.Not(input) => predicateNames(input)
