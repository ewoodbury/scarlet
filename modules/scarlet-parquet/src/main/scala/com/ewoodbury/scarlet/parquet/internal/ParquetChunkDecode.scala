package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Chunk consumer for row-group decoding. `ParquetChunkDecode` invokes `onChunk` with the reused
 * per-column `ReusableChunk` buffers and the active selection vector `sel(0 until selCount)`.
 * Designed so fused scan/filter/compute/partial-aggregate operators (Audit 3 item 2) can consume
 * chunks directly in L1/L2 cache without materializing whole row-group `WideInput` batches.
 */
private[parquet] trait DecodedChunkConsumer:
  def onChunk(
      columns: Array[ReusableChunk],
      sel: Array[Int],
      selCount: Int,
  ): Unit

  /** Position-aware form; the default drops the position for position-blind consumers. */
  def onChunk(
      columns: Array[ReusableChunk],
      sel: Array[Int],
      selCount: Int,
      _group: Int,
      _chunk: Int,
  ): Unit =
    val _ = (_group, _chunk)
    onChunk(columns, sel, selCount)

/**
 * Chunked Parquet row-group decoder (Audit 3 item 1). Decodes row groups in 4096-row chunks with
 * reused column buffers and selection vectors, represents "all present" as a flag, evaluates
 * predicates and join blooms once per dictionary entry, and lazily skips unread payload pages when
 * chunks have no surviving rows.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object ParquetChunkDecode:

  val ChunkSize: Int = 4096

  /** Decodes one row group in chunks, returning projected `WideInput`s or `None` if empty. */
  def batchFor(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomLeaf: Option[Int],
      compares: Vector[ScanColumnCompare],
  ): Option[Vector[WideInput]] =
    val totalRows = math.min(reader.numRows(group), Int.MaxValue.toLong).toInt
    if totalRows == 0 then None
    else
      val schemaArray = schema.toArray
      val indicesArray = indices.toArray
      val filtered =
        (bloom.isDefined && bloomLeaf.isDefined) || predicate.isDefined || compares.nonEmpty
      var outBuffers: Array[ColumnBuffer] = Array.empty
      var totalKept = 0
      runChunkLoop(reader, group, schemaArray, indices, predicate, bloom, bloomLeaf, compares) {
        (
            cursors,
            chunks,
            pendingSkip,
            decodedInChunk,
            projSlots,
            chunkRows,
            chunkLen,
            sel,
            selCount,
        ) =>
          if outBuffers.isEmpty then
            val initCap = if filtered then math.min(chunkRows, ChunkSize) else chunkRows
            outBuffers = new Array[ColumnBuffer](indicesArray.length)
            var p = 0
            while p < indicesArray.length do
              val leafIdx = indicesArray(p)
              outBuffers(p) =
                ColumnBuffer.of(schemaArray(leafIdx), reader.leafOf(leafIdx), initCap)
              p += 1
          totalKept += selCount
          var pi = 0
          while pi < projSlots.length do
            val slot = projSlots(pi)
            if decodedInChunk(slot) then
              chunks(slot).appendSelectedTo(outBuffers(pi), sel, selCount)
            else
              flushSkip(cursors, pendingSkip, slot)
              cursors(slot).decodeSelected(chunkLen, sel, selCount, outBuffers(pi), chunks(slot))
              decodedInChunk(slot) = true
            pi += 1
      }
      if totalKept == 0 then None
      else Some(outBuffers.toVector.map(_.input))

  /**
   * Streams surviving 4096-row chunks directly to `consumer` without building `ColumnBuffer` or
   * `WideInput`. Each invocation of `consumer.onChunk(projected, sel, selCount)` passes the reused
   * `ReusableChunk` array aligned with `indices` and the active selection vector.
   */
  def decodeChunks(
      reader: ParquetFileReader,
      group: Int,
      schema: Vector[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomLeaf: Option[Int],
      consumer: DecodedChunkConsumer,
      compares: Vector[ScanColumnCompare] = Vector.empty,
  ): Unit =
    val totalRows = math.min(reader.numRows(group), Int.MaxValue.toLong).toInt
    if totalRows > 0 then
      var projChunks: Array[ReusableChunk] = Array.empty
      var chunkOrdinal = 0
      runChunkLoop(reader, group, schema.toArray, indices, predicate, bloom, bloomLeaf, compares) {
        (cursors, chunks, pendingSkip, decodedInChunk, projSlots, _, chunkLen, sel, selCount) =>
          if projChunks.isEmpty && projSlots.nonEmpty then
            projChunks = new Array[ReusableChunk](projSlots.length)
            var pi = 0
            while pi < projSlots.length do
              projChunks(pi) = chunks(projSlots(pi))
              pi += 1
          var k = 0
          while k < projSlots.length do
            val slot = projSlots(k)
            val keepCodes = chunks(slot).field.kind == ColumnKind.Utf8
            if !decodedInChunk(slot) then
              flushSkip(cursors, pendingSkip, slot)
              cursors(slot).decodeChunkAt(chunkLen, sel, selCount, chunks(slot), keepCodes)
              decodedInChunk(slot) = true
            else if !keepCodes then chunks(slot).materialize()
            k += 1
          consumer.onChunk(projChunks, sel, selCount, group, chunkOrdinal)
          chunkOrdinal += 1
      }

  private def runChunkLoop(
      reader: ParquetFileReader,
      group: Int,
      schemaArray: Array[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomLeaf: Option[Int],
      compares: Vector[ScanColumnCompare],
  )(
      onSurvivors: (
          Array[ParquetColumnCursor],
          Array[ReusableChunk],
          Array[Int],
          Array[Boolean],
          Array[Int],
          Int,
          Int,
          Array[Int],
          Int,
      ) => Unit,
  ): Unit =
    val totalRows = math.min(reader.numRows(group), Int.MaxValue.toLong).toInt
    val predParts = predicate.map(conjuncts).getOrElse(Vector.empty[TablePredicate])
    val stages = buildStages(predParts, schemaArray)
    val compareArray = resolveCompares(compares, schemaArray).toArray
    // Filters of more joins, each with its column and the masks it made of dictionaries.
    val others = bloom.toVector.flatMap(_.others).flatMap { (name, found) =>
      ParquetGroupDecode
        .resolveBloomLeaf(schemaArray.toVector, Some(found), Some(name))
        .map(leaf => (found, leaf, new DictMaskCache))
    }
    val otherLeaves = others.map(_._2)
    val activeLeaves = (bloomLeaf.toVector ++ otherLeaves ++
      stages.flatMap(_.leaves) ++
      compareArray.flatMap { case (l, r, _) => Vector(l, r) } ++
      indices).distinct.toArray
    val slotOf: Map[Int, Int] = activeLeaves.zipWithIndex.toMap
    val numCols = activeLeaves.length
    val chunkRows =
      activeLeaves.headOption
        .map(l => math.min(reader.chunkMeta(group, l).numValues, Int.MaxValue.toLong).toInt)
        .getOrElse(totalRows)
    val cursors = new Array[ParquetColumnCursor](numCols)
    val chunks = new Array[ReusableChunk](numCols)
    val pendingSkip = new Array[Int](numCols)
    var c = 0
    while c < numCols do
      val leafIdx = activeLeaves(c)
      cursors(c) = new ParquetColumnCursor(reader, group, leafIdx, schemaArray(leafIdx))
      chunks(c) = new ReusableChunk(schemaArray(leafIdx), reader.leafOf(leafIdx), ChunkSize)
      c += 1
    var stageIndex = 0
    while stageIndex < stages.length do
      stages(stageIndex) match
        case single: SingleColStage =>
          val chunk = chunks(slotOf(single.leaf))
          single.armPlainUtf8(chunk)
          chunk.likeOnly = !indices.contains(single.leaf) && !bloomLeaf.contains(single.leaf) &&
            !otherLeaves.contains(single.leaf) &&
            !compareArray.exists((l, r, _) => l == single.leaf || r == single.leaf) &&
            stages.count(_.leaves.contains(single.leaf)) == 1
        case _ => ()
      stageIndex += 1
    val projSlots = indices.map(slotOf).toArray
    val decodedInChunk = new Array[Boolean](numCols)
    val selA = new Array[Int](ChunkSize)
    val selB = new Array[Int](ChunkSize)
    val bloomSlot = (bloom, bloomLeaf) match
      case (Some(_), Some(leaf)) => slotOf(leaf)
      case _ => -1
    val bloomCache = new DictMaskCache
    var rowOffset = 0
    while rowOffset < chunkRows do
      CancellationToken.checkCurrent()
      val chunkLen = math.min(ChunkSize, chunkRows - rowOffset)
      java.util.Arrays.fill(decodedInChunk, false)
      // Filters write into `alt` only, so the first selection can be the shared one.
      var sel = EveryRow
      var alt = selA
      var selCount = chunkLen
      def swap(): Unit =
        val read = sel
        sel = alt
        alt = if read eq EveryRow then selB else read
      if bloomSlot >= 0 then
        bloom.foreach { b =>
          decodeColumn(cursors, chunks, pendingSkip, decodedInChunk, bloomSlot, chunkLen, true)
          selCount = filterBloom(b, chunks(bloomSlot), bloomCache, sel, selCount, alt)
          swap()
        }
      others.foreach { (found, leaf, cache) =>
        if selCount > 0 then
          val slot = slotOf(leaf)
          if !decodedInChunk(slot) then
            flushSkip(cursors, pendingSkip, slot)
            cursors(slot)
              .decodeChunkAt(chunkLen, sel, selCount, chunks(slot), codesOnlyIfDict = true)
            decodedInChunk(slot) = true
          selCount = filterBloom(found, chunks(slot), cache, sel, selCount, alt)
          swap()
      }
      var s = 0
      while s < stages.length && selCount > 0 do
        stages(s) match
          case single: SingleColStage =>
            val slot = slotOf(single.leaf)
            if !decodedInChunk(slot) then
              val chunk = chunks(slot)
              chunk.likeRequested = chunk.likeCount > 0
              flushSkip(cursors, pendingSkip, slot)
              cursors(slot).decodeChunkAt(chunkLen, sel, selCount, chunk, codesOnlyIfDict = true)
              decodedInChunk(slot) = true
              chunk.likeRequested = false
            selCount = single.filter(chunks(slot), sel, selCount, alt)
            swap()
          case tree: TreeStage =>
            val (rows, count) = (sel, selCount)
            val load: ParquetTreeFilter.Load = leaf =>
              val slot = slotOf(leaf)
              if !decodedInChunk(slot) then
                flushSkip(cursors, pendingSkip, slot)
                cursors(slot)
                  .decodeChunkAt(chunkLen, rows, count, chunks(slot), codesOnlyIfDict = true)
                decodedInChunk(slot) = true
              chunks(slot)
            selCount = tree.node.filter(load, sel, selCount, alt)
            swap()
          case multi: FallbackStage =>
            val mLeaves = multi.leavesArray
            var li = 0
            while li < mLeaves.length do
              val slot = slotOf(mLeaves(li))
              if !decodedInChunk(slot) then
                decodeColumn(cursors, chunks, pendingSkip, decodedInChunk, slot, chunkLen, false)
              li += 1
            selCount = multi.filter(chunks, slotOf, sel, selCount, alt)
            swap()
        s += 1
      if selCount > 0 && compareArray.nonEmpty then
        var ci = 0
        while ci < compareArray.length && selCount > 0 do
          val (leftLeaf, rightLeaf, cmp) = compareArray(ci)
          val ls = slotOf(leftLeaf)
          val rs = slotOf(rightLeaf)
          if !decodedInChunk(ls) then
            decodeColumn(cursors, chunks, pendingSkip, decodedInChunk, ls, chunkLen, false)
          if !decodedInChunk(rs) then
            decodeColumn(cursors, chunks, pendingSkip, decodedInChunk, rs, chunkLen, false)
          val typed = ParquetTreeFilter.pair(cmp.op, chunks(ls), chunks(rs), sel, selCount, alt)
          if typed >= 0 then selCount = typed
          else
            val cols = Map(
              schemaArray(leftLeaf).name -> chunks(ls).toWideColumn,
              schemaArray(rightLeaf).name -> chunks(rs).toWideColumn,
            )
            val (nextSel, nextCount) =
              ParquetPredicateEval.selectCompares(Vector(cmp), cols, sel, selCount)
            System.arraycopy(nextSel, 0, alt, 0, nextCount)
            selCount = nextCount
          swap()
          ci += 1
      if selCount > 0 then
        onSurvivors(
          cursors,
          chunks,
          pendingSkip,
          decodedInChunk,
          projSlots,
          chunkRows,
          chunkLen,
          sel,
          selCount,
        )
      var col = 0
      while col < numCols do
        if !decodedInChunk(col) then pendingSkip(col) += chunkLen
        col += 1
      rowOffset += chunkLen
    cursors.foreach(_.release())

  private def flushSkip(
      cursors: Array[ParquetColumnCursor],
      pendingSkip: Array[Int],
      slot: Int,
  ): Unit =
    val toSkip = pendingSkip(slot)
    if toSkip > 0 then
      cursors(slot).skip(toSkip)
      pendingSkip(slot) = 0

  private def decodeColumn(
      cursors: Array[ParquetColumnCursor],
      chunks: Array[ReusableChunk],
      pendingSkip: Array[Int],
      decodedInChunk: Array[Boolean],
      slot: Int,
      chunkLen: Int,
      codesOnlyIfDict: Boolean,
  ): Unit =
    flushSkip(cursors, pendingSkip, slot)
    cursors(slot).decodeChunk(chunkLen, chunks(slot), codesOnlyIfDict)
    decodedInChunk(slot) = true

  private def conjuncts(predicate: TablePredicate): Vector[TablePredicate] = predicate match
    case TablePredicate.And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other => Vector(other)

  private def predicateNames(pushed: TablePredicate): Vector[String] = pushed match
    case TablePredicate.Compare(column, _, _) => Vector(column)
    case TablePredicate.IsNull(column) => Vector(column)
    case TablePredicate.IsNotNull(column) => Vector(column)
    case TablePredicate.And(left, right) => predicateNames(left) ++ predicateNames(right)
    case TablePredicate.Or(left, right) => predicateNames(left) ++ predicateNames(right)
    case TablePredicate.Not(input) => predicateNames(input)

  private def resolveCompares(
      compares: Vector[ScanColumnCompare],
      schema: Array[ColumnField],
  ): Vector[(Int, Int, ScanColumnCompare)] =
    compares.flatMap { cmp =>
      val l = schema.indexWhere(_.name == cmp.left)
      val r = schema.indexWhere(_.name == cmp.right)
      if l >= 0 && r >= 0 then Some((l, r, cmp)) else None
    }

  private[parquet] sealed trait ChunkStage:
    def leaves: Vector[Int]

  /** Rows `0` until [[ChunkSize]]. Shared and never written. */
  private val EveryRow: Array[Int] = Array.range(0, ChunkSize)

  /** Caches a per-dictionary boolean mask by dictionary reference identity. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class DictMaskCache:
    private var lastDict: Option[Dictionary] = None
    private var lastMask: Option[Array[Boolean]] = None

    def getOrBuild(dict: Dictionary)(
        build: Dictionary => Option[Array[Boolean]],
    ): Option[Array[Boolean]] =
      lastDict match
        case Some(prev) if prev eq dict => lastMask
        case _ =>
          val built = build(dict)
          lastDict = Some(dict)
          lastMask = built
          built

  /**
   * Single-column stage for one or more conjuncts on `leaf`. Evaluates once per dictionary entry
   * when the chunk is dictionary-encoded, or directly on the chunk's primitive array when PLAIN.
   */
  private[parquet] final class SingleColStage(
      val leaf: Int,
      field: ColumnField,
      parts: Vector[TablePredicate],
  ) extends ChunkStage:
    val leaves: Vector[Int] = Vector(leaf)
    private val maskCache = new DictMaskCache
    private var armed = false

    /** Arms byte matching when every conjunct is `LIKE` or `NOT LIKE` on this UTF-8 column. */
    def armPlainUtf8(chunk: ReusableChunk): Unit =
      if field.kind == ColumnKind.Utf8 then
        val n = parts.length
        val patterns = new Array[String](n)
        val negated = new Array[Boolean](n)
        var i = 0
        var ok = n > 0
        while i < n && ok do
          parts.lift(i) match
            case Some(TablePredicate.Compare(_, TableCompareOp.Like, Cell.Utf8(lit))) =>
              patterns(i) = lit
              negated(i) = false
            case Some(TablePredicate.Compare(_, TableCompareOp.Unlike, Cell.Utf8(lit))) =>
              patterns(i) = lit
              negated(i) = true
            case _ => ok = false
          i += 1
        armed = ok
        if ok then chunk.armUtf8Like(patterns, negated)

    def filter(
        chunk: ReusableChunk,
        sel: Array[Int],
        selCount: Int,
        out: Array[Int],
    ): Int =
      if armed && chunk.likeMasked then filterByLikeMask(chunk, sel, selCount, out)
      else if chunk.codesOnly then
        chunk.dictionary.flatMap(d =>
          maskCache.getOrBuild(d)(buildDictMask(field, chunk.leaf, parts, _)),
        ) match
          case Some(mask) => filterByDictMask(mask, chunk, sel, selCount, out)
          case None =>
            chunk.materialize()
            filterMaterialized(chunk, sel, selCount, out)
      else filterMaterialized(chunk, sel, selCount, out)

    private def filterByLikeMask(
        chunk: ReusableChunk,
        sel: Array[Int],
        selCount: Int,
        out: Array[Int],
    ): Int =
      val mask = chunk.likeMask
      var kept = 0
      var i = 0
      while i < selCount do
        val row = sel(i)
        out(kept) = row
        kept += (if mask(row) then 1 else 0)
        i += 1
      kept

    private def filterByDictMask(
        mask: Array[Boolean],
        chunk: ReusableChunk,
        sel: Array[Int],
        selCount: Int,
        out: Array[Int],
    ): Int =
      val codes = chunk.codes
      var kept = 0
      var i = 0
      if chunk.allPresent then
        while i < selCount do
          val row = sel(i)
          out(kept) = row
          kept += (if mask(codes(row)) then 1 else 0)
          i += 1
      else
        val pres = chunk.present
        while i < selCount do
          val row = sel(i)
          out(kept) = row
          kept += (if pres(row) && mask(codes(row)) then 1 else 0)
          i += 1
      kept

    private def filterMaterialized(
        chunk: ReusableChunk,
        sel: Array[Int],
        selCount: Int,
        out: Array[Int],
    ): Int =
      // Direct fast paths for IsNull / IsNotNull
      if parts.sizeIs == 1 then
        parts.headOption match
          case Some(TablePredicate.IsNull(_)) =>
            if chunk.allPresent then 0
            else
              val pres = chunk.present
              var kept = 0
              var i = 0
              while i < selCount do
                val row = sel(i)
                out(kept) = row
                kept += (if !pres(row) then 1 else 0)
                i += 1
              kept
          case Some(TablePredicate.IsNotNull(_)) =>
            if chunk.allPresent then
              System.arraycopy(sel, 0, out, 0, selCount)
              selCount
            else
              val pres = chunk.present
              var kept = 0
              var i = 0
              while i < selCount do
                val row = sel(i)
                out(kept) = row
                kept += (if pres(row) then 1 else 0)
                i += 1
              kept
          case _ => filterComparesOrFallback(chunk, sel, selCount, out)
      else filterComparesOrFallback(chunk, sel, selCount, out)

    private def filterComparesOrFallback(
        chunk: ReusableChunk,
        sel: Array[Int],
        selCount: Int,
        out: Array[Int],
    ): Int =
      range.flatMap(stageOver(chunk, _)) match
        case Some(stage) => stage.keep(sel, selCount, out)
        case None => filterWithCompiled(chunk.toWideColumn, sel, selCount, out)

    /** The range these conjuncts come to, when each is a compare that a range can hold. */
    private val range: Option[ParquetPredicateEval.Range] =
      val compares = parts.collect { case TablePredicate.Compare(_, op, cell) => (op, cell) }
      Option
        .when(compares.length == parts.length)(ParquetPredicateEval.rangeOf(field.kind, compares))
        .flatten

    /** `range` tested on the chunk's own arrays. */
    private def stageOver(
        chunk: ReusableChunk,
        range: ParquetPredicateEval.Range,
    ): Option[ParquetPredicateEval.Stage] =
      chunk.materialize()
      val (has, all) = (chunk.present, chunk.allPresent)
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Date =>
          Some(ParquetPredicateEval.intRange(chunk.ints, has, all, range.low, range.high))
        case ColumnKind.Int64 | ColumnKind.Timestamp =>
          Some(ParquetPredicateEval.longRange(chunk.longs, has, all, range.low, range.high))
        case ColumnKind.Decimal(_, _) if chunk.decimalValidated =>
          Some(ParquetPredicateEval.longRange(chunk.longs, has, all, range.low, range.high))
        case _ => None

    private def filterWithCompiled(
        col: WideColumn,
        sel: Array[Int],
        selCount: Int,
        out: Array[Int],
    ): Int =
      parts.reduceLeftOption(TablePredicate.And.apply) match
        case None =>
          System.arraycopy(sel, 0, out, 0, selCount)
          selCount
        case Some(combined) =>
          val eval = ParquetPredicateEval.compiled(combined, Map(field.name -> col))
          var kept = 0
          var i = 0
          while i < selCount do
            val row = sel(i)
            if eval.eval(row) != ParquetPredicateEval.False then
              out(kept) = row
              kept += 1
            i += 1
          kept

  /** A conjunct over several columns, or one column's `OR`, read as selections. */
  private final class TreeStage(val leaves: Vector[Int], val node: ParquetTreeFilter.Node)
      extends ChunkStage

  private final class FallbackStage(
      val leaves: Vector[Int],
      schema: Array[ColumnField],
      predicate: TablePredicate,
  ) extends ChunkStage:
    val leavesArray: Array[Int] = leaves.toArray
    def filter(
        chunks: Array[ReusableChunk],
        slotOf: Map[Int, Int],
        sel: Array[Int],
        selCount: Int,
        out: Array[Int],
    ): Int =
      val cols = leaves.map(l => schema(l).name -> chunks(slotOf(l)).toWideColumn).toMap
      val eval = ParquetPredicateEval.compiled(predicate, cols)
      var kept = 0
      var i = 0
      while i < selCount do
        val row = sel(i)
        if eval.eval(row) != ParquetPredicateEval.False then
          out(kept) = row
          kept += 1
        i += 1
      kept

  private def buildStages(
      parts: Vector[TablePredicate],
      schema: Array[ColumnField],
  ): Array[ChunkStage] =
    // Group consecutive/same-column simple predicates into SingleColStage; keep multi-col or
    // complex predicates as FallbackStage.
    val tagged = parts.zipWithIndex.map { (part, idx) =>
      val key = part match
        case TablePredicate.Compare(name, _, _) => name
        case TablePredicate.IsNull(name) => s"#null:$name:$idx"
        case TablePredicate.IsNotNull(name) => s"#notnull:$name:$idx"
        case _ => s"#complex:$idx"
      (key, idx, part)
    }
    val grouped = tagged.groupBy(_._1).values.toVector.sortBy(_.headOption.fold(0)(_._2))
    grouped.flatMap { grp =>
      val members = grp.map(_._3)
      val names = members.flatMap(predicateNames).distinct
      val resolved = names.map(n => schema.indexWhere(_.name == n))
      if resolved.contains(-1) || resolved.isEmpty then Vector.empty[ChunkStage]
      else if resolved.sizeIs == 1 && members.forall(isSimpleSingleCol) then
        resolved.headOption match
          case Some(leaf) => Vector(new SingleColStage(leaf, schema(leaf), members))
          case None => Vector.empty[ChunkStage]
      else
        members.map(m =>
          ParquetTreeFilter
            .of(m, schema)
            .fold[ChunkStage](new FallbackStage(resolved, schema, m))(new TreeStage(resolved, _)),
        )
    }.toArray

  private[parquet] def isSimpleSingleCol(p: TablePredicate): Boolean = p match
    case TablePredicate.Compare(_, _, _) | TablePredicate.IsNull(_) |
        TablePredicate.IsNotNull(_) =>
      true
    case _ => false

  /**
   * Builds a per-dictionary boolean mask for a set of Compare conjuncts on `field`. Returns `None`
   * if any conjunct cannot be decided purely on dictionary entries (e.g. NaN, IsNull, absence
   * compare, unsupported op), so the caller falls back to materialized evaluation.
   */
  private def buildDictMask(
      field: ColumnField,
      leaf: LeafSchema,
      parts: Vector[TablePredicate],
      dict: Dictionary,
  ): Option[Array[Boolean]] =
    val compares = parts.collect { case TablePredicate.Compare(_, op, cell) => (op, cell) }
    if compares.length != parts.length || compares.isEmpty then None
    else if compares.exists { case (op, cell) =>
        field.kind != ColumnKind.Bool && op == TableCompareOp.Ne && cell == Cell.Bool(false)
      }
    then None
    else
      (field.kind, dict) match
        case (ColumnKind.Int32, Dictionary.Ints(values, _)) =>
          evalIntDict(values, compares) { case Cell.Int32(c) => c }
        case (ColumnKind.Date, Dictionary.Ints(values, _)) =>
          evalIntDict(values, compares) { case Cell.Date(c) => c }
        case (ColumnKind.Int64, Dictionary.Ints(values, _)) =>
          evalLongDict(values, compares, false) { case Cell.Int64(c) => c }
        case (ColumnKind.Timestamp, Dictionary.Ints(values, _)) =>
          evalLongDict(values, compares, leaf.timestampMillis) { case Cell.Timestamp(c) => c }
        case (ColumnKind.Decimal(_, valueScale), Dictionary.Ints(values, _)) =>
          evalDecimalDict(values, valueScale, compares)
        case (ColumnKind.Float64, Dictionary.Doubles(values)) =>
          evalDoubleDict(values, compares)
        case (ColumnKind.Float32, Dictionary.Floats(values)) =>
          evalFloatDict(values, compares)
        case (ColumnKind.Utf8, Dictionary.Strings(entries)) =>
          evalStringDict(entries, compares)
        case _ => None

  private def evalIntDict(
      values: Array[Long],
      compares: Vector[(TableCompareOp, Cell)],
  )(extract: PartialFunction[Cell, Int]): Option[Array[Boolean]] =
    val parsed = compares.map { (op, cell) =>
      if isOrderedOp(op) then extract.lift(cell).map(v => (op, v)) else None
    }
    if parsed.exists(_.isEmpty) then None
    else Some(longMask(values, 1L, parsed.flatten.map((op, lit) => (op, lit.toLong))))

  /** Which of `values`, each times `scale`, pass every check. */
  private def longMask(
      values: Array[Long],
      scale: Long,
      checks: Vector[(TableCompareOp, Long)],
  ): Array[Boolean] =
    val mask = new Array[Boolean](values.length)
    java.util.Arrays.fill(mask, true)
    checks.foreach { (op, lit) =>
      inline def narrow(inline pass: Long => Boolean): Unit =
        var i = 0
        while i < values.length do
          mask(i) = mask(i) & pass(values(i) * scale)
          i += 1
      op match
        case TableCompareOp.Gt => narrow(_ > lit)
        case TableCompareOp.Ge => narrow(_ >= lit)
        case TableCompareOp.Lt => narrow(_ < lit)
        case TableCompareOp.Le => narrow(_ <= lit)
        case TableCompareOp.Eq => narrow(_ == lit)
        case _ => narrow(_ != lit)
    }
    mask

  private def evalLongDict(
      values: Array[Long],
      compares: Vector[(TableCompareOp, Cell)],
      scaleMillis: Boolean,
  )(extract: PartialFunction[Cell, Long]): Option[Array[Boolean]] =
    val parsed = compares.map { (op, cell) =>
      if isOrderedOp(op) then extract.lift(cell).map(v => (op, v)) else None
    }
    if parsed.exists(_.isEmpty) then None
    else if scaleMillis && values.exists(raw =>
        raw > Long.MaxValue / 1000L || raw < Long.MinValue / 1000L,
      )
    then None
    else Some(longMask(values, if scaleMillis then 1000L else 1L, parsed.flatten))

  private def evalDecimalDict(
      values: Array[Long],
      valueScale: Int,
      compares: Vector[(TableCompareOp, Cell)],
  ): Option[Array[Boolean]] =
    val parsed = compares.map {
      case (op, Cell.Decimal(_, litScale, lit)) if isOrderedOp(op) => Some((op, litScale, lit))
      case _ => None
    }
    if parsed.exists(_.isEmpty) then None
    else
      val checks = parsed.flatten.toArray
      val mask = new Array[Boolean](values.length)
      var i = 0
      while i < values.length do
        val v = values(i)
        var ok = true
        var c = 0
        while c < checks.length && ok do
          val (op, litScale, lit) = checks(c)
          ok = matchOrder(op, DecimalRules.compare(v, valueScale, lit, litScale))
          c += 1
        mask(i) = ok
        i += 1
      Some(mask)

  private def evalDoubleDict(
      values: Array[Double],
      compares: Vector[(TableCompareOp, Cell)],
  ): Option[Array[Boolean]] =
    val parsed = compares.map {
      case (op, Cell.Float64(lit)) if isOrderedOp(op) && !java.lang.Double.isNaN(lit) =>
        Some((op, lit))
      case _ => None
    }
    if parsed.exists(_.isEmpty) || values.exists(java.lang.Double.isNaN) then None
    else
      val checks = parsed.flatten.toArray
      val mask = new Array[Boolean](values.length)
      var i = 0
      while i < values.length do
        val v = values(i)
        var ok = true
        var c = 0
        while c < checks.length && ok do
          val (op, lit) = checks(c)
          ok = matchDouble(op, v, lit)
          c += 1
        mask(i) = ok
        i += 1
      Some(mask)

  private def evalFloatDict(
      values: Array[Float],
      compares: Vector[(TableCompareOp, Cell)],
  ): Option[Array[Boolean]] =
    val parsed = compares.map {
      case (op, Cell.Float32(lit)) if isOrderedOp(op) && !java.lang.Float.isNaN(lit) =>
        Some((op, lit.toDouble))
      case _ => None
    }
    if parsed.exists(_.isEmpty) || values.exists(java.lang.Float.isNaN) then None
    else
      val checks = parsed.flatten.toArray
      val mask = new Array[Boolean](values.length)
      var i = 0
      while i < values.length do
        val v = values(i).toDouble
        var ok = true
        var c = 0
        while c < checks.length && ok do
          val (op, lit) = checks(c)
          ok = matchDouble(op, v, lit)
          c += 1
        mask(i) = ok
        i += 1
      Some(mask)

  private def evalStringDict(
      entries: TextEntries,
      compares: Vector[(TableCompareOp, Cell)],
  ): Option[Array[Boolean]] =
    val parsed = compares.map {
      case (op, Cell.Utf8(lit)) => Some((op, lit))
      case _ => None
    }
    if parsed.exists(_.isEmpty) then None
    else
      parsed.flatten.map((op, lit) => entries.matching(op, lit)).reduceOption { (left, right) =>
        val both = new Array[Boolean](entries.size)
        var i = 0
        while i < both.length do
          both(i) = left(i) && right(i)
          i += 1
        both
      }

  private def isOrderedOp(op: TableCompareOp): Boolean = op match
    case TableCompareOp.Eq | TableCompareOp.Ne | TableCompareOp.Lt | TableCompareOp.Le |
        TableCompareOp.Gt | TableCompareOp.Ge =>
      true
    case _ => false

  private def matchOrder(op: TableCompareOp, cmp: Int): Boolean = op match
    case TableCompareOp.Eq => cmp == 0
    case TableCompareOp.Ne => cmp != 0
    case TableCompareOp.Lt => cmp < 0
    case TableCompareOp.Le => cmp <= 0
    case TableCompareOp.Gt => cmp > 0
    case TableCompareOp.Ge => cmp >= 0
    case _ => false

  private def matchDouble(op: TableCompareOp, v: Double, lit: Double): Boolean = op match
    case TableCompareOp.Eq => v == lit
    case TableCompareOp.Ne => v != lit
    case TableCompareOp.Lt => v < lit
    case TableCompareOp.Le => v <= lit
    case TableCompareOp.Gt => v > lit
    case TableCompareOp.Ge => v >= lit
    case _ => false

  private[parquet] def matchString(op: TableCompareOp, v: String, lit: String): Boolean = op match
    case TableCompareOp.Eq => v == lit
    case TableCompareOp.Ne => v != lit
    case TableCompareOp.Lt => v.compareTo(lit) < 0
    case TableCompareOp.Le => v.compareTo(lit) <= 0
    case TableCompareOp.Gt => v.compareTo(lit) > 0
    case TableCompareOp.Ge => v.compareTo(lit) >= 0
    case TableCompareOp.Like => LikeMatch.matches(v, lit)
    case TableCompareOp.Unlike => !LikeMatch.matches(v, lit)

  /** Filters `sel` using `bloom` (evaluating once per dictionary entry when dictionary-coded). */
  private def filterBloom(
      bloom: ScanBloom,
      chunk: ReusableChunk,
      cache: DictMaskCache,
      sel: Array[Int],
      selCount: Int,
      out: Array[Int],
  ): Int =
    if chunk.codesOnly then
      chunk.dictionary.flatMap(d =>
        cache.getOrBuild(d)(buildBloomDictMask(bloom, chunk.field.kind, chunk.leaf, _)),
      ) match
        case Some(mask) =>
          val codes = chunk.codes
          var kept = 0
          var i = 0
          if chunk.allPresent then
            while i < selCount do
              val row = sel(i)
              out(kept) = row
              kept += (if mask(codes(row)) then 1 else 0)
              i += 1
          else
            val pres = chunk.present
            while i < selCount do
              val row = sel(i)
              // Null keys are kept by bloom filters (e.g. outer joins).
              out(kept) = row
              kept += (if !pres(row) || mask(codes(row)) then 1 else 0)
              i += 1
          kept
        case None =>
          chunk.materialize()
          filterBloomMaterialized(bloom, chunk, sel, selCount, out)
    else filterBloomMaterialized(bloom, chunk, sel, selCount, out)

  private def buildBloomDictMask(
      bloom: ScanBloom,
      kind: ColumnKind,
      leaf: LeafSchema,
      dict: Dictionary,
  ): Option[Array[Boolean]] =
    (kind, dict) match
      case (ColumnKind.Int32 | ColumnKind.Date, Dictionary.Ints(values, _)) =>
        val mask = new Array[Boolean](values.length)
        var i = 0
        while i < values.length do
          mask(i) = bloom.has(values(i).toInt.toLong)
          i += 1
        Some(mask)
      case (ColumnKind.Int64, Dictionary.Ints(values, _)) =>
        val mask = new Array[Boolean](values.length)
        var i = 0
        while i < values.length do
          mask(i) = bloom.has(values(i))
          i += 1
        Some(mask)
      case (ColumnKind.Timestamp, Dictionary.Ints(values, _)) if !leaf.timestampMillis =>
        val mask = new Array[Boolean](values.length)
        var i = 0
        while i < values.length do
          mask(i) = bloom.has(values(i))
          i += 1
        Some(mask)
      case (ColumnKind.Utf8, Dictionary.Strings(entries)) =>
        val values = entries.all
        val mask = new Array[Boolean](values.length)
        var i = 0
        while i < values.length do
          mask(i) = bloom.mightContain(ScanBloom.hashString(values(i)))
          i += 1
        Some(mask)
      case _ => None

  private def filterBloomMaterialized(
      bloom: ScanBloom,
      chunk: ReusableChunk,
      sel: Array[Int],
      selCount: Int,
      out: Array[Int],
  ): Int =
    val all = chunk.allPresent
    val pres = chunk.present
    var kept = 0
    var i = 0
    chunk.field.kind match
      case ColumnKind.Int32 | ColumnKind.Date =>
        val vals = chunk.ints
        if all then kept = bloom.selectInts(vals, sel, selCount, out)
        else
          while i < selCount do
            val r = sel(i)
            out(kept) = r
            kept += (if !pres(r) || bloom.has(vals(r).toLong) then 1 else 0)
            i += 1
      case ColumnKind.Int64 | ColumnKind.Timestamp =>
        val vals = chunk.longs
        if all then kept = bloom.selectLongs(vals, sel, selCount, out)
        else
          while i < selCount do
            val r = sel(i)
            out(kept) = r
            kept += (if !pres(r) || bloom.has(vals(r)) then 1 else 0)
            i += 1
      case ColumnKind.Utf8 =>
        val vals = chunk.strings
        while i < selCount do
          val r = sel(i)
          if (!all && !pres(r)) || bloom.mightContain(ScanBloom.hashString(vals(r))) then
            out(kept) = r
            kept += 1
          i += 1
      case ColumnKind.Binary =>
        val vals = chunk.binaries
        while i < selCount do
          val r = sel(i)
          if !all && !pres(r) then
            out(kept) = r
            kept += 1
          else
            val bs = vals(r).toArray
            if bloom.mightContain(ScanBloom.hashBytes(bs, 0, bs.length)) then
              out(kept) = r
              kept += 1
          i += 1
      case ColumnKind.Uuid =>
        val ms = chunk.msbs
        val ls = chunk.lssbs
        while i < selCount do
          val r = sel(i)
          if (!all && !pres(r)) || bloom.mightContain(ScanBloom.hashUuid(ms(r), ls(r))) then
            out(kept) = r
            kept += 1
          i += 1
      case _ =>
        System.arraycopy(sel, 0, out, 0, selCount)
        kept = selCount
    kept
end ParquetChunkDecode
