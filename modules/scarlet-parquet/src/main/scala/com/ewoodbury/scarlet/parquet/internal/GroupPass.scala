package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * One pass over the chunks of a row group. Each chunk goes through `acts`, which load columns and
 * narrow the selection, until no row is left.
 *
 * An act runs for thousands of rows, so a call to it costs nothing, but the JIT must not inline
 * the acts into the loop. When it did, the loop was 100 KB of machine code that took 0.2 s to
 * compile, and each query with another shape made it start again. All acts are called from
 * [[GroupPass.go]]. More than two classes meet there, so the JIT compiles each act on its own.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class GroupPass private (
    reader: ParquetFileReader,
    group: Int,
    schema: Array[ColumnField],
    leaves: Array[Int],
    val chunkRows: Int,
    split: Option[SplitGroup],
):
  import GroupPass.*
  import ParquetChunkDecode.{ChunkSize, EveryRow}

  reader.working(leaves.length)

  val cursors: Array[ParquetColumnCursor] =
    leaves.map(leaf => new ParquetColumnCursor(reader, group, leaf, schema(leaf), split))
  val chunks: Array[ReusableChunk] =
    leaves.map(leaf => new ReusableChunk(schema(leaf), reader.leafOf(leaf), ChunkSize))
  val loaded = new Array[Boolean](leaves.length)
  private val pendingSkip = new Array[Int](leaves.length)
  private val selA = new Array[Int](ChunkSize)
  private val selB = new Array[Int](ChunkSize)

  /** The number of the chunk in its row group. */
  var chunk = 0

  /** The rows of the chunk, and those still selected: `sel(0 until count)`. */
  var rows = 0
  var sel: Array[Int] = EveryRow
  var count = 0

  /** Where a filter writes its selection, before [[narrow]]. */
  var out: Array[Int] = selA

  // What [[Load]] is to load.
  private var slot = 0
  private var whole = false
  private var codesOnly = false

  /** The filter wrote `kept` rows to `out`. The shared first selection is never written. */
  def narrow(kept: Int): Unit =
    val read = sel
    sel = out
    out = if read eq EveryRow then selB else read
    count = kept

  /** Has the selected rows of a column in its chunk, or every row when `every` is set. */
  def load(at: Int, every: Boolean, codes: Boolean): Unit =
    if !loaded(at) then
      slot = at
      whole = every
      codesOnly = codes
      go(Load, this)

  /** Moves a column's cursor to this chunk. */
  def reach(at: Int): Unit =
    val behind = pendingSkip(at)
    if behind > 0 then
      cursors(at).skip(behind)
      pendingSkip(at) = 0

  private def decode(): Unit =
    reach(slot)
    if whole then cursors(slot).decodeChunk(rows, chunks(slot), codesOnly)
    else cursors(slot).decodeChunkAt(rows, sel, count, chunks(slot), codesOnly)
    loaded(slot) = true

  private def pass(): Unit =
    var at = 0
    while at < loaded.length do
      if !loaded(at) then pendingSkip(at) += rows
      at += 1

  private var acts = Array.empty[Act]

  /** Goes over the whole row group. */
  def run(): Unit =
    over(0, chunkRows)
    release()

  // The row after the last one of the last chunk.
  private var reached = 0

  /** Goes over rows `start` until `end`, which come after all rows of an earlier call. */
  def over(start: Int, end: Int): Unit =
    var at = 0
    while at < pendingSkip.length do
      pendingSkip(at) += start - reached
      at += 1
    reached = end
    var from = start
    while from < end do
      CancellationToken.checkCurrent()
      rows = math.min(ChunkSize, end - from)
      chunk = from / ChunkSize
      java.util.Arrays.fill(loaded, false)
      sel = EveryRow
      out = selA
      count = rows
      var next = 0
      while next < acts.length && count > 0 do
        go(acts(next), this)
        next += 1
      go(Pass, this)
      from += rows

  /** Gives the pages back. Nothing is read after this. */
  def release(): Unit = cursors.foreach(_.release())

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object GroupPass:
  import ParquetChunkDecode.*

  /** What a pass does with one chunk. */
  sealed abstract class Act:
    def run(pass: GroupPass): Unit

  /** The only place an act is called from. */
  private def go(act: Act, pass: GroupPass): Unit = act.run(pass)

  private object Load extends Act:
    def run(pass: GroupPass): Unit = pass.decode()

  /** Leaves the chunk. Columns that were not loaded skip its rows when they next are. */
  private object Pass extends Act:
    def run(pass: GroupPass): Unit = pass.pass()

  /** The filter of a join. The first one reads a column before any row is dropped. */
  private final class ByJoin(bloom: ScanBloom, slot: Int, first: Boolean) extends Act:
    private val masks = new DictMaskCache
    def run(pass: GroupPass): Unit =
      pass.load(slot, first, true)
      pass.narrow(filterBloom(bloom, pass.chunks(slot), masks, pass.sel, pass.count, pass.out))

  private final class ByColumn(stage: SingleColStage, slot: Int) extends Act:
    def run(pass: GroupPass): Unit =
      val chunk = pass.chunks(slot)
      if !pass.loaded(slot) then
        chunk.likeRequested = chunk.likeCount > 0
        pass.load(slot, false, true)
        chunk.likeRequested = false
      pass.narrow(stage.filter(chunk, pass.sel, pass.count, pass.out))

  private final class ByTree(stage: TreeStage, slotOf: Map[Int, Int]) extends Act:
    def run(pass: GroupPass): Unit =
      val load: ParquetTreeFilter.Load = leaf =>
        val slot = slotOf(leaf)
        pass.load(slot, false, true)
        pass.chunks(slot)
      pass.narrow(stage.node.filter(load, pass.sel, pass.count, pass.out))

  private final class ByRow(stage: FallbackStage, slotOf: Map[Int, Int]) extends Act:
    private val slots = stage.leavesArray.map(slotOf)
    def run(pass: GroupPass): Unit =
      slots.foreach(pass.load(_, true, false))
      pass.narrow(stage.filter(pass.chunks, slotOf, pass.sel, pass.count, pass.out))

  /** Compares two columns. */
  private final class ByPair(left: Int, right: Int, compare: ScanColumnCompare) extends Act:
    def run(pass: GroupPass): Unit =
      pass.load(left, true, false)
      pass.load(right, true, false)
      val (l, r) = (pass.chunks(left), pass.chunks(right))
      val typed = ParquetTreeFilter.pair(compare.op, l, r, pass.sel, pass.count, pass.out)
      if typed >= 0 then pass.narrow(typed)
      else
        val columns = Map(l.field.name -> l.toWideColumn, r.field.name -> r.toWideColumn)
        val (rows, kept) =
          ParquetPredicateEval.selectCompares(Vector(compare), columns, pass.sel, pass.count)
        System.arraycopy(rows, 0, pass.out, 0, kept)
        pass.narrow(kept)

  /** The last act, which takes the rows that are left. `slots` are the columns it reads. */
  sealed abstract class Take extends Act:
    protected var slots = Array.emptyIntArray
    private[GroupPass] def read(at: Array[Int]): Unit = slots = at

  /** Hands each chunk to `consumer`. */
  final class Handed(consumer: DecodedChunkConsumer, group: Int) extends Take:
    private var chunks = Array.empty[ReusableChunk]
    def run(pass: GroupPass): Unit =
      if chunks.isEmpty then chunks = slots.map(pass.chunks(_))
      var k = 0
      while k < slots.length do
        val slot = slots(k)
        val keepCodes = pass.chunks(slot).field.kind == ColumnKind.Utf8
        if !pass.loaded(slot) then pass.load(slot, false, keepCodes)
        else if !keepCodes then pass.chunks(slot).materialize()
        k += 1
      consumer.onChunk(chunks, pass.sel, pass.count, group, pass.chunk)

  /** Collects the rows of the whole row group. */
  final class Kept(filtered: Boolean) extends Take:
    private var buffers = Array.empty[ColumnBuffer]
    def run(pass: GroupPass): Unit =
      if buffers.isEmpty then
        val capacity = if filtered then math.min(pass.chunkRows, ChunkSize) else pass.chunkRows
        buffers = slots.map { slot =>
          val chunk = pass.chunks(slot)
          ColumnBuffer.of(chunk.field, chunk.leaf, capacity)
        }
      any = true
      var k = 0
      while k < slots.length do
        val slot = slots(k)
        val chunk = pass.chunks(slot)
        if pass.loaded(slot) then chunk.appendSelectedTo(buffers(k), pass.sel, pass.count)
        else
          pass.reach(slot)
          pass.cursors(slot).decodeSelected(pass.rows, pass.sel, pass.count, buffers(k), chunk)
          pass.loaded(slot) = true
        k += 1
    private var any = false

    /** The columns, or None when no row was left. */
    def result: Option[Vector[WideInput]] = Option.when(any)(buffers.toVector.map(_.input))

  def of(
      reader: ParquetFileReader,
      group: Int,
      schema: Array[ColumnField],
      indices: Vector[Int],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomLeaf: Option[Int],
      compares: Vector[ScanColumnCompare],
      take: Take,
      split: Option[SplitGroup] = None,
  ): GroupPass =
    val stages = buildStages(predicate.map(conjuncts).getOrElse(Vector.empty), schema).toVector
    val pairs = resolveCompares(compares, schema)
    val joins = bloom
      .zip(bloomLeaf)
      .toVector ++ bloom.toVector.flatMap(_.others).flatMap { (name, found) =>
      ParquetGroupDecode.resolveBloomLeaf(schema.toVector, Some(found), Some(name)).map((found, _))
    }
    val leaves = (joins.map(_._2) ++ stages.flatMap(_.leaves) ++
      pairs.flatMap((left, right, _) => Vector(left, right)) ++ indices).distinct
    val slotOf = leaves.zipWithIndex.toMap
    val chunkRows = leaves.headOption
      .map(leaf => reader.chunkMeta(group, leaf).numValues)
      .getOrElse(reader.numRows(group))
    val pass = new GroupPass(
      reader,
      group,
      schema,
      leaves.toArray,
      math.min(chunkRows, Int.MaxValue.toLong).toInt,
      split,
    )
    val filters = stages.map {
      case single: SingleColStage =>
        val slot = slotOf(single.leaf)
        single.armPlainUtf8(pass.chunks(slot))
        new ByColumn(single, slot)
      case tree: TreeStage => new ByTree(tree, slotOf)
      case rows: FallbackStage => new ByRow(rows, slotOf)
    }
    take.read(indices.map(slotOf).toArray)
    pass.acts = (joins.zipWithIndex.map { case ((found, leaf), at) =>
      new ByJoin(found, slotOf(leaf), at == 0 && bloomLeaf.isDefined)
    } ++ filters ++ pairs.map((left, right, compare) =>
      new ByPair(slotOf(left), slotOf(right), compare),
    ) :+ take).toArray
    pass
