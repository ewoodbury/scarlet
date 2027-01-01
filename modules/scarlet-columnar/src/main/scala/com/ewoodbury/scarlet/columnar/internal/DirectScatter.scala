package com.ewoodbury.scarlet.columnar.internal

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.core.internal.{HeapArrays, MemoryScope, Reservation}

@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.Null",
  ),
)
private[scarlet] object DirectScatter:

  /**
   * Two-pass direct scatter. Pass one computes each batch's `dest` in parallel. The per-batch part
   * counts then give every batch its own range in each right-sized part buffer, so pass two copies
   * the batches in parallel, still in input order, and no per-batch slice and no
   * `ColumnBatches.concat` copy exists. `dest` arrays stay live for pass two, then drop.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def directPublish(
      batches: Vector[ColumnBatch],
      parts: Int,
      parallelism: Int,
  )(destOf: ColumnBatch => (Array[Int], Array[Int])): Vector[ColumnBatch] =
    run(batches, parts, parallelism, _ => null, (_, batch) => destOf(batch))

  /**
   * [[directPublish]] over a [[Selected]]'s live slots: `dest` is indexed by slot and the source
   * row for a slot is `rows(slot)`. Only the selected rows are scattered.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def directPublishSelected(
      selected: Vector[Selected],
      parts: Int,
      parallelism: Int,
  )(destOf: Selected => (Array[Int], Array[Int])): Vector[ColumnBatch] =
    run(
      selected.map(_.batch),
      parts,
      parallelism,
      batch => selected(batch).rows,
      (batch, _) => destOf(selected(batch)),
    )

  /**
   * `destSelected` assignment for an `Int32` key: `floorMod` per selected row, null keys dropped.
   * Mirrors `HashExchange.partitionSelected`.
   */
  def destSelectedInt32(
      selected: Selected,
      keyOrdinal: Int,
      parts: Int,
  ): (Array[Int], Array[Int]) =
    val keys = ColumnHash.int32At(selected.batch, keyOrdinal)
    destSelected(selected, keys.validity.words, parts)(row =>
      Math.floorMod(keys.values(row), parts),
    )

  /**
   * `destSelected` assignment for a dictionary `Utf8` key: dictionary-hash `floorMod` per selected
   * row, null keys dropped. Mirrors `HashExchange.partitionSelectedUtf8`.
   */
  def destSelectedUtf8(selected: Selected, keyOrdinal: Int, parts: Int): (Array[Int], Array[Int]) =
    val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(selected.batch, keyOrdinal), keyOrdinal)
    val hashes = keys.hashes
    val codes = keys.codes
    destSelected(selected, keys.validity.words, parts)(row =>
      Math.floorMod(hashes(codes(row)), parts),
    )

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def destSelected(
      selected: Selected,
      keyWords: Array[Long],
      parts: Int,
  )(partOf: Int => Int): (Array[Int], Array[Int]) =
    val dest = new Array[Int](selected.count)
    val counts = new Array[Int](parts)
    var slot = 0
    while (slot < selected.count) {
      val row = selected.rows(slot)
      if (Validity.isSet(keyWords, row)) then
        val part = partOf(row)
        dest(slot) = part
        counts(part) += 1
      else dest(slot) = -1
      slot += 1
    }
    (dest, counts)

  /** Below this many rows the copy runs on the calling thread. */
  private val SerialRows = 8192

  /**
   * Where each batch writes. `starts(batch)(part)` is the first output row of `batch` in `part`.
   * `rows(batch)` maps a slot to its source row, and is null when the slot is the row.
   */
  private final class Layout(
      val dests: Array[Array[Int]],
      val starts: Array[Array[Int]],
      val rows: Array[Array[Int]],
      val totals: Array[Int],
  ):
    def batches: Int = dests.length

  /**
   * One column's pass two. [[copy]] calls for different pieces run on different threads and write
   * disjoint ranges. [[column]] runs after every copy, one call per part.
   */
  private abstract class Fill:
    def pieces: Int
    def copy(piece: Int): Unit
    def column(part: Int): Column

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def run(
      batches: Vector[ColumnBatch],
      parts: Int,
      parallelism: Int,
      rowsOf: Int => Array[Int],
      destOf: (Int, ColumnBatch) => (Array[Int], Array[Int]),
  ): Vector[ColumnBatch] =
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    require(parts > 0, s"parts must be positive, got $parts")
    require(batches.nonEmpty, "directPublish needs at least one batch")
    val held = new Reservation(MemoryScope.current)
    try runHeld(held, batches, parts, parallelism, rowsOf, destOf)
    finally held.close()

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def runHeld(
      held: Reservation,
      batches: Vector[ColumnBatch],
      parts: Int,
      parallelism: Int,
      rowsOf: Int => Array[Int],
      destOf: (Int, ColumnBatch) => (Array[Int], Array[Int]),
  ): Vector[ColumnBatch] =
    val assigned =
      MorselScheduler
        .map(batches, parallelism)((index, batch) => destOf(index, batch))
        .toArray
    val totals = new Array[Int](parts)
    val starts = new Array[Array[Int]](assigned.length)
    var d = 0
    while (d < assigned.length) {
      starts(d) = totals.clone()
      val counts = assigned(d)._2
      var p = 0
      while (p < parts) {
        totals(p) += counts(p)
        p += 1
      }
      d += 1
    }
    // The `dest` and `counts` arrays `destOf` made, plus the `starts` clones above. An empty
    // scatter estimates zero: its `dest` arrays are empty and its `starts` are all zero.
    if totals.sum > 0 then
      held.add(
        assigned.iterator
          .map(pair => HeapArrays.bytes(pair._1.length, 4) + HeapArrays.bytes(pair._2.length, 4))
          .sum +
          HeapArrays.bytes(assigned.length * parts, 4),
      )
    // The `rows` arrays belong to the caller (`Selected`), already accounted upstream.
    val rows = Array.tabulate(assigned.length)(rowsOf)
    val layout = Layout(assigned.map(_._1), starts, rows, totals)
    val schema = batches(0).schema
    val fills = Vector.tabulate(schema.size)(ordinal => fillOf(held, batches, layout, ordinal))
    val width = if totals.sum < SerialRows then 1 else parallelism
    val copies = fills.flatMap(fill => Vector.tabulate(fill.pieces)(piece => (fill, piece)))
    val _ = MorselScheduler.mapSteps(copies, width) { case (_, (fill, piece)) => fill.copy(piece) }
    MorselScheduler.mapSteps(Vector.range(0, parts), width) { (_, part) =>
      new ColumnBatch(schema, fills.map(_.column(part)), totals(part))
    }

  private def columnAt[A <: Column: ClassTag](column: Column): A =
    column match
      case a: A => a
      case other => throw new IllegalArgumentException(s"unexpected column $other")

  /** Reserves one output array per part, before any of them is made. */
  private def reserveOutputs(held: Reservation, layout: Layout, width: Int): Unit =
    held.add(layout.totals.iterator.map(total => HeapArrays.bytes(total, width)).sum)

  private def fillOf(
      held: Reservation,
      batches: Vector[ColumnBatch],
      layout: Layout,
      ordinal: Int,
  ): Fill =
    val sources = batches.map(_.columns(ordinal)).toArray
    sources(0) match
      case _: Int32Column =>
        val columns = sources.map(columnAt[Int32Column](_))
        new IntFill(
          held,
          layout,
          columns,
          columns.map(_.values),
          absences(columns.map(_.absence)),
        )((values, validity, length, absence) =>
          absence match
            case Some(bits) => Int32Column.withAbsence(values, validity, bits, length)
            case None => Int32Column.of(values, validity, length),
        )
      case _: Int64Column =>
        val columns = sources.map(columnAt[Int64Column](_))
        new LongFill(
          held,
          layout,
          columns,
          columns.map(_.values),
          absences(columns.map(_.absence)),
        )((values, validity, length, absence) =>
          absence match
            case Some(bits) => Int64Column.withAbsence(values, validity, bits, length)
            case None => Int64Column.of(values, validity, length),
        )
      case _: Float64Column =>
        val columns = sources.map(columnAt[Float64Column](_))
        new DoubleFill(held, layout, columns, columns.map(_.values))
      case _: Float32Column =>
        val columns = sources.map(columnAt[Float32Column](_))
        new FloatFill(held, layout, columns, columns.map(_.values))
      case _: BoolColumn =>
        val columns = sources.map(columnAt[BoolColumn](_))
        new ByteFill(held, layout, columns, columns.map(_.values))
      case _: DateColumn =>
        val columns = sources.map(columnAt[DateColumn](_))
        new IntFill(held, layout, columns, columns.map(_.values), None)(
          (values, validity, length, _) => DateColumn.of(values, validity, length),
        )
      case _: TimestampColumn =>
        val columns = sources.map(columnAt[TimestampColumn](_))
        new LongFill(held, layout, columns, columns.map(_.values), None)(
          (values, validity, length, _) => TimestampColumn.of(values, validity, length),
        )
      case _: TimeColumn =>
        val columns = sources.map(columnAt[TimeColumn](_))
        new LongFill(held, layout, columns, columns.map(_.values), None)(
          (values, validity, length, _) => TimeColumn.of(values, validity, length),
        )
      case first: DecimalColumn =>
        val columns = sources.map(columnAt[DecimalColumn](_))
        require(
          columns.forall(c => c.precision == first.precision && c.scale == first.scale),
          "cannot scatter decimals with different precision or scale",
        )
        if Decimal128.anyWide(columns) then new WideDecimalFill(held, layout, columns, first)
        else
          new LongFill(held, layout, columns, columns.map(_.values), None)(
            (values, validity, length, _) =>
              DecimalColumn.trusted(first.precision, first.scale, values, validity, length),
          )
      case _: DictUtf8Column =>
        new TextFill(held, layout, sources.map(columnAt[DictUtf8Column](_)))
      case _: BinaryColumn => new BinaryFill(held, layout, sources.map(columnAt[BinaryColumn](_)))
      case _: UuidColumn => new UuidFill(held, layout, sources.map(columnAt[UuidColumn](_)))
      case nested: NestedColumn =>
        new NestedFill(layout, sources.map(columnAt[NestedColumn](_)), nested.kind)

  /** The absence words per batch, or `None` when no batch has any. */
  private def absences(columns: Array[Option[Validity]]): Option[Array[Array[Long]]] =
    if columns.exists(_.isDefined) then Some(columns.map(_.fold(null: Array[Long])(_.words)))
    else None

  /** Copies one batch's live values into its range of each part. */
  private inline def scatter[V](
      layout: Layout,
      batch: Int,
      values: Array[V],
      outputs: Array[Array[V]],
  ): Unit =
    val dest = layout.dests(batch)
    val rows = layout.rows(batch)
    val cursor = layout.starts(batch).clone()
    var slot = 0
    if (rows eq null) then
      while (slot < dest.length) {
        val part = dest(slot)
        if (part >= 0) then
          val at = cursor(part)
          outputs(part)(at) = values(slot)
          cursor(part) = at + 1
        slot += 1
      }
    else
      while (slot < dest.length) {
        val part = dest(slot)
        if (part >= 0) then
          val at = cursor(part)
          outputs(part)(at) = values(rows(slot))
          cursor(part) = at + 1
        slot += 1
      }

  /**
   * One bitmap scattered in two steps, because two batches can share an output word. [[copy]]
   * fills words private to the batch, and [[merge]] ORs a part's words together.
   */
  private final class Bits(held: Reservation, layout: Layout, sources: Array[Array[Long]]):
    private val pieces =
      Array.fill(layout.batches, layout.totals.length)(Array.emptyLongArray)

    /** `source` null means no bit of this batch is set. */
    def copy(batch: Int): Unit =
      val source = sources(batch)
      if (source ne null) then
        val dest = layout.dests(batch)
        val rows = layout.rows(batch)
        val starts = layout.starts(batch)
        val parts = starts.length
        val ends = if batch + 1 < layout.batches then layout.starts(batch + 1) else layout.totals
        val words = pieces(batch)
        val base = new Array[Int](parts)
        var p = 0
        while (p < parts) {
          base(p) = starts(p) & ~63
          held.add(HeapArrays.bytes(((ends(p) - base(p) + 63) >>> 6), 8))
          words(p) = Validity.allocate(ends(p) - base(p))
          p += 1
        }
        val cursor = starts.clone()
        var slot = 0
        while (slot < dest.length) {
          val part = dest(slot)
          if (part >= 0) then
            val at = cursor(part)
            val row = if (rows eq null) then slot else rows(slot)
            if (Validity.isSet(source, row)) then Validity.setBit(words(part), at - base(part))
            cursor(part) = at + 1
          slot += 1
        }

    def merge(part: Int): Validity =
      val total = layout.totals(part)
      val merged = Validity.allocate(total)
      var b = 0
      while (b < layout.batches) {
        val words = pieces(b)(part)
        val from = layout.starts(b)(part) >>> 6
        var i = 0
        while (i < words.length) {
          merged(from + i) |= words(i)
          i += 1
        }
        b += 1
      }
      Validity.fromWords(merged, total)

  /** The validity of a scattered column. No bitmap is copied when every row is present. */
  private final class Present(held: Reservation, layout: Layout, columns: Array[? <: Column]):
    private val bits =
      if columns.forall(c => Validity.livePresent(c.validity, c.length)) then None
      else Some(new Bits(held, layout, columns.map(_.validity.words)))
    def copy(batch: Int): Unit = bits.foreach(_.copy(batch))
    def merge(part: Int): Validity =
      bits.fold(Validity.allValid(layout.totals(part)))(_.merge(part))

  private final class IntFill(
      held: Reservation,
      layout: Layout,
      columns: Array[? <: Column],
      values: Array[Array[Int]],
      absent: Option[Array[Array[Long]]],
  )(build: (Array[Int], Validity, Int, Option[Validity]) => Column)
      extends Fill:
    reserveOutputs(held, layout, 4)
    private val outputs = layout.totals.map(new Array[Int](_))
    private val present = new Present(held, layout, columns)
    private val absence = absent.map(new Bits(held, layout, _))
    def pieces: Int = layout.batches
    def copy(batch: Int): Unit =
      scatter(layout, batch, values(batch), outputs)
      present.copy(batch)
      absence.foreach(_.copy(batch))
    def column(part: Int): Column =
      build(outputs(part), present.merge(part), layout.totals(part), absence.map(_.merge(part)))

  private final class LongFill(
      held: Reservation,
      layout: Layout,
      columns: Array[? <: Column],
      values: Array[Array[Long]],
      absent: Option[Array[Array[Long]]],
  )(build: (Array[Long], Validity, Int, Option[Validity]) => Column)
      extends Fill:
    reserveOutputs(held, layout, 8)
    private val outputs = layout.totals.map(new Array[Long](_))
    private val present = new Present(held, layout, columns)
    private val absence = absent.map(new Bits(held, layout, _))
    def pieces: Int = layout.batches
    def copy(batch: Int): Unit =
      scatter(layout, batch, values(batch), outputs)
      present.copy(batch)
      absence.foreach(_.copy(batch))
    def column(part: Int): Column =
      build(outputs(part), present.merge(part), layout.totals(part), absence.map(_.merge(part)))

  private final class DoubleFill(
      held: Reservation,
      layout: Layout,
      columns: Array[Float64Column],
      values: Array[Array[Double]],
  ) extends Fill:
    reserveOutputs(held, layout, 8)
    private val outputs = layout.totals.map(new Array[Double](_))
    private val present = new Present(held, layout, columns)
    def pieces: Int = layout.batches
    def copy(batch: Int): Unit =
      scatter(layout, batch, values(batch), outputs)
      present.copy(batch)
    def column(part: Int): Column =
      Float64Column.of(outputs(part), present.merge(part), layout.totals(part))

  private final class FloatFill(
      held: Reservation,
      layout: Layout,
      columns: Array[Float32Column],
      values: Array[Array[Float]],
  ) extends Fill:
    reserveOutputs(held, layout, 4)
    private val outputs = layout.totals.map(new Array[Float](_))
    private val present = new Present(held, layout, columns)
    def pieces: Int = layout.batches
    def copy(batch: Int): Unit =
      scatter(layout, batch, values(batch), outputs)
      present.copy(batch)
    def column(part: Int): Column =
      Float32Column.of(outputs(part), present.merge(part), layout.totals(part))

  private final class ByteFill(
      held: Reservation,
      layout: Layout,
      columns: Array[BoolColumn],
      values: Array[Array[Byte]],
  ) extends Fill:
    reserveOutputs(held, layout, 1)
    private val outputs = layout.totals.map(new Array[Byte](_))
    private val present = new Present(held, layout, columns)
    def pieces: Int = layout.batches
    def copy(batch: Int): Unit =
      scatter(layout, batch, values(batch), outputs)
      present.copy(batch)
    def column(part: Int): Column =
      BoolColumn.of(outputs(part), present.merge(part), layout.totals(part))

  private final class UuidFill(held: Reservation, layout: Layout, columns: Array[UuidColumn])
      extends Fill:
    reserveOutputs(held, layout, 8)
    reserveOutputs(held, layout, 8)
    private val msbs = layout.totals.map(new Array[Long](_))
    private val lssbs = layout.totals.map(new Array[Long](_))
    private val present = new Present(held, layout, columns)
    def pieces: Int = layout.batches
    def copy(batch: Int): Unit =
      scatter(layout, batch, columns(batch).msbs, msbs)
      scatter(layout, batch, columns(batch).lssbs, lssbs)
      present.copy(batch)
    def column(part: Int): Column =
      UuidColumn.of(msbs(part), lssbs(part), present.merge(part), layout.totals(part))

  /** Each part takes its rows of every batch, and the lists and structs below them. */
  private final class NestedFill(
      layout: Layout,
      columns: Array[NestedColumn],
      kind: ColumnKind.Nested,
  ) extends Fill:
    def pieces: Int = 0
    def copy(piece: Int): Unit = ()
    def column(part: Int): Column =
      NestedColumn.taken(kind, columns.toVector, rowsOf(_, part), layout.totals(part))

    private def rowsOf(batch: Int, part: Int): Array[Int] =
      val dest = layout.dests(batch)
      val until =
        if batch + 1 < layout.batches then layout.starts(batch + 1)(part) else layout.totals(part)
      val out = new Array[Int](until - layout.starts(batch)(part))
      var filled = 0
      var slot = 0
      while filled < out.length do
        if dest(slot) == part then
          out(filled) = if layout.rows(batch) == null then slot else layout.rows(batch)(slot)
          filled += 1
        slot += 1
      out

  private final class WideDecimalFill(
      held: Reservation,
      layout: Layout,
      columns: Array[DecimalColumn],
      first: DecimalColumn,
  ) extends Fill:
    reserveOutputs(held, layout, 8)
    reserveOutputs(held, layout, 8)
    private val highs = layout.totals.map(new Array[Long](_))
    private val lows = layout.totals.map(new Array[Long](_))
    private val present = new Present(held, layout, columns)
    def pieces: Int = layout.batches
    def copy(batch: Int): Unit =
      scatter(layout, batch, Decimal128.highsOf(columns(batch)), highs)
      scatter(layout, batch, columns(batch).lows, lows)
      present.copy(batch)
    def column(part: Int): Column =
      Decimal128.column(
        first.precision,
        first.scale,
        highs(part),
        lows(part),
        present.merge(part),
        layout.totals(part),
      )

  /**
   * Codes move first, still in their batch's dictionary. When the dictionaries differ, each part
   * then recodes its own rows, batch by batch, so its dictionary is in first-seen order and holds
   * only strings the part uses.
   */
  private final class TextFill(held: Reservation, layout: Layout, columns: Array[DictUtf8Column])
      extends Fill:
    private val head = columns(0).texts
    private val shared =
      columns.forall(column => ColumnBatches.sameDictionary(column.texts, head))
    reserveOutputs(held, layout, 4)
    private val outputs = layout.totals.map(new Array[Int](_))
    private val present = new Present(held, layout, columns)
    def pieces: Int = layout.batches
    def copy(batch: Int): Unit =
      scatter(layout, batch, columns(batch).codes, outputs)
      present.copy(batch)
    def column(part: Int): Column =
      val total = layout.totals(part)
      val validity = present.merge(part)
      // An empty part keeps the head dictionary, as the slice-then-concat `concat` of empty
      // slices did; non-empty parts keep only interned strings.
      if shared || total == 0 then columns(0).withCodes(outputs(part), validity, total)
      else recode(part, validity).column(outputs(part), validity, total)

    private def recode(part: Int, validity: Validity): DictUtf8Column.Words =
      val codes = outputs(part)
      val bits = validity.words
      val longest = columns.iterator.map(_.texts.length).max
      // Start small and grow: a part pays only for the distinct strings it actually holds.
      val words = new DictUtf8Column.Words(16, 16, held)
      // The `remap` array is scratch for this part only, so it is given back when recode returns.
      val remapBytes = HeapArrays.bytes(longest, 4)
      held.add(remapBytes)
      try
        val remap = new Array[Int](longest)
        var mapped = columns(0).texts
        var b = 0
        while (b < layout.batches) {
          val from = layout.starts(b)(part)
          val until =
            if b + 1 < layout.batches then layout.starts(b + 1)(part) else layout.totals(part)
          if (from < until) then
            val dictionary = columns(b).texts
            val hashes = columns(b).hashesFor(until - from)
            if !(dictionary eq mapped) then
              java.util.Arrays.fill(remap, 0, dictionary.length, 0)
              mapped = dictionary
            var at = from
            while (at < until) {
              if (Validity.isSet(bits, at)) then
                val code = codes(at)
                var found = remap(code)
                if (found == 0) then
                  found = words.intern(
                    dictionary,
                    code,
                    DictUtf8Column.hashAt(hashes, dictionary, code),
                  ) + 1
                  remap(code) = found
                codes(at) = found - 1
              else codes(at) = 0
              at += 1
            }
          b += 1
        }
        words
      finally held.add(-remapBytes)

  /** Variable-width bytes. One piece: the byte offsets of a batch depend on those before it. */
  private final class BinaryFill(held: Reservation, layout: Layout, columns: Array[BinaryColumn])
      extends Fill:
    private val totals = layout.totals
    held.add(
      totals.iterator
        .map(total => HeapArrays.bytes(total + 1, 4) + HeapArrays.bytes(((total + 63) >>> 6), 8))
        .sum,
    )
    private val offsets = totals.map(total => new Array[Int](total + 1))
    private val bytes = new Array[Array[Byte]](totals.length)
    private val words = totals.map(Validity.allocate)
    def pieces: Int = 1

    private inline def eachRow(inline body: (BinaryColumn, Int, Int) => Unit): Unit =
      var b = 0
      while (b < layout.batches) {
        val column = columns(b)
        val dest = layout.dests(b)
        val rows = layout.rows(b)
        var slot = 0
        while (slot < dest.length) {
          val part = dest(slot)
          if (part >= 0) then body(column, if (rows eq null) then slot else rows(slot), part)
          slot += 1
        }
        b += 1
      }

    def copy(piece: Int): Unit =
      val byteTotals = new Array[Int](totals.length)
      eachRow { (column, row, part) =>
        byteTotals(part) += column.offsets(row + 1) - column.offsets(row)
      }
      var p = 0
      while (p < totals.length) {
        held.add(HeapArrays.bytes(byteTotals(p), 1))
        bytes(p) = new Array[Byte](byteTotals(p))
        p += 1
      }
      val rowCursor = new Array[Int](totals.length)
      val byteCursor = new Array[Int](totals.length)
      eachRow { (column, row, part) =>
        val at = rowCursor(part)
        val from = column.offsets(row)
        val length = column.offsets(row + 1) - from
        offsets(part)(at) = byteCursor(part)
        System.arraycopy(column.bytes, from, bytes(part), byteCursor(part), length)
        byteCursor(part) += length
        if (Validity.isSet(column.validity.words, row)) then Validity.setBit(words(part), at)
        rowCursor(part) = at + 1
      }
      p = 0
      while (p < totals.length) {
        offsets(p)(rowCursor(p)) = byteCursor(p)
        p += 1
      }

    def column(part: Int): Column =
      BinaryColumn.of(
        offsets(part),
        bytes(part),
        Validity.fromWords(words(part), totals(part)),
        totals(part),
      )
