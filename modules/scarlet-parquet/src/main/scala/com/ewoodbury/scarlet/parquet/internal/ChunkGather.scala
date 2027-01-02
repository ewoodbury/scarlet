package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Collects the surviving rows of the chunks of one row group into batches of
 * [[ParquetChunkDecode.ChunkSize]] rows, so a selective scan hands out a few full batches and not
 * many small ones.
 *
 * `give` gets each batch and answers whether its arrays may be written again. Then the next batch
 * goes into the same arrays, which are still in the CPU cache. New arrays never are.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class ChunkGather(
    give: (Vector[WideInput], ChunkSpan) => Boolean,
    account: Long => Unit = _ => (),
):
  import ChunkGather.*

  private var columns = Array.empty[Gathered]
  private var filled = 0
  private var group = -1
  private var first = 0
  private var last = 0

  /** Appends rows `sel(0 until count)` of one chunk. */
  def add(chunks: Array[ReusableChunk], sel: Array[Int], count: Int, in: Int, chunk: Int): Unit =
    if columns.length != chunks.length then
      columns = chunks.map(c => new Gathered(c.field, account))
    if in != group || !continues(chunks) then
      flush()
      group = in
    var from = 0
    while from < count do
      if filled == 0 then
        first = chunk
        open(chunks)
      val rows = math.min(count - from, Size - filled)
      var c = 0
      while c < columns.length do
        columns(c).append(chunks(c), sel, from, rows, filled)
        c += 1
      last = chunk
      filled += rows
      from += rows
      if filled == Size then flush()

  /** Hands out the rows held back. Nothing is held after this. */
  def flush(): Unit =
    if filled > 0 then
      val rows = filled
      filled = 0
      val batch = columns.iterator.map(_.input(rows)).toVector
      val again = give(batch, ChunkSpan(rows, group, first, last))
      // A short batch has arrays of its own length.
      if rows == Size then columns.foreach(_.done(again))

  private def continues(chunks: Array[ReusableChunk]): Boolean =
    var c = 0
    while c < columns.length && columns(c).follows(chunks(c)) do c += 1
    c == columns.length

  private def open(chunks: Array[ReusableChunk]): Unit =
    var c = 0
    while c < columns.length do
      columns(c).open(chunks(c))
      c += 1

@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[scarlet] object ChunkGather:

  private val Size = ParquetChunkDecode.ChunkSize

  /**
   * Tests set this. Arrays given back are overwritten, so a reader that kept one gets it wrong.
   */
  @volatile private[scarlet] var scribble = false

  /**
   * One output column. Its arrays hold [[Size]] rows, or as many as a smaller row group has. The
   * rows held are of one row group, so they fit.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[parquet] final class Gathered(field: ColumnField, account: Long => Unit):
    private def ensure[A](
        old: Array[A],
        room: Int,
        width: Int,
        make: Int => Array[A],
    ): Array[A] =
      if old.length >= room then old
      else
        val fresh = HeapArrays.bytes(room, width)
        val gone = HeapArrays.bytes(old.length, width)
        account(fresh)
        val next = make(room)
        account(-gone)
        next

    private var ints = Array.emptyIntArray
    private var longs = Array.emptyLongArray
    private var highs = Array.emptyLongArray
    private var lows = Array.emptyLongArray
    private var doubles = Array.emptyDoubleArray
    private var floats = Array.emptyFloatArray
    private var bools = Array.emptyBooleanArray
    // The rows held, when each has its text in a page and not a code. Their codes are in `ints`.
    private var gather = Option.empty[TextGather]
    private var gatherRoom = 0
    private var binaries = Array.empty[BinaryBytes]
    private var present = Array.emptyBooleanArray
    private var allPresent = true
    private var validated = true
    // The dictionary of the rows held, when they are held as its codes in `ints`.
    private var coded = Option.empty[Dictionary]

    private def codesOf(chunk: ReusableChunk): Option[Dictionary] =
      if field.kind != ColumnKind.Utf8 then None
      else
        chunk.dictionary match
          case found @ Some(Dictionary.Strings(_)) if chunk.codes.length >= chunk.length => found
          case _ => None

    /** Whether `chunk`'s rows can go behind the rows already held. */
    def follows(chunk: ReusableChunk): Boolean =
      field.kind != ColumnKind.Utf8 || ((coded, codesOf(chunk)) match
        case (Some(held), Some(next)) => held eq next
        case (None, None) => true
        case _ => false)

    def open(chunk: ReusableChunk): Unit =
      val room = chunk.capacity
      coded = codesOf(chunk)
      allPresent = true
      validated = true
      if coded.isEmpty then chunk.materialize()
      field.kind match
        case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
        case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
        case ColumnKind.Int32 | ColumnKind.Date =>
          ints = ensure(ints, room, 4, size => new Array[Int](size))
        case ColumnKind.Utf8 =>
          ints = ensure(ints, room, 4, size => new Array[Int](size))
        case ColumnKind.Decimal(precision, _) if precision > DecimalRules.MaxPrecision =>
          longs = ensure(longs, room, 8, size => new Array[Long](size))
          highs = ensure(highs, room, 8, size => new Array[Long](size))
        case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time |
            ColumnKind.Decimal(_, _) =>
          longs = ensure(longs, room, 8, size => new Array[Long](size))
        case ColumnKind.Float64 =>
          doubles = ensure(doubles, room, 8, size => new Array[Double](size))
        case ColumnKind.Float32 =>
          floats = ensure(floats, room, 4, size => new Array[Float](size))
        case ColumnKind.Bool =>
          bools = ensure(bools, room, 1, size => new Array[Boolean](size))
        case ColumnKind.Binary =>
          binaries =
            ensure(binaries, room, HeapArrays.Reference, size => new Array[BinaryBytes](size))
        case ColumnKind.Uuid =>
          longs = ensure(longs, room, 8, size => new Array[Long](size))
          lows = ensure(lows, room, 8, size => new Array[Long](size))

    def append(chunk: ReusableChunk, sel: Array[Int], from: Int, rows: Int, at: Int): Unit =
      if coded.isEmpty then chunk.materialize()
      validated = validated && chunk.decimalValidated
      if !chunk.allPresent then
        present = ensure(present, chunk.capacity, 1, size => new Array[Boolean](size))
        copyBools(chunk.present, sel, from, rows, present, at)
        if allPresent && !allSet(present, at, at + rows) then
          java.util.Arrays.fill(present, 0, at, true)
          allPresent = false
      else if !allPresent then java.util.Arrays.fill(present, at, at + rows, true)
      field.kind match
        case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
        case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
        case ColumnKind.Int32 | ColumnKind.Date =>
          copyInts(chunk.ints, sel, from, rows, ints, at)
        case ColumnKind.Utf8 =>
          if coded.isEmpty then gatherTexts(chunk, sel, from, rows, at)
          else
            copyInts(chunk.codes, sel, from, rows, ints, at)
            // A null row's code is any number, so give it one that is in the dictionary.
            if !chunk.allPresent then clearAbsent(present, ints, at, at + rows)
        case ColumnKind.Decimal(precision, _) if precision > DecimalRules.MaxPrecision =>
          copyLongs(chunk.highs, sel, from, rows, highs, at)
          copyLongs(chunk.longs, sel, from, rows, longs, at)
        case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time |
            ColumnKind.Decimal(_, _) =>
          copyLongs(chunk.longs, sel, from, rows, longs, at)
        case ColumnKind.Float64 => copyDoubles(chunk.doubles, sel, from, rows, doubles, at)
        case ColumnKind.Float32 => copyFloats(chunk.floats, sel, from, rows, floats, at)
        case ColumnKind.Bool => copyBools(chunk.bools, sel, from, rows, bools, at)
        case ColumnKind.Binary => copyRefs(chunk.binaries, sel, from, rows, binaries, at)
        case ColumnKind.Uuid =>
          copyLongs(chunk.msbs, sel, from, rows, longs, at)
          copyLongs(chunk.lssbs, sel, from, rows, lows, at)

    private def opened(room: Int): TextGather = gather match
      case Some(found) if gatherRoom >= room => found
      case _ =>
        val made = new TextGather(room, account)
        gatherRoom = room
        gather = Some(made)
        made

    /** Copies the selected texts out of the page. A null row is code zero. */
    private def gatherTexts(
        chunk: ReusableChunk,
        sel: Array[Int],
        from: Int,
        rows: Int,
        at: Int,
    ): Unit =
      val texts = opened(chunk.capacity)
      val (all, has) = (chunk.allPresent, chunk.present)
      if chunk.inPage then
        val (page, starts, ends) = (chunk.textPage, chunk.textFrom, chunk.textUntil)
        var i = 0
        while i < rows do
          val row = sel(from + i)
          ints(at + i) = if all || has(row) then texts.add(page, starts(row), ends(row)) else 0
          i += 1
      else
        val strings = chunk.strings
        var i = 0
        while i < rows do
          val row = sel(from + i)
          ints(at + i) = if all || has(row) then texts.add(strings(row)) else 0
          i += 1

    private def codedText(
        codes: Array[Int],
        dictionary: Texts,
        hashes: DictHashes,
        bits: Array[Boolean],
    ): WideInput =
      val view = new Utf8Codes(codes, dictionary, hashes)
      WideInput.codedText(field.name, view, Array.empty[String], bits, allPresent)

    /** The first `rows` rows. A full column is the arrays themselves; a short one is a copy. */
    def input(rows: Int): WideInput =
      val whole = rows == Size
      def cutLongs(values: Array[Long]): Array[Long] =
        if whole then values else java.util.Arrays.copyOf(values, rows)
      def cutInts(values: Array[Int]): Array[Int] =
        if whole then values else java.util.Arrays.copyOf(values, rows)
      val bits =
        if allPresent then ReusableChunk.allTrue(rows)
        else if whole then present
        else java.util.Arrays.copyOf(present, rows)
      val name = field.name
      field.kind match
        case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
        case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
        case ColumnKind.Int32 => WideInput.ownedInts(name, cutInts(ints), bits, allPresent)
        case ColumnKind.Date => WideInput.ownedNullableDates(name, cutInts(ints), bits, allPresent)
        case ColumnKind.Utf8 =>
          coded match
            case Some(found @ Dictionary.Strings(entries)) =>
              if Utf8Codes.indexes(entries.size, rows) then
                codedText(cutInts(ints), entries.texts, found.textHashes, bits)
              else
                val texts = opened(rows)
                val codes = new Array[Int](rows)
                var i = 0
                while i < rows do
                  if bits(i) then codes(i) = entries.addTo(texts, ints(i))
                  i += 1
                val (dictionary, hashes) = texts.take()
                codedText(codes, dictionary, hashes, bits)
            case _ =>
              val (dictionary, hashes) = opened(rows).take()
              codedText(cutInts(ints), dictionary, hashes, bits)
        case ColumnKind.Int64 => WideInput.ownedLongs(name, cutLongs(longs), bits, allPresent)
        case ColumnKind.Timestamp =>
          WideInput.ownedNullableTimestamps(name, cutLongs(longs), bits, allPresent)
        case ColumnKind.Time =>
          WideInput.ownedNullableTimes(name, cutLongs(longs), bits)
        case ColumnKind.Decimal(p, s) =>
          if p > DecimalRules.MaxPrecision then
            val wideBits =
              if bits.length == rows then bits else java.util.Arrays.copyOf(bits, rows)
            WideInput.ownedWideDecimals(
              name,
              p,
              s,
              cutLongs(highs),
              cutLongs(longs),
              wideBits,
            )
          else
            val values = cutLongs(longs)
            if validated then
              WideInput.trustedNullableDecimals(name, p, s, values, bits, allPresent)
            else WideInput.ownedDecimals(name, p, s, values, bits, allPresent)
        case ColumnKind.Float64 =>
          val values = if whole then doubles else java.util.Arrays.copyOf(doubles, rows)
          WideInput.ownedDoubles(name, values, bits, allPresent)
        case ColumnKind.Float32 =>
          val values = if whole then floats else java.util.Arrays.copyOf(floats, rows)
          WideInput.ownedFloats(name, values, bits, allPresent)
        case ColumnKind.Bool =>
          val values = if whole then bools else java.util.Arrays.copyOf(bools, rows)
          WideInput.ownedBools(name, values, bits, allPresent)
        case ColumnKind.Binary =>
          val values = if whole then binaries else java.util.Arrays.copyOf(binaries, rows)
          WideInput.ownedNullableBinaries(name, values, bits, allPresent)
        case ColumnKind.Uuid =>
          WideInput.ownedNullableUuids(name, cutLongs(longs), cutLongs(lows), bits, allPresent)

    private def ownBytes: Long =
      HeapArrays.bytes(ints.length, 4) +
        HeapArrays.bytes(longs.length, 8) +
        HeapArrays.bytes(highs.length, 8) +
        HeapArrays.bytes(lows.length, 8) +
        HeapArrays.bytes(doubles.length, 8) +
        HeapArrays.bytes(floats.length, 4) +
        HeapArrays.bytes(bools.length, 1) +
        HeapArrays.bytes(binaries.length, HeapArrays.Reference) +
        HeapArrays.bytes(present.length, 1)

    /** The reader of the last full batch is finished with it, or keeps its arrays. */
    def done(again: Boolean): Unit =
      if !again then
        account(-ownBytes)
        ints = Array.emptyIntArray
        longs = Array.emptyLongArray
        highs = Array.emptyLongArray
        lows = Array.emptyLongArray
        doubles = Array.emptyDoubleArray
        floats = Array.emptyFloatArray
        bools = Array.emptyBooleanArray
        binaries = Array.empty[BinaryBytes]
        present = Array.emptyBooleanArray
      else if scribble then
        java.util.Arrays.fill(ints, Int.MinValue + 7)
        java.util.Arrays.fill(longs, Long.MinValue + 7L)
        java.util.Arrays.fill(highs, Long.MinValue + 11L)
        java.util.Arrays.fill(lows, -7L)
        java.util.Arrays.fill(doubles, Double.NaN)
        java.util.Arrays.fill(floats, Float.NaN)
        java.util.Arrays.fill(present, false)

  private def clearAbsent(has: Array[Boolean], codes: Array[Int], from: Int, until: Int): Unit =
    var i = from
    while i < until do
      if !has(i) then codes(i) = 0
      i += 1

  private def allSet(has: Array[Boolean], from: Int, until: Int): Boolean =
    var i = from
    while i < until && has(i) do i += 1
    i == until

  private def copyInts(
      from: Array[Int],
      sel: Array[Int],
      first: Int,
      rows: Int,
      to: Array[Int],
      at: Int,
  ): Unit =
    var i = 0
    while i < rows do
      to(at + i) = from(sel(first + i))
      i += 1

  private def copyLongs(
      from: Array[Long],
      sel: Array[Int],
      first: Int,
      rows: Int,
      to: Array[Long],
      at: Int,
  ): Unit =
    var i = 0
    while i < rows do
      to(at + i) = from(sel(first + i))
      i += 1

  private def copyDoubles(
      from: Array[Double],
      sel: Array[Int],
      first: Int,
      rows: Int,
      to: Array[Double],
      at: Int,
  ): Unit =
    var i = 0
    while i < rows do
      to(at + i) = from(sel(first + i))
      i += 1

  private def copyFloats(
      from: Array[Float],
      sel: Array[Int],
      first: Int,
      rows: Int,
      to: Array[Float],
      at: Int,
  ): Unit =
    var i = 0
    while i < rows do
      to(at + i) = from(sel(first + i))
      i += 1

  private def copyBools(
      from: Array[Boolean],
      sel: Array[Int],
      first: Int,
      rows: Int,
      to: Array[Boolean],
      at: Int,
  ): Unit =
    var i = 0
    while i < rows do
      to(at + i) = from(sel(first + i))
      i += 1

  private def copyRefs[A <: AnyRef](
      from: Array[A],
      sel: Array[Int],
      first: Int,
      rows: Int,
      to: Array[A],
      at: Int,
  ): Unit =
    var i = 0
    while i < rows do
      to(at + i) = from(sel(first + i))
      i += 1
