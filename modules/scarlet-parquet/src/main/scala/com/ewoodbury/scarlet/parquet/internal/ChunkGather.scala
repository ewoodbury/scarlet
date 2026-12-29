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
private[parquet] final class ChunkGather(give: (Vector[WideInput], ChunkSpan) => Boolean):
  import ChunkGather.*

  private var columns = Array.empty[Gathered]
  private var filled = 0
  private var group = -1
  private var first = 0
  private var last = 0

  /** Appends rows `sel(0 until count)` of one chunk. */
  def add(chunks: Array[ReusableChunk], sel: Array[Int], count: Int, in: Int, chunk: Int): Unit =
    if columns.length != chunks.length then columns = chunks.map(c => new Gathered(c.field))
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

  /** One output column. Its arrays hold [[Size]] rows. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[parquet] final class Gathered(field: ColumnField):
    private var ints = Array.emptyIntArray
    private var longs = Array.emptyLongArray
    private var lows = Array.emptyLongArray
    private var doubles = Array.emptyDoubleArray
    private var floats = Array.emptyFloatArray
    private var bools = Array.emptyBooleanArray
    private var strings = Array.empty[String]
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

    /**
     * The dictionary of a chunk of numbers that are still codes. The rows wanted are looked up as
     * they are copied, so the others never are.
     */
    private def numbersOf(chunk: ReusableChunk): Option[Dictionary] =
      if !chunk.codesOnly || !chunk.allPresent then None
      else
        (field.kind, chunk.dictionary) match
          case (
                ColumnKind.Int32 | ColumnKind.Date | ColumnKind.Int64 | ColumnKind.Decimal(_, _),
                found @ Some(Dictionary.Ints(_, _)),
              ) =>
            found
          case (ColumnKind.Float64, found @ Some(Dictionary.Doubles(_))) => found
          case _ => None

    /** Whether `chunk`'s rows can go behind the rows already held. */
    def follows(chunk: ReusableChunk): Boolean =
      field.kind != ColumnKind.Utf8 || ((coded, codesOf(chunk)) match
        case (Some(held), Some(next)) => held eq next
        case (None, None) => true
        case _ => false)

    def open(chunk: ReusableChunk): Unit =
      coded = codesOf(chunk)
      allPresent = true
      validated = true
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Date =>
          if ints.length < Size then ints = new Array[Int](Size)
        case ColumnKind.Utf8 =>
          if coded.isDefined then
            if ints.length < Size then ints = new Array[Int](Size)
          else if strings.length < Size then strings = new Array[String](Size)
        case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Decimal(_, _) =>
          if longs.length < Size then longs = new Array[Long](Size)
        case ColumnKind.Float64 =>
          if doubles.length < Size then doubles = new Array[Double](Size)
        case ColumnKind.Float32 =>
          if floats.length < Size then floats = new Array[Float](Size)
        case ColumnKind.Bool => if bools.length < Size then bools = new Array[Boolean](Size)
        case ColumnKind.Binary =>
          if binaries.length < Size then binaries = new Array[BinaryBytes](Size)
        case ColumnKind.Uuid =>
          if longs.length < Size then longs = new Array[Long](Size)
          if lows.length < Size then lows = new Array[Long](Size)
        case ColumnKind.Time =>
          throw new IllegalArgumentException(s"column '${field.name}': TIME is not supported")

    def append(chunk: ReusableChunk, sel: Array[Int], from: Int, rows: Int, at: Int): Unit =
      val numbers = numbersOf(chunk)
      if coded.isEmpty && numbers.isEmpty then chunk.materialize()
      validated = validated && (numbers match
        case Some(Dictionary.Ints(_, valid)) => valid
        case _ => chunk.decimalValidated)
      if !chunk.allPresent then
        if present.length < Size then present = new Array[Boolean](Size)
        copyBools(chunk.present, sel, from, rows, present, at)
        if allPresent && !allSet(present, at, at + rows) then
          java.util.Arrays.fill(present, 0, at, true)
          allPresent = false
      else if !allPresent then java.util.Arrays.fill(present, at, at + rows, true)
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Date =>
          numbers match
            case Some(Dictionary.Ints(values, _)) =>
              lookInts(values, chunk.codes, sel, from, rows, ints, at)
            case _ => copyInts(chunk.ints, sel, from, rows, ints, at)
        case ColumnKind.Utf8 =>
          if coded.isEmpty then copyRefs(chunk.strings, sel, from, rows, strings, at)
          else
            copyInts(chunk.codes, sel, from, rows, ints, at)
            // A null row's code is any number, so give it one that is in the dictionary.
            if !chunk.allPresent then clearAbsent(present, ints, at, at + rows)
        case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Decimal(_, _) =>
          numbers match
            case Some(Dictionary.Ints(values, _)) =>
              lookLongs(values, chunk.codes, sel, from, rows, longs, at)
            case _ => copyLongs(chunk.longs, sel, from, rows, longs, at)
        case ColumnKind.Float64 =>
          numbers match
            case Some(Dictionary.Doubles(values)) =>
              lookDoubles(values, chunk.codes, sel, from, rows, doubles, at)
            case _ => copyDoubles(chunk.doubles, sel, from, rows, doubles, at)
        case ColumnKind.Float32 => copyFloats(chunk.floats, sel, from, rows, floats, at)
        case ColumnKind.Bool => copyBools(chunk.bools, sel, from, rows, bools, at)
        case ColumnKind.Binary => copyRefs(chunk.binaries, sel, from, rows, binaries, at)
        case ColumnKind.Uuid =>
          copyLongs(chunk.msbs, sel, from, rows, longs, at)
          copyLongs(chunk.lssbs, sel, from, rows, lows, at)
        case ColumnKind.Time => ()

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
        case ColumnKind.Int32 => WideInput.ownedInts(name, cutInts(ints), bits, allPresent)
        case ColumnKind.Date => WideInput.ownedNullableDates(name, cutInts(ints), bits, allPresent)
        case ColumnKind.Utf8 =>
          coded match
            case Some(found @ Dictionary.Strings(entries)) =>
              if Utf8Codes.indexes(entries.size, rows) then
                WideInput.codedText(
                  name,
                  Utf8Codes(cutInts(ints), entries.all, found.textHashes),
                  Array.empty[String],
                  bits,
                  allPresent,
                )
              else
                val texts = textsAt(entries, ints, rows, bits)
                WideInput.ownedCodedStrings(name, texts, bits, None, allPresent)
            case _ =>
              val texts = if whole then strings else java.util.Arrays.copyOf(strings, rows)
              WideInput.ownedCodedStrings(name, texts, bits, None, allPresent)
        case ColumnKind.Int64 => WideInput.ownedLongs(name, cutLongs(longs), bits, allPresent)
        case ColumnKind.Timestamp =>
          WideInput.ownedNullableTimestamps(name, cutLongs(longs), bits, allPresent)
        case ColumnKind.Decimal(p, s) =>
          val values = cutLongs(longs)
          if validated then WideInput.trustedNullableDecimals(name, p, s, values, bits, allPresent)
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
        case ColumnKind.Time =>
          throw new IllegalArgumentException(s"column '$name': TIME is not supported")

    /** The reader of the last full batch is finished with it, or keeps its arrays. */
    def done(again: Boolean): Unit =
      if !again then
        ints = Array.emptyIntArray
        longs = Array.emptyLongArray
        lows = Array.emptyLongArray
        doubles = Array.emptyDoubleArray
        floats = Array.emptyFloatArray
        bools = Array.emptyBooleanArray
        strings = Array.empty[String]
        binaries = Array.empty[BinaryBytes]
        present = Array.emptyBooleanArray
      else if scribble then
        java.util.Arrays.fill(ints, Int.MinValue + 7)
        java.util.Arrays.fill(longs, Long.MinValue + 7L)
        java.util.Arrays.fill(lows, -7L)
        java.util.Arrays.fill(doubles, Double.NaN)
        java.util.Arrays.fill(floats, Float.NaN)
        java.util.Arrays.fill(present, false)
        var i = 0
        while i < strings.length do
          strings(i) = "scribbled"
          i += 1

  private def textsAt(
      entries: TextEntries,
      codes: Array[Int],
      rows: Int,
      has: Array[Boolean],
  ): Array[String] =
    val out = new Array[String](rows)
    var i = 0
    while i < rows do
      out(i) = if has(i) then entries(codes(i)) else ""
      i += 1
    out

  private def clearAbsent(has: Array[Boolean], codes: Array[Int], from: Int, until: Int): Unit =
    var i = from
    while i < until do
      if !has(i) then codes(i) = 0
      i += 1

  private def allSet(has: Array[Boolean], from: Int, until: Int): Boolean =
    var i = from
    while i < until && has(i) do i += 1
    i == until

  private def lookInts(
      values: Array[Long],
      codes: Array[Int],
      sel: Array[Int],
      first: Int,
      rows: Int,
      to: Array[Int],
      at: Int,
  ): Unit =
    var i = 0
    while i < rows do
      to(at + i) = values(codes(sel(first + i))).toInt
      i += 1

  private def lookLongs(
      values: Array[Long],
      codes: Array[Int],
      sel: Array[Int],
      first: Int,
      rows: Int,
      to: Array[Long],
      at: Int,
  ): Unit =
    var i = 0
    while i < rows do
      to(at + i) = values(codes(sel(first + i)))
      i += 1

  private def lookDoubles(
      values: Array[Double],
      codes: Array[Int],
      sel: Array[Int],
      first: Int,
      rows: Int,
      to: Array[Double],
      at: Int,
  ): Unit =
    var i = 0
    while i < rows do
      to(at + i) = values(codes(sel(first + i)))
      i += 1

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
