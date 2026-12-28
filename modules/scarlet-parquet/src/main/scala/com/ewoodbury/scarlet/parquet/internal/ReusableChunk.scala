package com.ewoodbury.scarlet.parquet.internal

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind}

/**
 * Reused chunk buffer for one column (up to `capacity` rows, typically 4096). Allocated once per
 * column per row group and reused across every chunk so decode and filter stay in L1/L2 cache.
 *
 * Presence is tracked by `allPresent`: `present` is allocated lazily only when a chunk actually
 * contains a null. Dictionary-encoded chunks can stay in `codesOnly` mode (only `codes` unpacked)
 * so predicates evaluate once per dictionary entry and rejected rows are never materialized.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.Null", "org.wartremover.warts.Equals"),
)
private[parquet] final class ReusableChunk(
    val field: ColumnField,
    val leaf: LeafSchema,
    val capacity: Int,
):
  var length: Int = 0
  var allPresent: Boolean = true
  var present: Array[Boolean] = Array.emptyBooleanArray
  var dictionary: Option[Dictionary] = None
  var codesOnly: Boolean = false
  var codes: Array[Int] = Array.emptyIntArray
  var decimalValidated: Boolean = false

  /**
   * PLAIN UTF-8 `LIKE` / `NOT LIKE` armed for this column. `likeRequested` asks the current
   * `decodeChunk` to match page bytes. `likeApply` is set only while that decode is inside one
   * PLAIN page. `likeMasked` means `likeMask` is the predicate result and strings exist only for
   * rows that passed.
   */
  var likeCount: Int = 0
  var likePatterns: Array[String] = Array.empty[String]
  var likeNegated: Array[Boolean] = Array.emptyBooleanArray
  var likeRequested: Boolean = false
  var likeApply: Boolean = false
  var likeMasked: Boolean = false
  var likeMask: Array[Boolean] = Array.emptyBooleanArray

  /** Nothing but the `LIKE` reads this column, so no `String` is made for a row that passes. */
  var likeOnly: Boolean = false

  /** Pattern `i` on the bytes of a value, when it can be matched there. */
  private var likeBytes: Array[Option[ByteLike]] = Array.empty[Option[ByteLike]]

  var ints: Array[Int] = Array.emptyIntArray
  var longs: Array[Long] = Array.emptyLongArray
  var doubles: Array[Double] = Array.emptyDoubleArray
  var floats: Array[Float] = Array.emptyFloatArray
  var bools: Array[Boolean] = Array.emptyBooleanArray
  var strings: Array[String] = Array.empty[String]
  var binaries: Array[BinaryBytes] = Array.empty[BinaryBytes]
  var msbs: Array[Long] = Array.emptyLongArray
  var lssbs: Array[Long] = Array.emptyLongArray

  def reset(len: Int): Unit =
    length = len
    allPresent = true
    dictionary = None
    codesOnly = false
    decimalValidated = false
    likeApply = false
    likeMasked = false

  /** Remembers `LIKE` / `NOT LIKE` literals. `negated(i)` is `NOT LIKE`. */
  def armUtf8Like(patterns: Array[String], negated: Array[Boolean]): Unit =
    val n = patterns.length
    likePatterns = patterns
    likeNegated = negated
    likeCount = n
    likeBytes = patterns.map(pattern =>
      Option.when(LikeMatch.asciiNoUnderscore(pattern))(new ByteLike(pattern)),
    )

  def ensureLikeMask(): Array[Boolean] =
    if likeMask.length < capacity then likeMask = new Array[Boolean](capacity)
    likeMask

  /**
   * Every armed pattern must pass. A null row never reaches this. `hits(i)` is where pattern `i`'s
   * first text was last found in this page: the page is searched once from end to end, and a value
   * that ends before the next hit cannot match. Only the bytes before `ready` are known yet, and
   * they hold the whole value. Without a hit there, the next one starts at the first index where
   * the text would pass `ready`, or later.
   */
  def likeKeep(
      bytes: Array[Byte],
      ready: Int,
      offset: Int,
      length: Int,
      hits: Array[Int],
  ): Boolean =
    var i = 0
    var pass = true
    while i < likeCount && pass do
      val hit = likeBytes(i) match
        case Some(like) =>
          like.first match
            case Some(text) =>
              // The pattern starts with `%`, so it matches from its first text on.
              val from = nextHit(bytes, ready, offset, text, hits, i)
              val end = offset + length
              from <= end - text.length && like.matches(bytes, from, end - from)
            case None => like.matches(bytes, offset, length)
        case None =>
          val text = new String(bytes, offset, length, StandardCharsets.UTF_8)
          LikeMatch.matches(text, likePatterns(i))
      pass = if likeNegated(i) then !hit else hit
      i += 1
    pass

  private def nextHit(
      bytes: Array[Byte],
      ready: Int,
      offset: Int,
      first: ByteSearch,
      hits: Array[Int],
      i: Int,
  ): Int =
    val known = hits(i)
    if known >= offset then known
    else
      val last = ready - first.length
      val found = if offset > last then -1 else first.indexOf(bytes, offset, last)
      val next =
        if found >= 0 then found
        else if ready == bytes.length then Int.MaxValue
        else math.max(last + 1, offset)
      hits(i) = next
      next

  def ensurePresent(): Array[Boolean] =
    if present.length < capacity then present = new Array[Boolean](capacity)
    present

  def ensureCodes(): Array[Int] =
    if codes.length < capacity then codes = new Array[Int](capacity)
    codes

  def ensureInts(): Array[Int] =
    if ints.length < capacity then ints = new Array[Int](capacity)
    ints

  def ensureLongs(): Array[Long] =
    if longs.length < capacity then longs = new Array[Long](capacity)
    longs

  def ensureDoubles(): Array[Double] =
    if doubles.length < capacity then doubles = new Array[Double](capacity)
    doubles

  def ensureFloats(): Array[Float] =
    if floats.length < capacity then floats = new Array[Float](capacity)
    floats

  def ensureBools(): Array[Boolean] =
    if bools.length < capacity then bools = new Array[Boolean](capacity)
    bools

  def ensureStrings(): Array[String] =
    if strings.length < capacity then strings = new Array[String](capacity)
    strings

  def ensureBinaries(): Array[BinaryBytes] =
    if binaries.length < capacity then binaries = new Array[BinaryBytes](capacity)
    binaries

  def ensureUuids(): Unit =
    if msbs.length < capacity then
      msbs = new Array[Long](capacity)
      lssbs = new Array[Long](capacity)

  /** Expands `codes` through `dictionary` into the typed value array when still `codesOnly`. */
  def materialize(): Unit =
    if codesOnly then
      dictionary.foreach { dict =>
        expandDictionary(dict, codes, 0, length, allPresent)
      }
      codesOnly = false

  /** [[materialize]] for a reader of rows `sel(0 until selCount)` only, all of them present. */
  def materializeAt(sel: Array[Int], selCount: Int): Unit =
    val from = codes
    (field.kind, dictionary) match
      case (ColumnKind.Int32 | ColumnKind.Date, Some(Dictionary.Ints(values, _))) =>
        val out = ensureInts()
        var i = 0
        while i < selCount do
          val row = sel(i)
          out(row) = values(from(row)).toInt
          i += 1
        codesOnly = false
      case (ColumnKind.Int64 | ColumnKind.Decimal(_, _), Some(Dictionary.Ints(values, valid))) =>
        val out = ensureLongs()
        decimalValidated = valid
        var i = 0
        while i < selCount do
          val row = sel(i)
          out(row) = values(from(row))
          i += 1
        codesOnly = false
      case (ColumnKind.Float64, Some(Dictionary.Doubles(values))) =>
        val out = ensureDoubles()
        var i = 0
        while i < selCount do
          val row = sel(i)
          out(row) = values(from(row))
          i += 1
        codesOnly = false
      case _ => materialize()

  private[parquet] def expandDictionary(
      dict: Dictionary,
      srcCodes: Array[Int],
      dstOffset: Int,
      count: Int,
      chunkAllPresent: Boolean,
  ): Unit =
    val pres = present
    (field.kind, dict) match
      case (ColumnKind.Int32 | ColumnKind.Date, Dictionary.Ints(values, _)) =>
        val out = ensureInts()
        if chunkAllPresent then pickInts(values, srcCodes, out, dstOffset, dstOffset + count)
        else pickPresentInts(values, srcCodes, out, dstOffset, dstOffset + count)
      case (ColumnKind.Int64 | ColumnKind.Decimal(_, _), Dictionary.Ints(values, valid)) =>
        if dstOffset == 0 then decimalValidated = valid
        else decimalValidated = decimalValidated && valid
        val out = ensureLongs()
        if chunkAllPresent then pickLongs(values, srcCodes, out, dstOffset, dstOffset + count)
        else pickPresentLongs(values, srcCodes, out, dstOffset, dstOffset + count)
      case (ColumnKind.Timestamp, Dictionary.Ints(values, _)) =>
        val out = ensureLongs()
        val millis = leaf.timestampMillis
        var i = 0
        while i < count do
          val at = dstOffset + i
          if chunkAllPresent || pres(at) then
            val raw = values(srcCodes(at))
            out(at) = if millis then scaleMillis(raw) else raw
          else out(at) = 0L
          i += 1
      case (ColumnKind.Float64, Dictionary.Doubles(values)) =>
        val out = ensureDoubles()
        var i = 0
        while i < count do
          val at = dstOffset + i
          if chunkAllPresent || pres(at) then out(at) = values(srcCodes(at))
          else out(at) = 0.0
          i += 1
      case (ColumnKind.Float32, Dictionary.Floats(values)) =>
        val out = ensureFloats()
        var i = 0
        while i < count do
          val at = dstOffset + i
          if chunkAllPresent || pres(at) then out(at) = values(srcCodes(at))
          else out(at) = 0.0f
          i += 1
      case (ColumnKind.Bool, Dictionary.Bools(values)) =>
        val out = ensureBools()
        var i = 0
        while i < count do
          val at = dstOffset + i
          if chunkAllPresent || pres(at) then out(at) = values(srcCodes(at))
          else out(at) = false
          i += 1
      case (ColumnKind.Utf8, Dictionary.Strings(entries)) =>
        val out = ensureStrings()
        var i = 0
        while i < count do
          val at = dstOffset + i
          if chunkAllPresent || pres(at) then out(at) = entries(srcCodes(at))
          else out(at) = ""
          i += 1
      case (ColumnKind.Utf8, Dictionary.Texts(values)) =>
        val out = ensureStrings()
        var i = 0
        while i < count do
          val at = dstOffset + i
          if chunkAllPresent || pres(at) then
            out(at) = new String(values(srcCodes(at)), StandardCharsets.UTF_8)
          else out(at) = ""
          i += 1
      case (ColumnKind.Binary, Dictionary.Texts(values)) =>
        val out = ensureBinaries()
        var i = 0
        while i < count do
          val at = dstOffset + i
          if chunkAllPresent || pres(at) then out(at) = BinaryBytes(values(srcCodes(at)))
          else out(at) = BinaryBytes.empty
          i += 1
      case (ColumnKind.Uuid, Dictionary.Uuids(dm, dl)) =>
        ensureUuids()
        var i = 0
        while i < count do
          val at = dstOffset + i
          if chunkAllPresent || pres(at) then
            val c = srcCodes(at)
            msbs(at) = dm(c)
            lssbs(at) = dl(c)
          else
            msbs(at) = 0L
            lssbs(at) = 0L
          i += 1
      case _ =>
        throw new IllegalArgumentException(
          s"column '${field.name}': unsupported dictionary kind for ${field.kind}",
        )

  // Short methods, so that each compiles early in a first run.
  private def pickInts(
      values: Array[Long],
      codes: Array[Int],
      out: Array[Int],
      from: Int,
      until: Int,
  ): Unit =
    var at = from
    while at < until do
      out(at) = values(codes(at)).toInt
      at += 1

  private def pickPresentInts(
      values: Array[Long],
      codes: Array[Int],
      out: Array[Int],
      from: Int,
      until: Int,
  ): Unit =
    var at = from
    while at < until do
      out(at) = if present(at) then values(codes(at)).toInt else 0
      at += 1

  private def pickLongs(
      values: Array[Long],
      codes: Array[Int],
      out: Array[Long],
      from: Int,
      until: Int,
  ): Unit =
    var at = from
    while at < until do
      out(at) = values(codes(at))
      at += 1

  private def pickPresentLongs(
      values: Array[Long],
      codes: Array[Int],
      out: Array[Long],
      from: Int,
      until: Int,
  ): Unit =
    var at = from
    while at < until do
      out(at) = if present(at) then values(codes(at)) else 0L
      at += 1

  private def scaleMillis(value: Long): Long =
    if value > Long.MaxValue / 1000L || value < Long.MinValue / 1000L then
      throw new IllegalArgumentException(
        s"column '${field.name}' is a TIMESTAMP of $value millis, whose x1000 leaves the micros range",
      )
    else value * 1000L

  /** Builds a WideColumn over the active `0 until length` slice (used only for fallback eval). */
  def toWideColumn: WideColumn =
    materialize()
    val n = length
    val bits =
      if allPresent then
        val b = new Array[Boolean](n)
        java.util.Arrays.fill(b, true)
        b
      else java.util.Arrays.copyOf(present, n)
    val input: WideInput = field.kind match
      case ColumnKind.Int32 =>
        WideInput.ownedInts(field.name, java.util.Arrays.copyOf(ints, n), bits, allPresent)
      case ColumnKind.Int64 =>
        WideInput.ownedLongs(field.name, java.util.Arrays.copyOf(longs, n), bits, allPresent)
      case ColumnKind.Float64 =>
        WideInput.ownedDoubles(field.name, java.util.Arrays.copyOf(doubles, n), bits, allPresent)
      case ColumnKind.Float32 =>
        WideInput.ownedFloats(field.name, java.util.Arrays.copyOf(floats, n), bits, allPresent)
      case ColumnKind.Bool =>
        WideInput.ownedBools(field.name, java.util.Arrays.copyOf(bools, n), bits, allPresent)
      case ColumnKind.Utf8 =>
        WideInput.ownedCodedStrings(
          field.name,
          java.util.Arrays.copyOf(strings, n),
          bits,
          None,
          allPresent,
        )
      case ColumnKind.Decimal(p, s) =>
        val vals = java.util.Arrays.copyOf(longs, n)
        if decimalValidated then
          WideInput.trustedNullableDecimals(field.name, p, s, vals, bits, allPresent)
        else WideInput.ownedDecimals(field.name, p, s, vals, bits, allPresent)
      case ColumnKind.Date =>
        WideInput.ownedNullableDates(
          field.name,
          java.util.Arrays.copyOf(ints, n),
          bits,
          allPresent,
        )
      case ColumnKind.Timestamp =>
        WideInput.ownedNullableTimestamps(
          field.name,
          java.util.Arrays.copyOf(longs, n),
          bits,
          allPresent,
        )
      case ColumnKind.Binary =>
        WideInput.ownedNullableBinaries(
          field.name,
          java.util.Arrays.copyOf(binaries, n),
          bits,
          allPresent,
        )
      case ColumnKind.Uuid =>
        WideInput.ownedNullableUuids(
          field.name,
          java.util.Arrays.copyOf(msbs, n),
          java.util.Arrays.copyOf(lssbs, n),
          bits,
          allPresent,
        )
      case ColumnKind.Time =>
        throw new IllegalArgumentException(s"column '${field.name}': TIME is not supported")
    input.toColumn

  /** Appends `sel(0 until selCount)` from this chunk into `target`. */
  def appendSelectedTo(target: ColumnBuffer, sel: Array[Int], selCount: Int): Unit =
    if selCount > 0 then
      if codesOnly then
        dictionary match
          case Some(dict) => appendCodesSelected(target, dict, sel, selCount)
          case None => ()
      else appendValuesSelected(target, sel, selCount)

  private def appendCodesSelected(
      target: ColumnBuffer,
      dict: Dictionary,
      sel: Array[Int],
      selCount: Int,
  ): Unit =
    val srcCodes = codes
    val all = allPresent
    val pres = present
    (dict, target) match
      case (Dictionary.Ints(values, _), typed: IntValueBuffer) =>
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(values(srcCodes(r)).toInt) else typed.addAbsent()
          i += 1
      case (Dictionary.Ints(values, valid), typed: DecimalBuffer) =>
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then
            val v = values(srcCodes(r))
            if valid then typed.addValidated(v) else typed.add(v)
          else typed.addAbsent()
          i += 1
      case (Dictionary.Ints(values, _), typed: LongValueBuffer) =>
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(values(srcCodes(r))) else typed.addAbsent()
          i += 1
      case (Dictionary.Doubles(values), typed: Float64Buffer) =>
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(values(srcCodes(r))) else typed.addAbsent()
          i += 1
      case (Dictionary.Floats(values), typed: Float32Buffer) =>
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(values(srcCodes(r))) else typed.addAbsent()
          i += 1
      case (Dictionary.Bools(values), typed: BoolBuffer) =>
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(values(srcCodes(r))) else typed.addAbsent()
          i += 1
      case (Dictionary.Strings(entries), typed: Utf8Buffer) =>
        val values = entries.all
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.addFromDictionary(values, srcCodes(r))
          else typed.addAbsent()
          i += 1
      case (Dictionary.Texts(values), typed: BinaryBuffer) =>
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(BinaryBytes(values(srcCodes(r))))
          else typed.addAbsent()
          i += 1
      case (Dictionary.Texts(values), typed: Utf8Buffer) =>
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(new String(values(srcCodes(r)), StandardCharsets.UTF_8))
          else typed.addAbsent()
          i += 1
      case (Dictionary.Uuids(dm, dl), typed: UuidBuffer) =>
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then
            val c = srcCodes(r)
            typed.add(dm(c), dl(c))
          else typed.addAbsent()
          i += 1
      case _ =>
        materialize()
        appendValuesSelected(target, sel, selCount)

  private def appendValuesSelected(
      target: ColumnBuffer,
      sel: Array[Int],
      selCount: Int,
  ): Unit =
    val all = allPresent
    val pres = present
    target match
      case typed: IntValueBuffer =>
        val src = ints
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(src(r)) else typed.addAbsent()
          i += 1
      case typed: DecimalBuffer =>
        val src = longs
        val valid = decimalValidated
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then if valid then typed.addValidated(src(r)) else typed.add(src(r))
          else typed.addAbsent()
          i += 1
      case typed: TimestampBuffer =>
        // Values in `longs` are already scaled to micros during chunk decode.
        val src = longs
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.addMicros(src(r)) else typed.addAbsent()
          i += 1
      case typed: LongValueBuffer =>
        val src = longs
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(src(r)) else typed.addAbsent()
          i += 1
      case typed: Float64Buffer =>
        val src = doubles
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(src(r)) else typed.addAbsent()
          i += 1
      case typed: Float32Buffer =>
        val src = floats
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(src(r)) else typed.addAbsent()
          i += 1
      case typed: BoolBuffer =>
        val src = bools
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(src(r)) else typed.addAbsent()
          i += 1
      case typed: Utf8Buffer =>
        val src = strings
        dictionary match
          case Some(Dictionary.Strings(entries)) if codes.length >= length =>
            val dictVals = entries.all
            val srcCodes = codes
            var i = 0
            while i < selCount do
              val r = sel(i)
              if all || pres(r) then typed.addFromDictionary(dictVals, srcCodes(r))
              else typed.addAbsent()
              i += 1
          case _ =>
            var i = 0
            while i < selCount do
              val r = sel(i)
              if all || pres(r) then typed.add(src(r)) else typed.addAbsent()
              i += 1
      case typed: BinaryBuffer =>
        val src = binaries
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(src(r)) else typed.addAbsent()
          i += 1
      case typed: UuidBuffer =>
        val sm = msbs
        val sl = lssbs
        var i = 0
        while i < selCount do
          val r = sel(i)
          if all || pres(r) then typed.add(sm(r), sl(r)) else typed.addAbsent()
          i += 1

  /** The strings of the selected rows. No other entry of the dictionary is read. */
  private def textsAt(
      entries: TextEntries,
      sel: Array[Int],
      selCount: Int,
      has: Array[Boolean],
  ): Array[String] =
    val out = new Array[String](selCount)
    var i = 0
    while i < selCount do
      out(i) = if has(i) then entries(codes(sel(i))) else ""
      i += 1
    out

  /**
   * Builds a `selCount`-row [[WideInput]] for `sel(0 until selCount)` without materializing a full
   * row-group [[ColumnBuffer]]. Keeps dictionary codes on small-dictionary UTF-8 chunks so
   * [[WideBatch]] skips string expansion and per-row hashing.
   */
  def toSelectedWideInput(sel: Array[Int], selCount: Int): WideInput =
    val dense = selCount == length
    val srcPres = present
    var keptAll = allPresent
    val bits: Array[Boolean] =
      if allPresent then ReusableChunk.allTrue(selCount)
      else if dense then java.util.Arrays.copyOf(srcPres, selCount)
      else
        val b = new Array[Boolean](selCount)
        var all = true
        var i = 0
        while i < selCount do
          val p = srcPres(sel(i))
          b(i) = p
          if !p then all = false
          i += 1
        keptAll = all
        b

    // Fast path for dictionary-encoded UTF-8: keep codes without expanding to String[].
    if field.kind == ColumnKind.Utf8 then
      dictionary match
        case Some(found @ Dictionary.Strings(entries))
            if codes.length >= length && Utf8Codes.indexes(entries.size, selCount) =>
          val outCodes =
            if dense then java.util.Arrays.copyOf(codes, selCount)
            else if allPresent then compactInts(codes, sel, selCount)
            else compactCodes(codes, srcPres, sel, selCount)
          return WideInput.codedText(
            field.name,
            Utf8Codes(outCodes, entries.all, found.textHashes),
            Array.empty[String],
            bits,
            keptAll,
          )
        case Some(Dictionary.Strings(entries)) if codesOnly =>
          val vals = textsAt(entries, sel, selCount, bits)
          return WideInput.ownedCodedStrings(field.name, vals, bits, None, keptAll)
        case _ => ()

    // Materialize if still codesOnly (for dense chunks or non-fast-path kinds).
    if codesOnly then materialize()

    field.kind match
      case ColumnKind.Int32 =>
        val vals =
          if dense then java.util.Arrays.copyOf(ints, selCount)
          else compactInts(ints, sel, selCount)
        WideInput.ownedInts(field.name, vals, bits, keptAll)
      case ColumnKind.Int64 =>
        val vals =
          if dense then java.util.Arrays.copyOf(longs, selCount)
          else compactLongs(longs, sel, selCount)
        WideInput.ownedLongs(field.name, vals, bits, keptAll)
      case ColumnKind.Float64 =>
        val vals =
          if dense then java.util.Arrays.copyOf(doubles, selCount)
          else compactDoubles(doubles, sel, selCount)
        WideInput.ownedDoubles(field.name, vals, bits, keptAll)
      case ColumnKind.Float32 =>
        val vals =
          if dense then java.util.Arrays.copyOf(floats, selCount)
          else compactFloats(floats, sel, selCount)
        WideInput.ownedFloats(field.name, vals, bits, keptAll)
      case ColumnKind.Bool =>
        val vals =
          if dense then java.util.Arrays.copyOf(bools, selCount)
          else compactBools(bools, sel, selCount)
        WideInput.ownedBools(field.name, vals, bits, keptAll)
      case ColumnKind.Utf8 =>
        val vals =
          if dense then java.util.Arrays.copyOf(strings, selCount)
          else compactStrings(strings, sel, selCount)
        WideInput.ownedCodedStrings(field.name, vals, bits, None, keptAll)
      case ColumnKind.Decimal(p, s) =>
        val vals =
          if dense then java.util.Arrays.copyOf(longs, selCount)
          else compactLongs(longs, sel, selCount)
        if decimalValidated then
          WideInput.trustedNullableDecimals(field.name, p, s, vals, bits, keptAll)
        else WideInput.ownedDecimals(field.name, p, s, vals, bits, keptAll)
      case ColumnKind.Date =>
        val vals =
          if dense then java.util.Arrays.copyOf(ints, selCount)
          else compactInts(ints, sel, selCount)
        WideInput.ownedNullableDates(field.name, vals, bits, keptAll)
      case ColumnKind.Timestamp =>
        val vals =
          if dense then java.util.Arrays.copyOf(longs, selCount)
          else compactLongs(longs, sel, selCount)
        WideInput.ownedNullableTimestamps(field.name, vals, bits, keptAll)
      case ColumnKind.Binary =>
        val vals =
          if dense then java.util.Arrays.copyOf(binaries, selCount)
          else compactBinaries(binaries, sel, selCount)
        WideInput.ownedNullableBinaries(field.name, vals, bits, keptAll)
      case ColumnKind.Uuid =>
        val outMsbs =
          if dense then java.util.Arrays.copyOf(msbs, selCount)
          else compactLongs(msbs, sel, selCount)
        val outLssbs =
          if dense then java.util.Arrays.copyOf(lssbs, selCount)
          else compactLongs(lssbs, sel, selCount)
        WideInput.ownedNullableUuids(field.name, outMsbs, outLssbs, bits, keptAll)
      case ColumnKind.Time =>
        throw new IllegalArgumentException(s"column '${field.name}': TIME is not supported")

  private def compactInts(src: Array[Int], sel: Array[Int], n: Int): Array[Int] =
    val out = new Array[Int](n)
    var i = 0
    while i < n do
      out(i) = src(sel(i))
      i += 1
    out

  private def compactCodes(
      src: Array[Int],
      live: Array[Boolean],
      sel: Array[Int],
      n: Int,
  ): Array[Int] =
    val out = new Array[Int](n)
    var i = 0
    while i < n do
      val r = sel(i)
      if live(r) then out(i) = src(r)
      i += 1
    out

  private def compactLongs(src: Array[Long], sel: Array[Int], n: Int): Array[Long] =
    val out = new Array[Long](n)
    var i = 0
    while i < n do
      out(i) = src(sel(i))
      i += 1
    out

  private def compactDoubles(src: Array[Double], sel: Array[Int], n: Int): Array[Double] =
    val out = new Array[Double](n)
    var i = 0
    while i < n do
      out(i) = src(sel(i))
      i += 1
    out

  private def compactFloats(src: Array[Float], sel: Array[Int], n: Int): Array[Float] =
    val out = new Array[Float](n)
    var i = 0
    while i < n do
      out(i) = src(sel(i))
      i += 1
    out

  private def compactBools(src: Array[Boolean], sel: Array[Int], n: Int): Array[Boolean] =
    val out = new Array[Boolean](n)
    var i = 0
    while i < n do
      out(i) = src(sel(i))
      i += 1
    out

  private def compactStrings(src: Array[String], sel: Array[Int], n: Int): Array[String] =
    val out = new Array[String](n)
    var i = 0
    while i < n do
      val s = src(sel(i))
      out(i) = if s == null then "" else s
      i += 1
    out

  private def compactBinaries(
      src: Array[BinaryBytes],
      sel: Array[Int],
      n: Int,
  ): Array[BinaryBytes] =
    val out = new Array[BinaryBytes](n)
    var i = 0
    while i < n do
      val b = src(sel(i))
      out(i) = if b == null then BinaryBytes.empty else b
      i += 1
    out
end ReusableChunk

private[parquet] object ReusableChunk:
  private val AllTrue: Array[Boolean] = Array.fill(ParquetChunkDecode.ChunkSize)(true)

  /** At least `n` set flags. Shared and never written. */
  def allTrue(n: Int): Array[Boolean] =
    if n <= AllTrue.length then AllTrue else Array.fill(n)(true)
