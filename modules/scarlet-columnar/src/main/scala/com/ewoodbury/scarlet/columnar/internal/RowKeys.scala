package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.{SortKey, TextBytes, Texts}

/**
 * The keys of some rows, each turned once into unsigned numbers that compare as the keys do. The
 * kind of a key, its direction, and where its nulls go are all in the numbers, so nothing asks for
 * them again for each row or each comparison.
 *
 * A key is one field, or two when 64 bits are not enough. A field holds the distance from its
 * smallest value, so it takes only as many bits as the values are apart. [[order]] puts the first
 * bits of all fields together with the row number into one long and sorts those. Rows that still
 * tie are ordered by the bits that follow. A long text or binary has its first bytes in the field,
 * and is read again only to break a tie.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[columnar] final class RowKeys private (fields: Array[RowKeys.Field], val rows: Int):
  import RowKeys.*

  /** Whether [[rank]] alone tells all rows apart that differ. */
  val single: Boolean =
    fields.length == 0 || (fields.length == 1 && (fields(0).rest eq null))

  /** A number that is lower for a row that comes first. Rows with the same number may differ. */
  def rank(row: Int): Long =
    if fields.length == 0 then 0L else fields(0).words(row) ^ Long.MinValue

  /** Below zero when row `left` comes before row `right`, and zero when their keys are equal. */
  def compare(left: Int, right: Int): Int = compareFrom(0, left, right)

  private def compareFrom(first: Int, left: Int, right: Int): Int =
    var at = first
    var found = 0
    while at < fields.length && found == 0 do
      val field = fields(at)
      found = java.lang.Long.compareUnsigned(field.words(left), field.words(right))
      if found == 0 && (field.rest ne null) then found = field.rest.compare(left, right)
      at += 1
    found

  /** All rows in order. Rows with equal keys keep the order they have. */
  def order(parallelism: Int): Array[Int] = first(rows, parallelism)

  /** The first `count` rows of [[order]]. */
  def first(count: Int, parallelism: Int): Array[Int] =
    val wanted = math.min(count, rows)
    if wanted <= 0 then Array.emptyIntArray
    else if rows == 1 || fields.length == 0 then Array.range(0, wanted)
    else
      val rowBits = bitsOf(rows - 1L)
      val workers = if rows < ParallelRows then 1 else math.max(parallelism, 1)
      val codes = new Array[Long](rows)
      val parts = split(rows, workers)
      val next = MorselScheduler
        .mapSteps(parts, workers) { (_, part) =>
          pack(codes, null, part._1, part._2, 0, 0, 63 - rowBits, rowBits)
        }
        .foldLeft(0)(math.max)
      val kept = if wanted < rows then below(codes, wanted, rowBits) else codes
      val sorted = sortCodes(kept, 63 - rowBits, rowBits, workers)
      val until = runEnd(sorted, wanted - 1, rowBits)
      val out = new Array[Int](until)
      val mask = (1L << rowBits) - 1L
      val steps = split(until, if workers == 1 then 1 else workers * 4).map { (from, to) =>
        (
          runStart(sorted, from, rowBits),
          if to == until then until else runStart(sorted, to, rowBits),
        )
      }
      val _ = MorselScheduler.mapSteps(steps, workers) { (_, step) =>
        var at = step._1
        while at < step._2 do
          out(at) = (sorted(at) & mask).toInt
          at += 1
        if next < last then ties(out, sorted, 0, step._1, step._2, rowBits, next)
      }
      if until == wanted then out else Arrays.copyOf(out, wanted)

  /** A place in the fields is the field times 65, and how many of its bits are used. */
  private val last = fields.length * Place

  /**
   * Puts as many of the next bits of each row as fit in `room` into `codes`, and the number of the
   * row below them. The rows are `source(from)` until `source(until)`, or `from` until `until`
   * without a source. Gives the place of the bits that follow.
   */
  private def pack(
      codes: Array[Long],
      source: Array[Int],
      from: Int,
      until: Int,
      base: Int,
      place: Int,
      room: Int,
      rowBits: Int,
  ): Int =
    var field = place / Place
    var used = place % Place
    var left = room
    var stopped = false
    while left > 0 && field < fields.length && !stopped do
      val now = fields(field)
      val open = now.bits - used
      if open > 0 then
        val take = math.min(open, left)
        append(codes, source, from, until, base, now.words, open - take, take)
        left -= take
        used += take
      if used == now.bits then
        if now.rest ne null then stopped = true
        else
          field += 1
          used = 0
    var at = from
    while at < until do
      codes(at - base) = (codes(at - base) << rowBits) | (at - base)
      at += 1
    field * Place + used

  /** Adds `take` bits of each word, above its lowest `drop`, below the bits of its code. */
  private def append(
      codes: Array[Long],
      source: Array[Int],
      from: Int,
      until: Int,
      base: Int,
      words: Array[Long],
      drop: Int,
      take: Int,
  ): Unit =
    val mask = (1L << take) - 1L
    var at = from
    if source eq null then
      while at < until do
        codes(at) = (codes(at) << take) | ((words(at) >>> drop) & mask)
        at += 1
    else
      while at < until do
        codes(at - base) = (codes(at - base) << take) | ((words(source(at)) >>> drop) & mask)
        at += 1

  /** Orders the rows from `from` until `until` whose sorted codes are equal but for the row. */
  private def ties(
      out: Array[Int],
      sorted: Array[Long],
      base: Int,
      from: Int,
      until: Int,
      rowBits: Int,
      place: Int,
  ): Unit =
    var start = from
    while start < until do
      val key = sorted(start - base) >>> rowBits
      var end = start + 1
      while end < until && (sorted(end - base) >>> rowBits) == key do end += 1
      if end - start > 1 then settle(out, start, end, place)
      start = end

  /** Orders rows that agree on everything before `place`. They come in input order. */
  private def settle(out: Array[Int], from: Int, until: Int, place: Int): Unit =
    val field = place / Place
    val rowBits = bitsOf(until - from - 1L)
    if until - from <= FewRows then insertion(out, from, until, field)
    else if place % Place == fields(field).bits then merging(out, from, until, field)
    else
      val codes = new Array[Long](until - from)
      val next = pack(codes, out, from, until, from, place, 63 - rowBits, rowBits)
      Arrays.sort(codes)
      val before = Arrays.copyOfRange(out, from, until)
      val mask = (1L << rowBits) - 1L
      var at = from
      while at < until do
        out(at) = before((codes(at - from) & mask).toInt)
        at += 1
      if next < last then ties(out, codes, from, from, until, rowBits, next)

  private def insertion(out: Array[Int], from: Int, until: Int, field: Int): Unit =
    var at = from + 1
    while at < until do
      val row = out(at)
      var to = at
      while to > from && compareFrom(field, out(to - 1), row) > 0 do
        out(to) = out(to - 1)
        to -= 1
      out(to) = row
      at += 1

  private def merging(out: Array[Int], from: Int, until: Int, field: Int): Unit =
    val length = until - from
    var at = from
    while at < until do
      insertion(out, at, math.min(at + FewRows, until), field)
      at += FewRows
    var source = Arrays.copyOfRange(out, from, until)
    var target = new Array[Int](length)
    var width = FewRows
    while width < length do
      var start = 0
      while start < length do
        val mid = math.min(start + width, length)
        val end = math.min(mid + width, length)
        // Two halves that are in order already need no comparison of each row.
        if mid == end || compareFrom(field, source(mid - 1), source(mid)) <= 0 then
          System.arraycopy(source, start, target, start, end - start)
        else
          var left = start
          var right = mid
          var to = start
          while to < end do
            if right == end ||
              (left < mid && compareFrom(field, source(left), source(right)) <= 0)
            then
              target(to) = source(left)
              left += 1
            else
              target(to) = source(right)
              right += 1
            to += 1
        start = end
      val swap = source
      source = target
      target = swap
      width += width
    System.arraycopy(source, 0, out, from, length)

@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[columnar] object RowKeys:

  /** Unsigned numbers, the bits that the largest one has, and what breaks a tie, or null. */
  private final class Field(val words: Array[Long], val bits: Int, val rest: Rest)

  /** Compares what a field has no room for, in the direction of the key. */
  private abstract class Rest:
    def compare(left: Int, right: Int): Int

  private inline val Place = 65

  /** So few rows are ordered by comparing them. */
  private inline val FewRows = 12

  private inline val ParallelRows = 1 << 16

  /**
   * Bits that one pass of the radix sort takes, and the passes at which a plain sort is faster.
   */
  private inline val Digit = 11
  private inline val MostPasses = 4

  /** A dictionary with at most one entry for so many rows is ranked once, as a whole. */
  private inline val RowsPerEntry = 4

  /** The most bytes for each row that the keys and [[RowKeys.order]] hold at once. */
  def bytesPerRow(kinds: Iterator[LogicalType]): Long =
    // Two arrays of codes and the order, then the words, flags and references of each key.
    20L + kinds.map {
      case LogicalType.Utf8Dict | LogicalType.Uuid | LogicalType.Decimal(_, _) => 17L
      case LogicalType.Binary => 21L
      case _ => 9L
    }.sum

  def of(batches: IndexedSeq[ColumnBatch], keys: Vector[SortKey], parallelism: Int): RowKeys =
    of(batches, keys, parallelism, Int.MaxValue)

  /**
   * The keys of `batches`. `limit` is how many rows a top-n keeps. Below the row count, a text key
   * keeps its first bytes and is not ranked as a whole dictionary.
   */
  def of(
      batches: IndexedSeq[ColumnBatch],
      keys: Vector[SortKey],
      parallelism: Int,
      limit: Int,
  ): RowKeys =
    val starts = batches.iterator.map(_.length).scanLeft(0)(Math.addExact(_, _)).toArray
    val rows = starts(batches.length)
    val fields = keys.iterator.flatMap { key =>
      new Reader(
        batches.map(WideOrderColumns.columnAt(_, key.ordinal)).toArray,
        starts,
        key,
        parallelism,
        limit,
      ).fields
    }.toArray
    new RowKeys(fields, rows)

  private def bitsOf(most: Long): Int = 64 - java.lang.Long.numberOfLeadingZeros(most)

  /** `rows` in `parts` ranges that follow each other. */
  private def split(rows: Int, parts: Int): Vector[(Int, Int)] =
    Vector.tabulate(math.max(parts, 1)) { at =>
      ((rows.toLong * at / parts).toInt, (rows.toLong * (at + 1) / parts).toInt)
    }

  private def runStart(sorted: Array[Long], at: Int, rowBits: Int): Int =
    var start = at
    while start > 0 && start < sorted.length &&
      (sorted(start - 1) >>> rowBits) == (sorted(start) >>> rowBits)
    do start -= 1
    start

  private def runEnd(sorted: Array[Long], at: Int, rowBits: Int): Int =
    var end = at + 1
    while end < sorted.length && (sorted(end) >>> rowBits) == (sorted(at) >>> rowBits) do end += 1
    end

  /**
   * The codes that can be among the lowest `count`, with all that tie with the last. A sample says
   * where to cut. When it cuts too low, or too few go, these are all codes.
   */
  private def below(codes: Array[Long], count: Int, rowBits: Int): Array[Long] =
    val sample = math.min(4096, codes.length)
    val picked = new Array[Long](sample)
    var at = 0
    while at < sample do
      picked(at) = codes((codes.length.toLong * at / sample).toInt)
      at += 1
    Arrays.sort(picked)
    val share = count.toDouble / codes.length
    val cut = (share * sample + 4.0 * math.sqrt(share * sample) + 8.0).toInt
    if cut >= sample * 3 / 4 then codes
    else
      val bar = picked(cut) | ((1L << rowBits) - 1L)
      var kept = 0
      at = 0
      while at < codes.length do
        if codes(at) <= bar then kept += 1
        at += 1
      if kept < count then codes
      else
        val out = new Array[Long](kept)
        var to = 0
        at = 0
        while at < codes.length do
          if codes(at) <= bar then
            out(to) = codes(at)
            to += 1
          at += 1
        out

  /** Sorts codes of `keyBits` bits above a row number that rises. May use and give `codes`. */
  private def sortCodes(
      codes: Array[Long],
      keyBits: Int,
      rowBits: Int,
      workers: Int,
  ): Array[Long] =
    val out = new Array[Long](codes.length)
    val parts = split(codes.length, if codes.length < ParallelRows then 1 else workers)
    val _ = MorselScheduler.mapSteps(parts, workers) { (_, part) =>
      sortRange(codes, out, part._1, part._2, keyBits, rowBits)
    }
    if parts.sizeIs == 1 then codes
    else
      // Each worker takes the codes between two bars from every part.
      val each = workers * 16
      val picked = parts.iterator.flatMap { (from, to) =>
        Iterator.tabulate(each)(at => codes(from + ((to - from).toLong * at / each).toInt))
      }.toArray
      Arrays.sort(picked)
      val cuts = Array.tabulate(workers + 1) { at =>
        parts.map { (from, to) =>
          if at == 0 then from
          else if at == workers then to
          else
            val found = Arrays.binarySearch(codes, from, to, picked(at * parts.length * 16))
            if found >= 0 then found else -found - 1
        }
      }
      val _ = MorselScheduler.mapSteps(Vector.range(0, workers), workers) { (_, at) =>
        val froms = cuts(at)
        val start = froms.iterator.zip(parts.iterator).map((cut, part) => cut - part._1).sum
        var to = start
        froms.iterator.zip(cuts(at + 1).iterator).foreach { (from, until) =>
          System.arraycopy(codes, from, out, to, until - from)
          to += until - from
        }
        // These are a few sorted runs, which the sort finds and merges.
        Arrays.sort(out, start, to)
      }
      out

  private def sortRange(
      codes: Array[Long],
      spare: Array[Long],
      from: Int,
      until: Int,
      keyBits: Int,
      rowBits: Int,
  ): Unit =
    var most = 0L
    var at = from
    while at < until do
      most |= codes(at)
      at += 1
    val passes = (math.min(bitsOf(most >>> rowBits), keyBits) + Digit - 1) / Digit
    if until - from < 1024 || passes > MostPasses then Arrays.sort(codes, from, until)
    else
      var source = codes
      var target = spare
      var pass = 0
      while pass < passes do
        radix(source, target, from, until, rowBits + pass * Digit)
        val swap = source
        source = target
        target = swap
        pass += 1
      if source ne codes then System.arraycopy(source, from, codes, from, until - from)

  private def radix(
      source: Array[Long],
      target: Array[Long],
      from: Int,
      until: Int,
      shift: Int,
  ): Unit =
    val mask = (1 << Digit) - 1
    val places = new Array[Int](1 << Digit)
    var at = from
    while at < until do
      places((source(at) >>> shift).toInt & mask) += 1
      at += 1
    var start = from
    var digit = 0
    while digit < places.length do
      val count = places(digit)
      places(digit) = start
      start += count
      digit += 1
    at = from
    while at < until do
      val code = source(at)
      val digit = (code >>> shift).toInt & mask
      target(places(digit)) = code
      places(digit) += 1
      at += 1

  /** Reads one key of all batches into its fields. */
  private final class Reader(
      columns: Array[Column],
      starts: Array[Int],
      key: SortKey,
      parallelism: Int,
      limit: Int,
  ):
    private val rows = starts(columns.length)
    private val workers = if rows < ParallelRows then 1 else math.max(parallelism, 1)
    // Empty when no row is missing its key.
    private val present: Array[Boolean] =
      if columns.forall(column => Validity.livePresent(column.validity, column.length)) then
        Array.emptyBooleanArray
      else
        val flags = new Array[Boolean](rows)
        each { (column, from) =>
          val words = column.validity.words
          var row = 0
          while row < column.length do
            flags(from + row) = Validity.isSet(words, row)
            row += 1
        }
        flags

    def fields: Vector[Field] =
      columns.headOption.fold(Vector.empty) {
        case _: DictUtf8Column => texts
        case _: BinaryColumn => binaries
        case _: UuidColumn => pairs
        case _: DecimalColumn if Decimal128.anyWide(columns) => pairs
        case _ => scaled(numbers, null)
      }

    private def each(use: (Column, Int) => Unit): Unit =
      val _ = MorselScheduler.mapSteps(Vector.range(0, columns.length), workers) { (_, at) =>
        use(columns(at), starts(at))
      }

    private def refuse(column: Column): Nothing =
      throw new IllegalArgumentException(s"sort column ${key.ordinal} is ${column.logicalType}")

    private def has(row: Int): Boolean = present.length == 0 || present(row)

    /** The values as longs in their own order. A missing value is any number. */
    private def numbers: Array[Long] =
      val out = new Array[Long](rows)
      each { (column, from) =>
        column match
          case ints: Int32Column => widen(ints.values, out, from, ints.length)
          case dates: DateColumn => widen(dates.values, out, from, dates.length)
          case longs: Int64Column => System.arraycopy(longs.values, 0, out, from, longs.length)
          case stamps: TimestampColumn =>
            System.arraycopy(stamps.values, 0, out, from, stamps.length)
          case times: TimeColumn => System.arraycopy(times.values, 0, out, from, times.length)
          case decimals: DecimalColumn if sameScale(decimals) =>
            System.arraycopy(decimals.lows, 0, out, from, decimals.length)
          case doubles: Float64Column =>
            val values = doubles.values
            var row = 0
            while row < doubles.length do
              out(from + row) = ofDouble(values(row))
              row += 1
          case other => refuse(other)
      }
      out

    private def sameScale(column: DecimalColumn): Boolean =
      columns.headOption.exists {
        case first: DecimalColumn => first.scale == column.scale
        case _ => false
      }

    private def widen(values: Array[Int], out: Array[Long], from: Int, count: Int): Unit =
      var row = 0
      while row < count do
        out(from + row) = values(row).toLong
        row += 1

    /** A value of two unsigned words. */
    private def pairs: Vector[Field] =
      val highs = new Array[Long](rows)
      val lows = new Array[Long](rows)
      each { (column, from) =>
        column match
          case uuids: UuidColumn =>
            var row = 0
            while row < uuids.length do
              highs(from + row) = uuids.msbs(row) ^ Long.MinValue
              lows(from + row) = uuids.lssbs(row) ^ Long.MinValue
              row += 1
          case decimals: DecimalColumn if sameScale(decimals) =>
            var row = 0
            while row < decimals.length do
              highs(from + row) = decimals.highAt(row)
              lows(from + row) = decimals.lows(row) ^ Long.MinValue
              row += 1
          case other => refuse(other)
      }
      scaled(highs, null) ++ scaled(lows, null)

    /**
     * Turns `raw` into distances from the value that comes first, and gives a missing value the
     * number before or after all others. Uses `raw` itself.
     */
    private def scaled(raw: Array[Long], rest: Rest): Vector[Field] =
      val gaps = present.length > 0
      var low = Long.MaxValue
      var high = Long.MinValue
      var any = false
      var row = 0
      while row < rows do
        if !gaps || present(row) then
          val value = raw(row)
          low = math.min(low, value)
          high = math.max(high, value)
          any = true
        row += 1
      if !any then Vector.empty
      else
        val range = high - low
        // With nulls and values 2^64 - 1 apart no number is left for the nulls.
        val apart = gaps && range == -1L
        val first = if gaps && !apart && key.nullsFirst then 1L else 0L
        val missing = if gaps && !apart && !key.nullsFirst then range + 1L else 0L
        row = 0
        while row < rows do
          raw(row) =
            if gaps && !present(row) then missing
            else if key.descending then high - raw(row) + first
            else raw(row) - low + first
          row += 1
        val field = new Field(raw, bitsOf(if gaps && !apart then range + 1L else range), rest)
        if apart then Vector(new Field(marks, 1, null), field)
        else if field.bits == 0 && (rest eq null) then Vector.empty
        else Vector(field)

    /** One for the rows that come after those with the other kind of value, null or not. */
    private def marks: Array[Long] =
      val out = new Array[Long](rows)
      var row = 0
      while row < rows do
        if present(row) == key.nullsFirst then out(row) = 1L
        row += 1
      out

    private def texts: Vector[Field] =
      val read = columns.map {
        case column: DictUtf8Column => column
        case other => refuse(other)
      }
      val seen = new java.util.IdentityHashMap[Texts, Texts]
      val dictionaries = read.map(_.texts).filter(texts => seen.put(texts, texts) eq null)
      val entries = dictionaries.iterator.map(_.length.toLong).sum
      // A top-n drops most rows from the first bytes, so it does not sort the dictionary.
      if limit >= rows && entries * RowsPerEntry <= rows then ranked(read, dictionaries)
      else if read.length == 1 then prefixed(read(0).texts, read(0).codes)
      else
        val all = pick(read.map(_.texts), starts, (at, row) => read(at).codes(row))
        prefixed(all, Array.range(0, rows))

    /** Each row has the rank of its text among all entries of the dictionaries. */
    private def ranked(
        read: Array[DictUtf8Column],
        dictionaries: Array[Texts],
    ): Vector[Field] =
      val froms = dictionaries.scanLeft(0)(_ + _.length)
      val entries = froms(dictionaries.length)
      val all = pickEntries(dictionaries, froms)
      val rest = new TextRest(all, Array.range(0, entries), Array.emptyBooleanArray, false)
      val words = Array.tabulate(entries)(all.lead)
      val keys = new RowKeys(Array(new Field(words, 64, rest)), entries)
      val order = keys.order(parallelism)
      val ranks = new Array[Long](entries)
      var next = 0L
      var at = 1
      while at < entries do
        if keys.compare(order(at - 1), order(at)) != 0 then next += 1L
        ranks(order(at)) = next
        at += 1
      val raw = new Array[Long](rows)
      val _ = MorselScheduler.mapSteps(Vector.range(0, read.length), workers) { (_, batch) =>
        val column = read(batch)
        val codes = column.codes
        val first = froms(dictionaries.indexWhere(_ eq column.texts))
        val from = starts(batch)
        var row = 0
        while row < column.length do
          if has(from + row) then raw(from + row) = ranks(first + codes(row))
          row += 1
      }
      scaled(raw, null)

    private def pickEntries(dictionaries: Array[Texts], froms: Array[Int]): Texts =
      if dictionaries.length == 1 then dictionaries(0)
      else picked(dictionaries, froms, (_, entry) => entry, _ => true)

    private def pick(texts: Array[Texts], froms: Array[Int], codeOf: (Int, Int) => Int): Texts =
      picked(texts, froms, codeOf, has)

    /** One dictionary whose entry `froms(at) + i` is entry `codeOf(at, i)` of `texts(at)`. */
    private def picked(
        texts: Array[Texts],
        froms: Array[Int],
        codeOf: (Int, Int) => Int,
        wanted: Int => Boolean,
    ): Texts =
      val count = froms(texts.length)
      val parts = Vector.range(0, texts.length)
      if texts.forall(_.encoded) then
        val leaves = texts.map(one => if one.picked then one.leaves else Array(one))
        val firsts = leaves.scanLeft(0)(_ + _.length)
        val refs = new Array[Long](count)
        val _ = MorselScheduler.mapSteps(parts, workers) { (_, at) =>
          val from = froms(at)
          val one = texts(at)
          val first = firsts(at).toLong << 32
          var entry = 0
          while from + entry < froms(at + 1) do
            if wanted(from + entry) then
              val code = codeOf(at, entry)
              refs(from + entry) = first + (if one.picked then one.refs(code) else code.toLong)
            entry += 1
        }
        Texts.pick(leaves.flatten, refs, count, false)
      else
        val strings = Array.fill(count)("")
        parts.foreach { at =>
          var entry = 0
          while froms(at) + entry < froms(at + 1) do
            if wanted(froms(at) + entry) then
              val text = texts(at)(codeOf(at, entry))
              if text ne null then strings(froms(at) + entry) = text
            entry += 1
        }
        Texts.of(strings)

    /** The first bytes of each text, and the texts themselves when one has more. */
    private def prefixed(all: Texts, codes: Array[Int]): Vector[Field] =
      val rest = new TextRest(all, codes, present, key.descending)
      // One lead per dictionary entry, then a row reads that word. Identity codes stay per row.
      if all.length > 0 && all.length < rows then
        val cached = new Array[Long](all.length)
        var entry = 0
        while entry < all.length do
          cached(entry) = all.lead(entry)
          entry += 1
        leads(row => cached(codes(row)), rest)
      else leads(row => all.lead(codes(row)), rest)

    private def binaries: Vector[Field] =
      val read = columns.map {
        case column: BinaryColumn => column
        case other => refuse(other)
      }
      val batches = new Array[Int](rows)
      Vector
        .range(0, read.length)
        .foreach(at => Arrays.fill(batches, starts(at), starts(at + 1), at))
      leads(
        row =>
          val column = read(batches(row))
          val at = row - starts(batches(row))
          TextBytes.lead(column.bytes, column.offsets(at), column.offsets(at + 1))
        ,
        new BinaryRest(read, batches, starts, present, key.descending),
      )

    private def leads(of: Int => Long, rest: Rest): Vector[Field] =
      val raw = new Array[Long](rows)
      val long = MorselScheduler.mapSteps(split(rows, workers), workers) { (_, part) =>
        var found = false
        var row = part._1
        while row < part._2 do
          if has(row) then
            val lead = of(row)
            if (lead & 0xffL) > TextBytes.LeadBytes then found = true
            raw(row) = lead ^ Long.MinValue
          row += 1
        found
      }
      scaled(raw, if long.contains(true) then rest else null)

  private final class TextRest(
      texts: Texts,
      codes: Array[Int],
      present: Array[Boolean],
      descending: Boolean,
  ) extends Rest:
    def compare(left: Int, right: Int): Int =
      // Both rows have a text or neither has.
      if present.length > 0 && !present(left) then 0
      else
        val found = texts.compare(codes(left), codes(right))
        if descending then -found else found

  private final class BinaryRest(
      columns: Array[BinaryColumn],
      batches: Array[Int],
      starts: Array[Int],
      present: Array[Boolean],
      descending: Boolean,
  ) extends Rest:
    def compare(left: Int, right: Int): Int =
      if present.length > 0 && !present(left) then 0
      else
        val (one, other) = (columns(batches(left)), columns(batches(right)))
        val (at, to) = (left - starts(batches(left)), right - starts(batches(right)))
        val found = Arrays.compareUnsigned(
          one.bytes,
          one.offsets(at),
          one.offsets(at + 1),
          other.bytes,
          other.offsets(to),
          other.offsets(to + 1),
        )
        if descending then -found else found

  /** A long that compares as `value`: both zeros are equal, and NaN is above all others. */
  private def ofDouble(value: Double): Long =
    val bits = java.lang.Double.doubleToLongBits(value + 0.0)
    bits ^ ((bits >> 63) & Long.MaxValue)
