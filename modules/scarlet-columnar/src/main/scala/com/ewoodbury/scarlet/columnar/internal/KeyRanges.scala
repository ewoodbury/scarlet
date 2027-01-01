package com.ewoodbury.scarlet.columnar.internal

/**
 * Finds the keys that batches share when each batch covers a narrow run of an integer key, as rows
 * loaded in key order do. A key outside every shared range is in one batch only, so a group folded
 * inside that batch is already whole. The ranges come from the batches themselves, never from file
 * statistics, so a wrong or missing statistic cannot split a group.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[scarlet] object KeyRanges:

  /** Inclusive least and greatest present key of one batch. */
  final case class Range(low: Long, high: Long)

  /** Sorted, disjoint, inclusive ranges that hold every key found in more than one batch. */
  final class Shared private[KeyRanges] (lows: Array[Long], highs: Array[Long]):
    def isEmpty: Boolean = lows.length == 0

    /** Whether `range` has no key in common but its least and its greatest one. */
    private[KeyRanges] def atEndsOf(range: Range): Boolean =
      var at = firstTo(range.low)
      var fits = true
      while fits && at < lows.length && lows(at) <= range.high do
        val key = lows(at)
        fits = key == highs(at) && (key == range.low || key == range.high)
        at += 1
      fits

    def contains(key: Long): Boolean = holds(firstTo(key), key)

    /** The first range that does not end before `key`, or how many there are. */
    private[KeyRanges] def firstTo(key: Long): Int =
      var from = 0
      var until = lows.length
      while from < until do
        val middle = (from + until) >>> 1
        if highs(middle) < key then from = middle + 1
        else until = middle
      from

    private[KeyRanges] def holds(at: Int, key: Long): Boolean = at < lows.length && lows(at) <= key

    /** The least key of range `at`, or of the gap before it. */
    private[KeyRanges] def lowOf(at: Int, inside: Boolean): Long =
      if inside then lows(at) else if at == 0 then Long.MinValue else highs(at - 1) + 1L

    /** The greatest key of range `at`, or of the gap before it. */
    private[KeyRanges] def highOf(at: Int, inside: Boolean): Long =
      if inside then highs(at) else if at == lows.length then Long.MaxValue else lows(at) - 1L

  /** Whether `column` has a kind these ranges read. */
  def covers(column: Column): Boolean = column match
    case _: Int32Column | _: Int64Column | _: DateColumn => true
    case _ => false

  /** The range of `column`, or None when it has no present key or is not an integer kind. */
  def of(column: Column): Option[Range] =
    val words = column.validity.words
    val rows = column.length
    var low = Long.MaxValue
    var high = Long.MinValue
    var found = false
    column match
      case ints: Int32Column =>
        val values = ints.values
        var row = 0
        while row < rows do
          if Validity.isSet(words, row) then
            val key = values(row).toLong
            low = math.min(low, key)
            high = math.max(high, key)
            found = true
          row += 1
      case days: DateColumn =>
        val values = days.values
        var row = 0
        while row < rows do
          if Validity.isSet(words, row) then
            val key = values(row).toLong
            low = math.min(low, key)
            high = math.max(high, key)
            found = true
          row += 1
      case longs: Int64Column =>
        val values = longs.values
        var row = 0
        while row < rows do
          if Validity.isSet(words, row) then
            val key = values(row)
            low = math.min(low, key)
            high = math.max(high, key)
            found = true
          row += 1
      case _ => ()
    Option.when(found)(Range(low, high))

  /** Whether the ranges barely overlap: together at most half again as wide as what they cover. */
  def narrow(ranges: Vector[Range]): Boolean =
    val low = ranges.foldLeft(Long.MaxValue)((least, range) => math.min(least, range.low))
    val high = ranges.foldLeft(Long.MinValue)((most, range) => math.max(most, range.high))
    val whole = high.toDouble - low.toDouble + 1.0
    val each =
      ranges.foldLeft(0.0)((sum, range) => sum + (range.high.toDouble - range.low.toDouble + 1.0))
    each <= whole * 1.5

  /** The ranges held in common by any two of `ranges`. */
  def shared(ranges: Vector[Range]): Shared =
    val sorted = ranges.sortBy(range => (range.low, range.high))
    val lows = Array.newBuilder[Long]
    val highs = Array.newBuilder[Long]
    var open = false
    var low = 0L
    var high = 0L
    var reach = Long.MinValue
    var first = true
    sorted.foreach { range =>
      if !first && range.low <= reach then
        val end = math.min(range.high, reach)
        if open && range.low <= high then high = math.max(high, end)
        else
          if open then
            lows += low
            highs += high
          open = true
          low = range.low
          high = end
      first = false
      reach = math.max(reach, range.high)
    }
    if open then
      lows += low
      highs += high
    new Shared(lows.result(), highs.result())

  /** The least and the greatest key of `range`, as keys that other batches may have too. */
  def ends(range: Range): Shared =
    val keys = if range.low == range.high then Array(range.low) else Array(range.low, range.high)
    new Shared(keys, keys)

  /** Whether any key in two of `ranges` is the least or the greatest key of each that has it. */
  def meetAtEnds(ranges: Vector[Range]): Boolean =
    val held = shared(ranges)
    ranges.forall(held.atEndsOf)

  /** Rows whose key is in one batch only, then rows whose key is absent or shared. */
  def split(batch: ColumnBatch, key: Int, shared: Shared): (ColumnBatch, ColumnBatch) =
    (alone(batch, key, shared), common(batch, key, shared))

  /** The rows whose key is in one batch only. */
  def alone(batch: ColumnBatch, key: Int, shared: Shared): ColumnBatch =
    rowsOf(batch, key, shared, wanted = false)

  /** The rows whose key is absent or shared. */
  def common(batch: ColumnBatch, key: Int, shared: Shared): ColumnBatch =
    rowsOf(batch, key, shared, wanted = true)

  /** The rows of which it is `wanted` that the key is absent or shared. */
  private def rowsOf(
      batch: ColumnBatch,
      key: Int,
      shared: Shared,
      wanted: Boolean,
  ): ColumnBatch =
    val rows = batch.length
    batch.columns.lift(key) match
      case Some(ints: Int32Column) =>
        kept(batch, ints.validity.words, shared, wanted)(row => ints.values(row).toLong)
      case Some(days: DateColumn) =>
        kept(batch, days.validity.words, shared, wanted)(row => days.values(row).toLong)
      case Some(longs: Int64Column) =>
        kept(batch, longs.validity.words, shared, wanted)(row => longs.values(row))
      case _ => if wanted then batch else taken(batch, new Array[Int](rows), 0)

  private inline def kept(
      batch: ColumnBatch,
      words: Array[Long],
      shared: Shared,
      wanted: Boolean,
  )(inline keyAt: Int => Long): ColumnBatch =
    val rows = batch.length
    val out = new Array[Int](rows)
    var count = 0
    // The keys around the last one that have its answer. Rows near each other have near keys.
    var low = 0L
    var high = -1L
    var inside = false
    var row = 0
    while row < rows do
      val held =
        if !Validity.isSet(words, row) then true
        else
          val value = keyAt(row)
          if value < low || value > high then
            val at = shared.firstTo(value)
            inside = shared.holds(at, value)
            low = shared.lowOf(at, inside)
            high = shared.highOf(at, inside)
          inside
      out(count) = row
      count += (if held == wanted then 1 else 0)
      row += 1
    taken(batch, out, count)

  private def taken(batch: ColumnBatch, rows: Array[Int], count: Int): ColumnBatch =
    if count == batch.length then batch
    else
      new ColumnBatch(
        batch.schema,
        batch.columns.map(column => ColumnBatches.gather(column, rows, count, count)),
        count,
      )
end KeyRanges
