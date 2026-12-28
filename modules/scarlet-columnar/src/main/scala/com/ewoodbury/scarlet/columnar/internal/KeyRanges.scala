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

    def contains(key: Long): Boolean =
      var from = 0
      var until = lows.length
      while from < until do
        val middle = (from + until) >>> 1
        if highs(middle) < key then from = middle + 1
        else until = middle
      from < lows.length && lows(from) <= key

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

  /** Rows whose key is in one batch only, then rows whose key is absent or shared. */
  def split(batch: ColumnBatch, key: Int, shared: Shared): (ColumnBatch, ColumnBatch) =
    val rows = batch.length
    val alone = new Array[Int](rows)
    val common = new Array[Int](rows)
    var aloneCount = 0
    var commonCount = 0
    def place(row: Int, present: Boolean, value: Long): Unit =
      if present && !shared.contains(value) then
        alone(aloneCount) = row
        aloneCount += 1
      else
        common(commonCount) = row
        commonCount += 1
    batch.columns.lift(key) match
      case Some(ints: Int32Column) =>
        var row = 0
        while row < rows do
          place(row, Validity.isSet(ints.validity.words, row), ints.values(row).toLong)
          row += 1
      case Some(days: DateColumn) =>
        var row = 0
        while row < rows do
          place(row, Validity.isSet(days.validity.words, row), days.values(row).toLong)
          row += 1
      case Some(longs: Int64Column) =>
        var row = 0
        while row < rows do
          place(row, Validity.isSet(longs.validity.words, row), longs.values(row))
          row += 1
      case _ =>
        var row = 0
        while row < rows do
          place(row, present = false, 0L)
          row += 1
    (taken(batch, alone, aloneCount), taken(batch, common, commonCount))

  private def taken(batch: ColumnBatch, rows: Array[Int], count: Int): ColumnBatch =
    if count == batch.length then batch
    else
      new ColumnBatch(
        batch.schema,
        batch.columns.map(column => ColumnBatches.gather(column, rows, count, count)),
        count,
      )
end KeyRanges
