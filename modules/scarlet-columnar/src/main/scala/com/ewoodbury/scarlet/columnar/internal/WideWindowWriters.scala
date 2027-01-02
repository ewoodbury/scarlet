package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.*

/**
 * Aggregate writers for [[WideWindow]]: one per `sum`, `count`, `avg`, `min`, or `max` call. A
 * writer accumulates the rows of one frame and writes the same value to every row of that frame.
 * `min` and `max` are built by [[WideWindowExtremum]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideWindowWriters:

  def writerOf(batch: ColumnBatch, call: WindowCall): Writer =
    call.fn match
      case WindowFn.RowNumber | WindowFn.Rank | WindowFn.DenseRank | WindowFn.PercentRank |
          WindowFn.CumeDist | WindowFn.Ntile(_) | WindowFn.Lag(_, _, _, _) |
          WindowFn.Lead(_, _, _, _) | WindowFn.FirstValue(_, _) | WindowFn.LastValue(_, _) |
          WindowFn.NthValue(_, _, _) =>
        EmptyWriter
      case WindowFn.CountStar =>
        CountWriter(batch.length, None)
      case WindowFn.Count(column) =>
        CountWriter(batch.length, Some(WideGroup.columnAt(batch, column)))
      case WindowFn.Sum(column) =>
        sumWriter(WideGroup.columnAt(batch, column), batch.length, average = false)
      case WindowFn.Avg(column) =>
        sumWriter(WideGroup.columnAt(batch, column), batch.length, average = true)
      case WindowFn.Min(column) =>
        WideWindowExtremum.writer(WideGroup.columnAt(batch, column), batch.length, minimum = true)
      case WindowFn.Max(column) =>
        WideWindowExtremum.writer(WideGroup.columnAt(batch, column), batch.length, minimum = false)

  private def sumWriter(column: Column, length: Int, average: Boolean): Writer =
    column match
      case ints: Int32Column =>
        if average then
          DoubleAvgWriter(
            length,
            row => if ints.isValid(row) then Some(ints.values(row).toDouble) else None,
          )
        else
          LongSumWriter(
            length,
            row => if ints.isValid(row) then Some(ints.values(row).toLong) else None,
          )
      case longs: Int64Column =>
        if average then
          DoubleAvgWriter(
            length,
            row => if longs.isValid(row) then Some(longs.values(row).toDouble) else None,
          )
        else
          LongSumWriter(
            length,
            row => if longs.isValid(row) then Some(longs.values(row)) else None,
          )
      case reals: Float64Column =>
        val read = (row: Int) => if reals.isValid(row) then Some(reals.values(row)) else None
        if average then DoubleAvgWriter(length, read) else DoubleSumWriter(length, read)
      case floats: Float32Column =>
        val read = (row: Int) =>
          if floats.isValid(row) then Some(floats.values(row).toDouble) else None
        if average then DoubleAvgWriter(length, read) else DoubleSumWriter(length, read)
      case decimals: DecimalColumn => DecimalSumWriter(length, decimals, average)
      case other =>
        val name = if average then "avg" else "sum"
        throw new IllegalArgumentException(s"$name of ${other.logicalType} is not supported")

  trait Writer:
    def reset(): Unit
    def add(row: Int): Unit
    def write(row: Int): Unit
    def column: Option[Column]

    /** Goes on from where `before` stopped, a writer of the same call for the rows before. */
    def resume(before: Writer): Unit =
      throw new IllegalStateException(s"a window cannot go on from $before")

  private object EmptyWriter extends Writer:
    def reset(): Unit = ()
    def add(row: Int): Unit = ()
    def write(row: Int): Unit = ()
    def column: Option[Column] = None

  private final class CountWriter(length: Int, source: Option[Column]) extends Writer:
    private val values = new Array[Long](length)
    private var count = 0L
    def reset(): Unit = count = 0L
    def add(row: Int): Unit =
      if source.forall(_.isValid(row)) then count += 1L
    def write(row: Int): Unit = values(row) = count
    override def resume(before: Writer): Unit = before match
      case same: CountWriter => count = same.count
      case other => super.resume(other)
    def column: Option[Column] = Some(Int64Column.of(values, Validity.allValid(length), length))

  private final class LongSumWriter(length: Int, read: Int => Option[Long]) extends Writer:
    private val values = new Array[Long](length)
    private val present = new Array[Boolean](length)
    private var total = 0L
    private var seen = 0
    def reset(): Unit =
      total = 0L
      seen = 0
    def add(row: Int): Unit =
      read(row).foreach { value =>
        total += value
        seen += 1
      }
    def write(row: Int): Unit =
      if seen > 0 then
        values(row) = total
        present(row) = true
    override def resume(before: Writer): Unit = before match
      case same: LongSumWriter =>
        total = same.total
        seen = same.seen
      case other => super.resume(other)
    def column: Option[Column] =
      Some(Int64Column.of(values, Validity.pack(length, row => present(row)), length))

  private final class DoubleSumWriter(length: Int, read: Int => Option[Double]) extends Writer:
    private val values = new Array[Double](length)
    private val present = new Array[Boolean](length)
    private var total = 0.0
    private var seen = 0
    def reset(): Unit =
      total = 0.0
      seen = 0
    def add(row: Int): Unit =
      read(row).foreach { value =>
        total += value
        seen += 1
      }
    def write(row: Int): Unit =
      if seen > 0 then
        values(row) = total
        present(row) = true
    override def resume(before: Writer): Unit = before match
      case same: DoubleSumWriter =>
        total = same.total
        seen = same.seen
      case other => super.resume(other)
    def column: Option[Column] =
      Some(Float64Column.of(values, Validity.pack(length, row => present(row)), length))

  private final class DoubleAvgWriter(length: Int, read: Int => Option[Double]) extends Writer:
    private val values = new Array[Double](length)
    private val present = new Array[Boolean](length)
    private var total = 0.0
    private var seen = 0
    def reset(): Unit =
      total = 0.0
      seen = 0
    def add(row: Int): Unit =
      read(row).foreach { value =>
        total += value
        seen += 1
      }
    def write(row: Int): Unit =
      if seen > 0 then
        values(row) = total / seen.toDouble
        present(row) = true
    override def resume(before: Writer): Unit = before match
      case same: DoubleAvgWriter =>
        total = same.total
        seen = same.seen
      case other => super.resume(other)
    def column: Option[Column] =
      Some(Float64Column.of(values, Validity.pack(length, row => present(row)), length))

  /**
   * The exact sum of a frame in 128 bits. The average is one quotient of that sum, so it does not
   * depend on the order of the rows.
   */
  private final class DecimalSumWriter(length: Int, source: DecimalColumn, average: Boolean)
      extends Writer:
    private val highs = new Array[Long](if average then 0 else length)
    private val lows = new Array[Long](if average then 0 else length)
    private val quotients = new Array[Double](if average then length else 0)
    private val present = new Array[Boolean](length)
    // A sliding frame over a low-cardinality decimal repeats sums, as average quantity does, so
    // the last quotient of a sum and count is kept. The quotient depends only on these three.
    private var high = 0L
    private var low = 0L
    private var seen = 0
    private var lastSeen = -1L
    private var divisor = java.math.BigDecimal.ONE
    private val cacheSize = 4096
    private val useCache = average && length >= 256
    private val cacheHigh = if useCache then new Array[Long](cacheSize) else Array.emptyLongArray
    private val cacheLow = if useCache then new Array[Long](cacheSize) else Array.emptyLongArray
    private val cacheSeen = if useCache then new Array[Int](cacheSize) else Array.emptyIntArray
    private val cacheValue =
      if useCache then new Array[Double](cacheSize) else Array.emptyDoubleArray
    private val cacheUsed =
      if useCache then new Array[Boolean](cacheSize) else Array.emptyBooleanArray
    def reset(): Unit =
      high = 0L
      low = 0L
      seen = 0
    def add(row: Int): Unit =
      if source.isValid(row) then
        val value = source.lows(row)
        high = Decimal38.addHigh(high, low, source.highAt(row), value)
        low += value
        seen += 1
    def write(row: Int): Unit =
      if seen > 0 then
        present(row) = true
        if average then
          val slot = if useCache then cacheSlot(high, low, seen) else -1
          val cached =
            slot >= 0 && cacheUsed(slot) && cacheHigh(slot) == high &&
              cacheLow(slot) == low && cacheSeen(slot) == seen
          if cached then quotients(row) = cacheValue(slot)
          else
            val dividend =
              if high == (low >> 63) then java.math.BigDecimal.valueOf(low, source.scale)
              else new java.math.BigDecimal(Decimal38.big(high, low), source.scale)
            if lastSeen != seen then
              lastSeen = seen.toLong
              divisor = java.math.BigDecimal.valueOf(lastSeen)
            val quotient =
              dividend.divide(divisor, java.math.MathContext.DECIMAL128).doubleValue()
            quotients(row) = quotient
            if slot >= 0 then
              cacheHigh(slot) = high
              cacheLow(slot) = low
              cacheSeen(slot) = seen
              cacheValue(slot) = quotient
              cacheUsed(slot) = true
        else
          highs(row) = high
          lows(row) = low
    private def cacheSlot(high: Long, low: Long, seen: Int): Int =
      var hash = low * 0x9e3779b97f4a7c15L + high * 0xbf58476d1ce4e5b9L + seen.toLong
      hash ^= hash >>> 29
      (hash.toInt & (cacheSize - 1))
    override def resume(before: Writer): Unit = before match
      case same: DecimalSumWriter =>
        high = same.high
        low = same.low
        seen = same.seen
      case other => super.resume(other)
    def column: Option[Column] =
      val validity = Validity.pack(length, row => present(row))
      Some(
        if average then Float64Column.of(quotients, validity, length)
        else
          Decimal128
            .column(Decimal38.MaxPrecision, source.scale, highs, lows, validity, length),
      )
