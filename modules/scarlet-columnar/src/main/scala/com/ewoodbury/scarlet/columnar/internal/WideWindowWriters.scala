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
      case decimals: DecimalColumn =>
        val read = (row: Int) => if decimals.isValid(row) then Some(decimals.values(row)) else None
        if average then DecimalAvgWriter(length, decimals.scale, read)
        else DecimalWriter(length, decimals.scale, read)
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

  private final class DecimalWriter(length: Int, scale: Int, read: Int => Option[Long])
      extends Writer:
    private val values = new Array[Long](length)
    private val present = new Array[Boolean](length)
    private var total = 0L
    private var seen = 0
    def reset(): Unit =
      total = 0L
      seen = 0
    def add(row: Int): Unit =
      read(row).foreach { value =>
        total = exactTotal(total, value)
        seen += 1
      }
    def write(row: Int): Unit =
      if seen > 0 then
        values(row) = total
        present(row) = true
    override def resume(before: Writer): Unit = before match
      case same: DecimalWriter =>
        total = same.total
        seen = same.seen
      case other => super.resume(other)
    def column: Option[Column] =
      Some(
        DecimalColumn.of(
          DecimalRules.MaxPrecision,
          scale,
          values,
          Validity.pack(length, row => present(row)),
          length,
        ),
      )

  /** Exact unscaled sum, then one double quotient. The 19th digit is still refused. */
  private final class DecimalAvgWriter(length: Int, scale: Int, read: Int => Option[Long])
      extends Writer:
    private val values = new Array[Double](length)
    private val present = new Array[Boolean](length)
    private var total = 0L
    private var seen = 0
    def reset(): Unit =
      total = 0L
      seen = 0
    def add(row: Int): Unit =
      read(row).foreach { value =>
        total = exactTotal(total, value)
        seen += 1
      }
    def write(row: Int): Unit =
      if seen > 0 then
        values(row) = java.math.BigDecimal
          .valueOf(total, scale)
          .divide(java.math.BigDecimal.valueOf(seen.toLong), java.math.MathContext.DECIMAL128)
          .doubleValue()
        present(row) = true
    override def resume(before: Writer): Unit = before match
      case same: DecimalAvgWriter =>
        total = same.total
        seen = same.seen
      case other => super.resume(other)
    def column: Option[Column] =
      Some(Float64Column.of(values, Validity.pack(length, row => present(row)), length))

  private def exactTotal(total: Long, value: Long): Long =
    try Math.addExact(total, value)
    catch
      case _: ArithmeticException =>
        throw new IllegalArgumentException(
          s"decimal value does not fit precision ${DecimalRules.MaxPrecision}",
        )
