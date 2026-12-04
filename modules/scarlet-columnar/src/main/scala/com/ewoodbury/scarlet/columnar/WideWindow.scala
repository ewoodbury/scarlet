package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.*

/**
 * Ranking and running-aggregate window over already-encoded wide batches, then one batch.
 *
 * Rows are ordered by the partition keys ascending, then the window keys, then the input index. A
 * null in a key orders after every present value, in both directions. `row_number` is the 1-based
 * offset in that partition. `rank` shares a number when the window keys compare equal and then
 * skips. `dense_rank` shares a number and does not skip. `sum`, `count`, and `avg` use the whole
 * partition when there is no ORDER BY, otherwise RANGE unbounded preceding to the current row,
 * with peers included. An explicit ROWS frame can use unbounded, current row, or a literal N
 * preceding or following. A RANGE frame of a literal offset is refused before this kernel. A sum
 * or average is null when no value was present. This does not spill.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object WideWindow:

  def rank(
      batches: Seq[ColumnBatch],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): ColumnBatch =
    require(calls.nonEmpty, "window needs a function")
    require(batches.nonEmpty, "window needs a batch")
    val combined = combine(batches)
    val sorted = order(combined, partitions, keys)
    val ranks = numbering(sorted, partitions, keys, calls)
    val aggregates = measures(sorted, partitions, keys, calls, frame)
    append(sorted, calls, ranks, aggregates)

  private def combine(batches: Seq[ColumnBatch]): ColumnBatch =
    val indexed = batches.toIndexedSeq
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    if indexed.size == 1 || total == 0 then indexed.head
    else WideOrder.gather(indexed, Array.tabulate(total)(index => index))

  private def order(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
  ): ColumnBatch =
    val length = batch.length
    if length <= 1 then batch
    else
      val sortKeys = partitions.map(ordinal => SortKey(ordinal, descending = false)) ++ keys
      WideOrder.gather(IndexedSeq(batch), sortIndices(length, batch, sortKeys))

  private def sortIndices(
      length: Int,
      batch: ColumnBatch,
      keys: Vector[SortKey],
  ): Array[Int] =
    val boxed: Array[Integer] = Array.tabulate(length)(index => Integer.valueOf(index))
    java.util.Arrays.sort(
      boxed,
      (left: Integer, right: Integer) =>
        val compared = compareKeys(batch, keys, left.intValue, right.intValue)
        if compared != 0 then compared else Integer.compare(left, right),
    )
    val order = new Array[Int](length)
    var slot = 0
    while slot < length do
      order(slot) = boxed(slot).intValue
      slot += 1
    order

  private def numbering(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
  ): Vector[Array[Long]] =
    val length = batch.length
    val values = calls.map(_ => new Array[Long](length))
    var row = 0
    var rowNumber = 0L
    var rank = 0L
    var dense = 0L
    while row < length do
      if row == 0 || compareOrdinals(batch, partitions, row, row - 1) != 0 then
        rowNumber = 1L
        rank = 1L
        dense = 1L
      else
        rowNumber += 1L
        if compareKeys(batch, keys, row, row - 1) != 0 then
          rank = rowNumber
          dense += 1L
      var fn = 0
      while fn < calls.size do
        calls(fn).fn match
          case WindowFn.RowNumber => values(fn)(row) = rowNumber
          case WindowFn.Rank => values(fn)(row) = rank
          case WindowFn.DenseRank => values(fn)(row) = dense
          case _ => ()
        fn += 1
      row += 1
    values

  private def measures(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Vector[Option[Column]] =
    if WindowFrame.isWholePartition(frame) then wholeMeasures(batch, partitions, calls)
    else if WindowFrame.isRangeToCurrent(frame) then
      runningPeerMeasures(batch, partitions, keys, calls)
    else
      frame.units match
        case WindowUnits.Rows => rowMeasures(batch, partitions, calls, frame)
        case WindowUnits.Range => rangePeerMeasures(batch, partitions, keys, calls, frame)

  /** Default no-ORDER-BY path, or an explicit unbounded-to-unbounded frame. */
  private def wholeMeasures(
      batch: ColumnBatch,
      partitions: Vector[Int],
      calls: Vector[WindowCall],
  ): Vector[Option[Column]] =
    val writers = calls.map(call => writerOf(batch, call))
    val length = batch.length
    var row = 0
    while row < length do
      val start = row
      var end = row + 1
      while end < length && compareOrdinals(batch, partitions, end, start) == 0 do end += 1
      writers.foreach(_.reset())
      var at = start
      while at < end do
        writers.foreach(_.add(at))
        at += 1
      at = start
      while at < end do
        writers.foreach(_.write(at))
        at += 1
      row = end
    writers.map(_.column)

  /** Default ORDER BY path: RANGE unbounded preceding to the current row, peers included. */
  private def runningPeerMeasures(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
  ): Vector[Option[Column]] =
    val writers = calls.map(call => writerOf(batch, call))
    val length = batch.length
    var row = 0
    while row < length do
      val start = row
      var end = row + 1
      if keys.isEmpty then
        while end < length && compareOrdinals(batch, partitions, end, start) == 0 do end += 1
      else
        while end < length && compareOrdinals(batch, partitions, end, start) == 0 &&
          compareKeys(batch, keys, end, start) == 0
        do end += 1
      if start == 0 || compareOrdinals(batch, partitions, start, start - 1) != 0 then
        writers.foreach(_.reset())
      var at = start
      while at < end do
        writers.foreach(_.add(at))
        at += 1
      at = start
      while at < end do
        writers.foreach(_.write(at))
        at += 1
      row = end
    writers.map(_.column)

  private def rowMeasures(
      batch: ColumnBatch,
      partitions: Vector[Int],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Vector[Option[Column]] =
    val writers = calls.map(call => writerOf(batch, call))
    val length = batch.length
    var row = 0
    while row < length do
      val start = row
      var end = row + 1
      while end < length && compareOrdinals(batch, partitions, end, start) == 0 do end += 1
      var at = start
      while at < end do
        val (lo, hi) = rowRange(at, frame.start, frame.end, start, end)
        writers.foreach(_.reset())
        var slot = lo
        while slot < hi do
          writers.foreach(_.add(slot))
          slot += 1
        writers.foreach(_.write(at))
        at += 1
      row = end
    writers.map(_.column)

  private def rangePeerMeasures(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Vector[Option[Column]] =
    val writers = calls.map(call => writerOf(batch, call))
    val length = batch.length
    var row = 0
    while row < length do
      val partStart = row
      var partEnd = row + 1
      while partEnd < length && compareOrdinals(batch, partitions, partEnd, partStart) == 0 do
        partEnd += 1
      var group = partStart
      while group < partEnd do
        val groupStart = group
        var groupEnd = group + 1
        if keys.isEmpty then groupEnd = partEnd
        else
          while groupEnd < partEnd && compareKeys(batch, keys, groupEnd, groupStart) == 0 do
            groupEnd += 1
        val lo = rangeBound(frame.start, partStart, partEnd, groupStart, groupEnd, start = true)
        val hi = rangeBound(frame.end, partStart, partEnd, groupStart, groupEnd, start = false)
        writers.foreach(_.reset())
        var slot = lo
        while slot < hi do
          writers.foreach(_.add(slot))
          slot += 1
        slot = groupStart
        while slot < groupEnd do
          writers.foreach(_.write(slot))
          slot += 1
        group = groupEnd
      row = partEnd
    writers.map(_.column)

  private def rowRange(
      row: Int,
      start: WindowBound,
      end: WindowBound,
      partStart: Int,
      partEnd: Int,
  ): (Int, Int) =
    val first = inclusive(row, start, partStart, partEnd)
    val last = inclusive(row, end, partStart, partEnd)
    if first > last then (partStart, partStart)
    else
      val lo = math.max(partStart.toLong, first)
      val hi = math.min(partEnd.toLong, math.max(partStart.toLong, last + 1L))
      if lo >= hi then (partStart, partStart) else (lo.toInt, hi.toInt)

  private def inclusive(row: Int, bound: WindowBound, partStart: Int, partEnd: Int): Long =
    bound match
      case WindowBound.UnboundedPreceding => partStart.toLong
      case WindowBound.UnboundedFollowing => partEnd.toLong - 1L
      case WindowBound.CurrentRow => row.toLong
      case WindowBound.Preceding(count) => row.toLong - count.toLong
      case WindowBound.Following(count) => row.toLong + count.toLong

  private def rangeBound(
      bound: WindowBound,
      partStart: Int,
      partEnd: Int,
      groupStart: Int,
      groupEnd: Int,
      start: Boolean,
  ): Int =
    bound match
      case WindowBound.UnboundedPreceding => partStart
      case WindowBound.UnboundedFollowing => partEnd
      case WindowBound.CurrentRow => if start then groupStart else groupEnd
      case WindowBound.Preceding(_) | WindowBound.Following(_) =>
        throw new IllegalArgumentException("RANGE of a literal offset is not supported")

  private def writerOf(batch: ColumnBatch, call: WindowCall): Writer =
    call.fn match
      case WindowFn.RowNumber | WindowFn.Rank | WindowFn.DenseRank =>
        EmptyWriter
      case WindowFn.CountStar =>
        CountWriter(batch.length, None)
      case WindowFn.Count(column) =>
        CountWriter(batch.length, Some(batch.columns(column)))
      case WindowFn.Sum(column) =>
        sumWriter(batch.columns(column), batch.length, average = false)
      case WindowFn.Avg(column) =>
        sumWriter(batch.columns(column), batch.length, average = true)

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
        DecimalWriter(length, decimals.precision, decimals.scale, read, average)
      case other =>
        val name = if average then "avg" else "sum"
        throw new IllegalArgumentException(s"$name of ${other.logicalType} is not supported")

  private def append(
      batch: ColumnBatch,
      calls: Vector[WindowCall],
      ranks: Vector[Array[Long]],
      aggregates: Vector[Option[Column]],
  ): ColumnBatch =
    var columns = batch.columns
    var schema = batch.schema
    var fn = 0
    while fn < calls.size do
      val column = aggregates(fn).getOrElse(
        Int64Column.of(ranks(fn), Validity.allValid(batch.length), batch.length),
      )
      columns = columns :+ column
      schema = schema :+ column.logicalType
      fn += 1
    new ColumnBatch(schema, columns, batch.length)

  private def compareOrdinals(
      batch: ColumnBatch,
      ordinals: Vector[Int],
      left: Int,
      right: Int,
  ): Int =
    compareKeys(batch, ordinals.map(ordinal => SortKey(ordinal, descending = false)), left, right)

  private def compareKeys(
      batch: ColumnBatch,
      keys: Vector[SortKey],
      left: Int,
      right: Int,
  ): Int =
    var slot = 0
    var compared = 0
    while slot < keys.size && compared == 0 do
      compared = compareAt(batch, keys(slot), left, right)
      slot += 1
    compared

  private def compareAt(batch: ColumnBatch, key: SortKey, left: Int, right: Int): Int =
    val column = batch.columns(key.ordinal)
    val leftPresent = column.isValid(left)
    val rightPresent = column.isValid(right)
    if leftPresent != rightPresent then if leftPresent then -1 else 1
    else if !leftPresent then 0
    else
      val compared = column match
        case ints: Int32Column => Integer.compare(ints.values(left), ints.values(right))
        case longs: Int64Column => java.lang.Long.compare(longs.values(left), longs.values(right))
        case reals: Float64Column =>
          java.lang.Double.compare(reals.values(left), reals.values(right))
        case texts: DictUtf8Column =>
          TextRule.compare(
            texts.dictionary(texts.codes(left)),
            texts.dictionary(texts.codes(right)),
          )
        case decimals: DecimalColumn =>
          DecimalRules.compare(
            decimals.values(left),
            decimals.scale,
            decimals.values(right),
            decimals.scale,
          )
        case other =>
          throw new IllegalArgumentException(s"window key ${key.ordinal} is ${other.logicalType}")
      if key.descending then -compared else compared

  private trait Writer:
    def reset(): Unit
    def add(row: Int): Unit
    def write(row: Int): Unit
    def column: Option[Column]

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
    def column: Option[Column] =
      Some(Float64Column.of(values, Validity.pack(length, row => present(row)), length))

  private final class DecimalWriter(
      length: Int,
      precision: Int,
      scale: Int,
      read: Int => Option[Long],
      average: Boolean,
  ) extends Writer:
    private val values = new Array[Long](length)
    private val present = new Array[Boolean](length)
    private var total = 0L
    private var seen = 0
    private val stored: ColumnKind =
      if average then
        DecimalRules
          .divKind(precision, scale, DecimalRules.MaxPrecision, 0)
          .getOrElse(
            throw new IllegalArgumentException("avg of that decimal is not supported"),
          )
      else ColumnKind.Decimal(DecimalRules.MaxPrecision, scale)
    def reset(): Unit =
      total = 0L
      seen = 0
    def add(row: Int): Unit =
      read(row).foreach { value =>
        total =
          try Math.addExact(total, value)
          catch
            case _: ArithmeticException =>
              throw new IllegalArgumentException(
                s"decimal value does not fit precision ${DecimalRules.MaxPrecision}",
              )
        seen += 1
      }
    def write(row: Int): Unit =
      if seen > 0 then
        if average then
          val (unscaled, _) =
            DecimalRules.divide(
              total,
              DecimalRules.MaxPrecision,
              scale,
              seen.toLong,
              DecimalRules.MaxPrecision,
              0,
            )
          values(row) = unscaled
          present(row) = true
        else
          values(row) = total
          present(row) = true
    def column: Option[Column] =
      val kind = stored
      kind match
        case ColumnKind.Decimal(outPrecision, outScale) =>
          Some(
            DecimalColumn.of(
              outPrecision,
              outScale,
              values,
              Validity.pack(length, row => present(row)),
              length,
            ),
          )
        case other =>
          throw new IllegalStateException(s"decimal window produced $other")
