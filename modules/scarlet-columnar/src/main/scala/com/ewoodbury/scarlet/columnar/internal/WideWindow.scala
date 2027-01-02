package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Ranking and running-aggregate window over already-encoded wide batches, then one batch.
 *
 * Rows are ordered by the partition keys ascending, then the window keys, then the input index. A
 * null in a key orders after every present value, in both directions. Date, timestamp, and time
 * keys compare as their stored days or microseconds. Binary keys compare as unsigned bytes,
 * shorter prefix first; uuid keys compare both halves as unsigned longs. `row_number` is the
 * 1-based offset in that partition. `rank` shares a number when the window keys compare equal and
 * then skips. `dense_rank` shares a number and does not skip. `percent_rank` is `(rank - 1)` over
 * the partition size less one (0 for a single-row partition). `cume_dist` is the rows up to and
 * including the peer group over the partition size. Both are Float64, never null, and need no
 * ORDER BY. `sum`, `count`, `avg`, `min`, and `max` use the whole partition when there is no ORDER
 * BY, otherwise RANGE unbounded preceding to the current row, with peers included. An explicit
 * ROWS frame can use unbounded, current row, or a literal N preceding or following. A RANGE
 * literal offset is a value distance on a single numeric ORDER BY key, peers included. A sum,
 * average, minimum, or maximum is null when no value was present. `lag` and `lead` use a literal
 * offset in the partition order. `first_value` and `last_value` use the frame, and are null when
 * the frame is empty. `IGNORE NULLS` skips null source rows on lag, lead, first_value, and
 * last_value. This does not spill.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideWindow:

  def rank(
      batches: Seq[ColumnBatch],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): ColumnBatch =
    require(calls.nonEmpty, "window needs a function")
    require(batches.nonEmpty, "window needs a batch")
    sorted(WideWindowSort.ordered(batches, partitions, keys), partitions, keys, calls, frame)

  /** [[rank]] over rows that are already in partition and window order. */
  private[scarlet] def rankSorted(
      batches: Seq[ColumnBatch],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): ColumnBatch =
    require(calls.nonEmpty, "window needs a function")
    require(batches.nonEmpty, "window needs a batch")
    val joined =
      if batches.sizeIs == 1 then
        batches.headOption.getOrElse(
          throw new IllegalArgumentException("window needs a batch"),
        )
      else ColumnBatches.concat(batches.toVector)
    sorted(joined, partitions, keys, calls, frame)

  private def sorted(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): ColumnBatch =
    val bounds = WideWindowBounds.of(batch, partitions, keys)
    val ranks = numbering(batch, bounds, calls)
    val aggregates = measures(batch, keys, calls, frame, bounds)
    val shifted = values(batch, keys, calls, frame, bounds)
    val ratios = WideWindowRatios.ratiosOf(batch, bounds, calls)
    append(batch, calls, ranks, aggregates, shifted, ratios)

  private def numbering(
      batch: ColumnBatch,
      bounds: WideWindowBounds,
      calls: Vector[WindowCall],
  ): Vector[Array[Long]] =
    val length = batch.length
    val callArr = calls.toArray
    val needsSizes = callArr.exists(_.fn match
      case WindowFn.Ntile(_) => true
      case _ => false)
    val sizes = if needsSizes then bounds.partitionSizes() else Array.emptyIntArray
    val values = Array.fill(callArr.length)(new Array[Long](length))
    var row = 0
    var part = 0
    var rowNumber = 0L
    var rank = 0L
    var dense = 0L
    while row < length do
      if bounds.opens(row) then
        rowNumber = 1L
        rank = 1L
        dense = 1L
        part += (if row == 0 then 0 else 1)
      else
        rowNumber += 1L
        if bounds.turns(row) then
          rank = rowNumber
          dense += 1L
      var fn = 0
      while fn < callArr.length do
        callArr(fn).fn match
          case WindowFn.RowNumber => values(fn)(row) = rowNumber
          case WindowFn.Rank => values(fn)(row) = rank
          case WindowFn.DenseRank => values(fn)(row) = dense
          case WindowFn.Ntile(buckets) =>
            values(fn)(row) = tileBucket(rowNumber, sizes(part), buckets)
          case _ => ()
        fn += 1
      row += 1
    values.toVector

  /** 1-based bucket of a row at 1-based `position` in a partition of `size`. */
  private[columnar] def tileBucket(position: Long, size: Long, buckets: Int): Long =
    val base = size / buckets
    val extra = size % buckets
    if base == 0 then position
    else if position <= extra * (base + 1) then (position - 1) / (base + 1) + 1
    else extra + (position - extra * (base + 1) - 1) / base + 1

  private def measures(
      batch: ColumnBatch,
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
      bounds: WideWindowBounds,
  ): Vector[Option[Column]] =
    if WindowFrame.isWholePartition(frame) then wholeMeasures(batch, bounds, calls)
    else if WindowFrame.isRangeToCurrent(frame) then runningPeerMeasures(batch, bounds, calls)
    else
      frame.units match
        case WindowUnits.Rows => rowMeasures(batch, bounds, calls, frame)
        case WindowUnits.Range => rangePeerMeasures(batch, keys, calls, frame, bounds)

  /** Default no-ORDER-BY path, or an explicit unbounded-to-unbounded frame. */
  private def wholeMeasures(
      batch: ColumnBatch,
      bounds: WideWindowBounds,
      calls: Vector[WindowCall],
  ): Vector[Option[Column]] =
    val writers = calls.map(call => WideWindowWriters.writerOf(batch, call))
    val length = batch.length
    var row = 0
    while row < length do
      val start = row
      var end = row + 1
      while end < length && !bounds.opens(end) do end += 1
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
      bounds: WideWindowBounds,
      calls: Vector[WindowCall],
  ): Vector[Option[Column]] =
    val writers = calls.map(call => WideWindowWriters.writerOf(batch, call))
    val length = batch.length
    var row = 0
    while row < length do
      val start = row
      var end = row + 1
      while end < length && !bounds.turns(end) do end += 1
      if bounds.opens(start) then writers.foreach(_.reset())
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
      bounds: WideWindowBounds,
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Vector[Option[Column]] =
    val writers = calls.map(call => WideWindowWriters.writerOf(batch, call)).toArray
    val writerCount = writers.length
    // Each frame is the one of the row before and one row more.
    val running = frame.start match
      case WindowBound.UnboundedPreceding =>
        frame.end match
          case WindowBound.CurrentRow => true
          case _ => false
      case _ => false
    val length = batch.length
    var row = 0
    while row < length do
      val start = row
      var end = row + 1
      while end < length && !bounds.opens(end) do end += 1
      if running then
        var w = 0
        while w < writerCount do
          writers(w).reset()
          w += 1
      var at = start
      while at < end do
        if running then
          var w = 0
          while w < writerCount do
            writers(w).add(at)
            w += 1
        else
          val first = inclusive(at, frame.start, start, end)
          val last = inclusive(at, frame.end, start, end)
          val lo = if first > last then start else math.max(start.toLong, first).toInt
          val hi =
            if first > last then start
            else math.min(end.toLong, math.max(start.toLong, last + 1L)).toInt
          var w = 0
          while w < writerCount do
            writers(w).reset()
            w += 1
          var slot = lo
          while slot < hi do
            w = 0
            while w < writerCount do
              writers(w).add(slot)
              w += 1
            slot += 1
        var w = 0
        while w < writerCount do
          writers(w).write(at)
          w += 1
        at += 1
      row = end
    writers.map(_.column).toVector

  private def rangePeerMeasures(
      batch: ColumnBatch,
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
      bounds: WideWindowBounds,
  ): Vector[Option[Column]] =
    val writers = calls.map(call => WideWindowWriters.writerOf(batch, call))
    val length = batch.length
    var row = 0
    while row < length do
      val partStart = row
      var partEnd = row + 1
      while partEnd < length && !bounds.opens(partEnd) do partEnd += 1
      var group = partStart
      while group < partEnd do
        val groupStart = group
        var groupEnd = group + 1
        while groupEnd < partEnd && !bounds.turns(groupEnd) do groupEnd += 1
        val (lo, hi) = rangeSpan(batch, keys, frame, partStart, partEnd, groupStart, groupEnd)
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

  private def rangeSpan(
      batch: ColumnBatch,
      keys: Vector[SortKey],
      frame: WindowFrame,
      partStart: Int,
      partEnd: Int,
      groupStart: Int,
      groupEnd: Int,
  ): (Int, Int) =
    if !WindowFrame.hasLiteralOffset(frame) then
      val lo = rangeBound(frame.start, partStart, partEnd, groupStart, groupEnd, start = true)
      val hi = rangeBound(frame.end, partStart, partEnd, groupStart, groupEnd, start = false)
      if lo < hi then (lo, hi) else (partStart, partStart)
    else rangeOffsetSpan(batch, keys, frame, partStart, partEnd, groupStart, groupEnd)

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

  private def rangeOffsetSpan(
      batch: ColumnBatch,
      keys: Vector[SortKey],
      frame: WindowFrame,
      partStart: Int,
      partEnd: Int,
      groupStart: Int,
      groupEnd: Int,
  ): (Int, Int) =
    val key = keys match
      case Vector(single) => single
      case _ =>
        throw new IllegalArgumentException("RANGE of a literal offset needs one ORDER BY key")
    locally {
      numberAt(batch, key.ordinal, groupStart) match
        case None => (groupStart, groupEnd)
        case Some(current) =>
          val startAt = boundNumber(current, frame.start, key.descending)
          val endAt = boundNumber(current, frame.end, key.descending)
          if invertedRange(startAt, endAt, key.descending) then (partStart, partStart)
          else spanWithin(batch, key, startAt, endAt, partStart, partEnd)
    }

  private def spanWithin(
      batch: ColumnBatch,
      key: SortKey,
      startAt: Option[java.math.BigDecimal],
      endAt: Option[java.math.BigDecimal],
      partStart: Int,
      partEnd: Int,
  ): (Int, Int) =
    var lo = partEnd
    var hi = partStart
    var row = partStart
    while row < partEnd do
      numberAt(batch, key.ordinal, row) match
        case Some(value) if inRange(value, startAt, endAt, key.descending) =>
          if row < lo then lo = row
          hi = row + 1
        case _ => ()
      row += 1
    if lo < hi then (lo, hi) else (partStart, partStart)

  private def invertedRange(
      startAt: Option[java.math.BigDecimal],
      endAt: Option[java.math.BigDecimal],
      descending: Boolean,
  ): Boolean =
    (startAt, endAt) match
      case (Some(start), Some(end)) =>
        if descending then start.compareTo(end) < 0 else start.compareTo(end) > 0
      case _ => false

  private def boundNumber(
      current: java.math.BigDecimal,
      bound: WindowBound,
      descending: Boolean,
  ): Option[java.math.BigDecimal] =
    bound match
      case WindowBound.UnboundedPreceding | WindowBound.UnboundedFollowing => None
      case WindowBound.CurrentRow => Some(current)
      case WindowBound.Preceding(count) =>
        Some(if descending then current.add(delta(count)) else current.subtract(delta(count)))
      case WindowBound.Following(count) =>
        Some(if descending then current.subtract(delta(count)) else current.add(delta(count)))

  private def delta(count: Int): java.math.BigDecimal =
    java.math.BigDecimal.valueOf(count.toLong)

  private def inRange(
      value: java.math.BigDecimal,
      startAt: Option[java.math.BigDecimal],
      endAt: Option[java.math.BigDecimal],
      descending: Boolean,
  ): Boolean =
    val afterStart = startAt match
      case None => true
      case Some(start) =>
        if descending then value.compareTo(start) <= 0 else value.compareTo(start) >= 0
    val beforeEnd = endAt match
      case None => true
      case Some(end) =>
        if descending then value.compareTo(end) >= 0 else value.compareTo(end) <= 0
    afterStart && beforeEnd

  private def numberAt(batch: ColumnBatch, ordinal: Int, row: Int): Option[java.math.BigDecimal] =
    val column = WideGroup.columnAt(batch, ordinal)
    if !column.isValid(row) then None
    else
      column match
        case ints: Int32Column => Some(java.math.BigDecimal.valueOf(ints.values(row).toLong))
        case longs: Int64Column => Some(java.math.BigDecimal.valueOf(longs.values(row)))
        case reals: Float64Column => Some(java.math.BigDecimal.valueOf(reals.values(row)))
        case floats: Float32Column =>
          Some(java.math.BigDecimal.valueOf(floats.values(row).toDouble))
        case decimals: DecimalColumn =>
          Some(new java.math.BigDecimal(decimals.bigAt(row), decimals.scale))
        case _ =>
          throw new IllegalArgumentException(
            "RANGE of a literal offset needs a numeric ORDER BY key",
          )

  private def values(
      batch: ColumnBatch,
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
      bounds: WideWindowBounds,
  ): Vector[Option[Column]] =
    calls.map(call => valueOf(batch, keys, call, frame, bounds))

  private def valueOf(
      batch: ColumnBatch,
      keys: Vector[SortKey],
      call: WindowCall,
      frame: WindowFrame,
      bounds: WideWindowBounds,
  ): Option[Column] =
    call.fn match
      case WindowFn.Lag(column, offset, default, ignoreNulls) =>
        Some(
          offsetColumn(batch, bounds, column, offset, lag = true, default, ignoreNulls),
        )
      case WindowFn.Lead(column, offset, default, ignoreNulls) =>
        Some(
          offsetColumn(batch, bounds, column, offset, lag = false, default, ignoreNulls),
        )
      case WindowFn.FirstValue(column, ignoreNulls) =>
        Some(
          framePick(
            batch,
            keys,
            frame,
            column,
            bounds,
            (source, lo, hi) => edgeIn(source, lo, hi, true, ignoreNulls),
          ),
        )
      case WindowFn.LastValue(column, ignoreNulls) =>
        Some(
          framePick(
            batch,
            keys,
            frame,
            column,
            bounds,
            (source, lo, hi) => edgeIn(source, lo, hi, false, ignoreNulls),
          ),
        )
      case WindowFn.NthValue(column, nth, ignoreNulls) =>
        Some(
          framePick(
            batch,
            keys,
            frame,
            column,
            bounds,
            (source, lo, hi) => nthIn(source, lo, hi, nth, ignoreNulls),
          ),
        )
      case _ => None

  private def offsetColumn(
      batch: ColumnBatch,
      bounds: WideWindowBounds,
      column: Int,
      offset: Int,
      lag: Boolean,
      default: Option[ColumnLiteral],
      ignoreNulls: Boolean,
  ): Column =
    val source = WideGroup.columnAt(batch, column)
    val length = batch.length
    val picked = new Array[Int](length)
    java.util.Arrays.fill(picked, -1)
    var row = 0
    while row < length do
      val start = row
      var end = row + 1
      while end < length && !bounds.opens(end) do end += 1
      var at = start
      while at < end do
        val from = offsetFrom(source, at, start, end, offset, lag, ignoreNulls)
        if from >= 0 then picked(at) = from
        at += 1
      row = end
    WideWindowPicked.copyPicked(source, picked, default)

  private def offsetFrom(
      source: Column,
      at: Int,
      start: Int,
      end: Int,
      offset: Int,
      lag: Boolean,
      ignoreNulls: Boolean,
  ): Int =
    if offset == 0 then if at >= start && at < end then at else -1
    else if !ignoreNulls then
      val from = if lag then at.toLong - offset.toLong else at.toLong + offset.toLong
      if from >= start && from < end then from.toInt else -1
    else
      var need = offset
      var from = if lag then at - 1 else at + 1
      var found = -1
      while found < 0 && from >= start && from < end do
        if source.isValid(from) then
          need -= 1
          if need == 0 then found = from
        from = if lag then from - 1 else from + 1
      found

  private def framePick(
      batch: ColumnBatch,
      keys: Vector[SortKey],
      frame: WindowFrame,
      column: Int,
      bounds: WideWindowBounds,
      pick: (Column, Int, Int) => Int,
  ): Column =
    val source = WideGroup.columnAt(batch, column)
    val length = batch.length
    val picked = new Array[Int](length)
    java.util.Arrays.fill(picked, -1)
    var row = 0
    while row < length do
      val partStart = row
      var partEnd = row + 1
      while partEnd < length && !bounds.opens(partEnd) do partEnd += 1
      if WindowFrame.isWholePartition(frame) then
        val chosen = pick(source, partStart, partEnd)
        if chosen >= 0 then
          var at = partStart
          while at < partEnd do
            picked(at) = chosen
            at += 1
      else if frame.units match
          case WindowUnits.Rows => true
          case WindowUnits.Range => false
      then
        var at = partStart
        while at < partEnd do
          val (lo, hi) = rowRange(at, frame.start, frame.end, partStart, partEnd)
          val chosen = pick(source, lo, hi)
          if chosen >= 0 then picked(at) = chosen
          at += 1
      else
        var group = partStart
        while group < partEnd do
          val groupStart = group
          var groupEnd = group + 1
          while groupEnd < partEnd && !bounds.turns(groupEnd) do groupEnd += 1
          val (lo, hi) = rangeSpan(batch, keys, frame, partStart, partEnd, groupStart, groupEnd)
          val chosen = pick(source, lo, hi)
          if chosen >= 0 then
            var at = groupStart
            while at < groupEnd do
              picked(at) = chosen
              at += 1
          group = groupEnd
      row = partEnd
    WideWindowPicked.copyPicked(source, picked, None)

  private def nthIn(source: Column, lo: Int, hi: Int, nth: Int, ignoreNulls: Boolean): Int =
    if lo >= hi then -1
    else if !ignoreNulls then
      val at = lo.toLong + nth.toLong - 1L
      if at < hi.toLong then at.toInt else -1
    else
      var at = lo
      var seen = 0
      var found = -1
      while found < 0 && at < hi do
        if source.isValid(at) then
          seen += 1
          if seen == nth then found = at
        at += 1
      found

  private def edgeIn(source: Column, lo: Int, hi: Int, first: Boolean, ignoreNulls: Boolean): Int =
    if lo >= hi then -1
    else if !ignoreNulls then if first then lo else hi - 1
    else if first then
      var at = lo
      var found = -1
      while found < 0 && at < hi do
        if source.isValid(at) then found = at
        at += 1
      found
    else
      var at = hi - 1
      var found = -1
      while found < 0 && at >= lo do
        if source.isValid(at) then found = at
        at -= 1
      found

  private def append(
      batch: ColumnBatch,
      calls: Vector[WindowCall],
      ranks: Vector[Array[Long]],
      aggregates: Vector[Option[Column]],
      shifted: Vector[Option[Column]],
      ratios: Vector[Option[Column]],
  ): ColumnBatch =
    val added = shifted
      .lazyZip(aggregates)
      .lazyZip(ranks)
      .lazyZip(ratios)
      .map { (shift, aggregate, rank, ratio) =>
        shift
          .orElse(aggregate)
          .orElse(ratio)
          .getOrElse(Int64Column.of(rank, Validity.allValid(batch.length), batch.length))
      }
      .take(calls.size)
    new ColumnBatch(batch.schema ++ added.map(_.logicalType), batch.columns ++ added, batch.length)
