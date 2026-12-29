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
    val combined = combine(batches)
    val sorted = order(combined, partitions, keys)
    val ranks = numbering(sorted, partitions, keys, calls)
    val aggregates = measures(sorted, partitions, keys, calls, frame)
    val shifted = values(sorted, partitions, keys, calls, frame)
    val ratios = WideWindowRatios.ratiosOf(
      sorted,
      partitions,
      keys,
      calls,
      compareOrdinals,
      compareKeys,
    )
    append(sorted, calls, ranks, aggregates, shifted, ratios)

  private def combine(batches: Seq[ColumnBatch]): ColumnBatch =
    val indexed = batches.toIndexedSeq
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    indexed.headOption match
      case Some(first) if indexed.size == 1 || total == 0 => first
      case _ => WideOrder.gather(indexed, Array.tabulate(total)(index => index))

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
        if compared != 0 then compared else Integer.compare(left.intValue, right.intValue),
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
    val callArr = calls.toArray
    val sizes = partitionSizes(batch, partitions)
    val values = Array.fill(callArr.length)(new Array[Long](length))
    var row = 0
    var part = 0
    var rowNumber = 0L
    var rank = 0L
    var dense = 0L
    while row < length do
      if row == 0 || compareOrdinals(batch, partitions, row, row - 1) != 0 then
        rowNumber = 1L
        rank = 1L
        dense = 1L
        part += (if row == 0 then 0 else 1)
      else
        rowNumber += 1L
        if compareKeys(batch, keys, row, row - 1) != 0 then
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

  /** Run lengths of equal partition keys, in the sorted order `numbering` walks. */
  private def partitionSizes(batch: ColumnBatch, partitions: Vector[Int]): Array[Int] =
    val length = batch.length
    var runs = 0
    var row = 0
    while row < length do
      runs += 1
      row += 1
      while row < length && compareOrdinals(batch, partitions, row, row - 1) == 0 do row += 1
    val sizes = new Array[Int](runs)
    var run = 0
    var start = 0
    while start < length do
      var end = start + 1
      while end < length && compareOrdinals(batch, partitions, end, start) == 0 do end += 1
      sizes(run) = end - start
      run += 1
      start = end
    sizes

  /** 1-based bucket of a row at 1-based `position` in a partition of `size`. */
  private def tileBucket(position: Long, size: Int, buckets: Int): Long =
    val base = size / buckets
    val extra = size % buckets
    if base == 0 then position
    else if position <= extra.toLong * (base + 1) then (position - 1) / (base + 1) + 1
    else extra + (position - extra.toLong * (base + 1) - 1) / base + 1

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
          else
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
    }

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
          Some(java.math.BigDecimal.valueOf(decimals.values(row), decimals.scale))
        case _ =>
          throw new IllegalArgumentException(
            "RANGE of a literal offset needs a numeric ORDER BY key",
          )

  private def values(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Vector[Option[Column]] =
    calls.map(call => valueOf(batch, partitions, keys, call, frame))

  private def valueOf(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      call: WindowCall,
      frame: WindowFrame,
  ): Option[Column] =
    call.fn match
      case WindowFn.Lag(column, offset, default, ignoreNulls) =>
        Some(offsetColumn(batch, partitions, column, offset, lag = true, default, ignoreNulls))
      case WindowFn.Lead(column, offset, default, ignoreNulls) =>
        Some(offsetColumn(batch, partitions, column, offset, lag = false, default, ignoreNulls))
      case WindowFn.FirstValue(column, ignoreNulls) =>
        Some(frameColumn(batch, partitions, keys, frame, column, first = true, ignoreNulls))
      case WindowFn.LastValue(column, ignoreNulls) =>
        Some(frameColumn(batch, partitions, keys, frame, column, first = false, ignoreNulls))
      case WindowFn.NthValue(column, nth, ignoreNulls) =>
        Some(nthColumn(batch, partitions, keys, frame, column, nth, ignoreNulls))
      case _ => None

  private def offsetColumn(
      batch: ColumnBatch,
      partitions: Vector[Int],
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
      while end < length && compareOrdinals(batch, partitions, end, start) == 0 do end += 1
      var at = start
      while at < end do
        val from = offsetFrom(source, at, start, end, offset, lag, ignoreNulls)
        if from >= 0 then picked(at) = from
        at += 1
      row = end
    copyPicked(source, picked, default)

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

  private def frameColumn(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      frame: WindowFrame,
      column: Int,
      first: Boolean,
      ignoreNulls: Boolean,
  ): Column =
    framePick(
      batch,
      partitions,
      keys,
      frame,
      column,
      (source, lo, hi) => edgeIn(source, lo, hi, first, ignoreNulls),
    )

  private def nthColumn(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      frame: WindowFrame,
      column: Int,
      nth: Int,
      ignoreNulls: Boolean,
  ): Column =
    framePick(
      batch,
      partitions,
      keys,
      frame,
      column,
      (source, lo, hi) => nthIn(source, lo, hi, nth, ignoreNulls),
    )

  private def framePick(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      frame: WindowFrame,
      column: Int,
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
      while partEnd < length && compareOrdinals(batch, partitions, partEnd, partStart) == 0 do
        partEnd += 1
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
          if keys.isEmpty then groupEnd = partEnd
          else
            while groupEnd < partEnd && compareKeys(batch, keys, groupEnd, groupStart) == 0 do
              groupEnd += 1
          val (lo, hi) = rangeSpan(batch, keys, frame, partStart, partEnd, groupStart, groupEnd)
          val chosen = pick(source, lo, hi)
          if chosen >= 0 then
            var at = groupStart
            while at < groupEnd do
              picked(at) = chosen
              at += 1
          group = groupEnd
      row = partEnd
    copyPicked(source, picked, None)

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

  private def copyPicked(
      source: Column,
      picked: Array[Int],
      default: Option[ColumnLiteral],
  ): Column =
    val length = picked.length
    source match
      case ints: Int32Column =>
        val fallback = intDefault(default)
        val values = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if ints.isValid(from) then
              values(row) = ints.values(from)
              present(row) = true
          else
            fallback match
              case Some(value) =>
                values(row) = value
                present(row) = true
              case None => ()
          row += 1
        Int32Column.of(values, Validity.packed(present), length)
      case longs: Int64Column =>
        val fallback = longDefault(default)
        val values = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if longs.isValid(from) then
              values(row) = longs.values(from)
              present(row) = true
          else
            fallback match
              case Some(value) =>
                values(row) = value
                present(row) = true
              case None => ()
          row += 1
        Int64Column.of(values, Validity.packed(present), length)
      case reals: Float64Column =>
        val fallback = doubleDefault(default)
        val values = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if reals.isValid(from) then
              values(row) = reals.values(from)
              present(row) = true
          else
            fallback match
              case Some(value) =>
                values(row) = value
                present(row) = true
              case None => ()
          row += 1
        Float64Column.of(values, Validity.packed(present), length)
      case floats: Float32Column =>
        val fallback = floatDefault(default)
        val values = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if floats.isValid(from) then
              values(row) = floats.values(from)
              present(row) = true
          else
            fallback match
              case Some(value) =>
                values(row) = value
                present(row) = true
              case None => ()
          row += 1
        Float32Column.of(values, Validity.packed(present), length)
      case bools: BoolColumn =>
        val fallback = boolDefault(default)
        val values = new Array[Byte](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if bools.isValid(from) then
              values(row) = bools.values(from)
              present(row) = true
          else
            fallback match
              case Some(value) =>
                values(row) = if value then 1.toByte else 0.toByte
                present(row) = true
              case None => ()
          row += 1
        BoolColumn.of(values, Validity.packed(present), length)
      case texts: DictUtf8Column =>
        val fallback = utf8Default(default)
        val values = new Array[String](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if texts.isValid(from) then values(row) = texts.dictionary(texts.codes(from))
          else fallback.foreach { value => values(row) = value }
          row += 1
        // Null slots are absent, as in BatchCodec.
        DictUtf8Column.fromIterable(values)
      case decimals: DecimalColumn =>
        val fallback = decimalDefault(default, decimals.precision, decimals.scale)
        val values = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if decimals.isValid(from) then
              values(row) = decimals.values(from)
              present(row) = true
          else
            fallback.foreach { value =>
              values(row) = value
              present(row) = true
            }
          row += 1
        DecimalColumn.of(
          decimals.precision,
          decimals.scale,
          values,
          Validity.pack(length, row => present(row)),
          length,
        )
      case binary: BinaryColumn =>
        copyBinary(binary, picked, binaryDefault(default))
      case uuid: UuidColumn =>
        copyUuid(uuid, picked, uuidDefault(default))
      case other =>
        throw new IllegalArgumentException(s"${other.logicalType} is not supported")

  private def scalarDefault[T](
      default: Option[ColumnLiteral],
      kind: String,
  )(extract: PartialFunction[ColumnLiteral, T]): Option[T] = default match
    case Some(literal) =>
      extract.lift(literal) match
        case Some(value) => Some(value)
        case None => throw new IllegalArgumentException(s"lag default $literal is not a $kind")
    case None => None

  private def intDefault(default: Option[ColumnLiteral]): Option[Int] =
    scalarDefault(default, "int") { case ColumnLiteral.Int32(value) => value }

  private def longDefault(default: Option[ColumnLiteral]): Option[Long] =
    scalarDefault(default, "long") { case ColumnLiteral.Int64(value) => value }

  private def doubleDefault(default: Option[ColumnLiteral]): Option[Double] =
    scalarDefault(default, "double") { case ColumnLiteral.Float64(value) => value }

  private def floatDefault(default: Option[ColumnLiteral]): Option[Float] =
    scalarDefault(default, "float") { case ColumnLiteral.Float32(value) => value }

  private def boolDefault(default: Option[ColumnLiteral]): Option[Boolean] =
    scalarDefault(default, "bool") { case ColumnLiteral.Bool(value) => value }

  private def utf8Default(default: Option[ColumnLiteral]): Option[String] =
    scalarDefault(default, "string") { case ColumnLiteral.Utf8(value) => value }

  private def copyBinary(
      source: BinaryColumn,
      picked: Array[Int],
      fallback: Option[BinaryBytes],
  ): BinaryColumn =
    val length = picked.length
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var total = 0
    var row = 0
    while row < length do
      val from = picked(row)
      if from >= 0 then
        if source.isValid(from) then
          present(row) = true
          total += source.offsets(from + 1) - source.offsets(from)
      else
        fallback.foreach { bytes =>
          present(row) = true
          total += bytes.length
        }
      row += 1
      offsets(row) = total
    val bytes = new Array[Byte](total)
    var write = 0
    row = 0
    while row < length do
      if present(row) then
        val from = picked(row)
        val size = offsets(row + 1) - offsets(row)
        if from >= 0 then System.arraycopy(source.bytes, source.offsets(from), bytes, write, size)
        else
          fallback match
            case Some(value) => value.copyInto(bytes, write)
            case None => ()
        write += size
      row += 1
    BinaryColumn.of(offsets, bytes, Validity.pack(length, row => present(row)), length)

  private def copyUuid(
      source: UuidColumn,
      picked: Array[Int],
      fallback: Option[(Long, Long)],
  ): UuidColumn =
    val length = picked.length
    val msbs = new Array[Long](length)
    val lssbs = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val from = picked(row)
      if from >= 0 then
        if source.isValid(from) then
          present(row) = true
          msbs(row) = source.msbs(from)
          lssbs(row) = source.lssbs(from)
      else
        fallback match
          case Some((msb, lsb)) =>
            present(row) = true
            msbs(row) = msb
            lssbs(row) = lsb
          case None => ()
      row += 1
    UuidColumn.of(msbs, lssbs, Validity.pack(length, row => present(row)), length)

  private def binaryDefault(default: Option[ColumnLiteral]): Option[BinaryBytes] =
    scalarDefault(default, "binary") { case ColumnLiteral.Binary(value) => value }

  private def uuidDefault(default: Option[ColumnLiteral]): Option[(Long, Long)] =
    scalarDefault(default, "uuid") { case ColumnLiteral.Uuid(msb, lsb) => (msb, lsb) }

  private def decimalDefault(
      default: Option[ColumnLiteral],
      precision: Int,
      scale: Int,
  ): Option[Long] =
    default match
      case Some(ColumnLiteral.Decimal(litPrecision, litScale, value))
          if litPrecision == precision && litScale == scale =>
        Some(value)
      case None => None
      case Some(other) =>
        throw new IllegalArgumentException(
          s"lag default $other is not a decimal($precision, $scale)",
        )

  private def writerOf(batch: ColumnBatch, call: WindowCall): Writer =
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
    val it = keys.iterator
    var compared = 0
    while it.hasNext && compared == 0 do compared = compareAt(batch, it.next(), left, right)
    compared

  private def compareAt(batch: ColumnBatch, key: SortKey, left: Int, right: Int): Int =
    val column = WideGroup.columnAt(batch, key.ordinal)
    val leftPresent = column.isValid(left)
    val rightPresent = column.isValid(right)
    if leftPresent != rightPresent then if leftPresent then -1 else 1
    else if !leftPresent then 0
    else
      val compared = column match
        case ints: Int32Column => Integer.compare(ints.values(left), ints.values(right))
        case dates: DateColumn => Integer.compare(dates.values(left), dates.values(right))
        case longs: Int64Column => java.lang.Long.compare(longs.values(left), longs.values(right))
        case stamps: TimestampColumn =>
          java.lang.Long.compare(stamps.values(left), stamps.values(right))
        case times: TimeColumn => java.lang.Long.compare(times.values(left), times.values(right))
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
        case binaries: BinaryColumn =>
          BinaryKey.compareBinary(
            binaries.bytes,
            binaries.offsets(left),
            binaries.offsets(left + 1),
            binaries.bytes,
            binaries.offsets(right),
            binaries.offsets(right + 1),
          )
        case uuids: UuidColumn =>
          BinaryKey.compareUuid(
            uuids.msbs(left),
            uuids.lssbs(left),
            uuids.msbs(right),
            uuids.lssbs(right),
          )
        case other =>
          throw new IllegalArgumentException(s"window key ${key.ordinal} is ${other.logicalType}")
      if key.descending then -compared else compared

  private[scarlet] trait Writer:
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
    def column: Option[Column] =
      Some(Float64Column.of(values, Validity.pack(length, row => present(row)), length))

  private def exactTotal(total: Long, value: Long): Long =
    try Math.addExact(total, value)
    catch
      case _: ArithmeticException =>
        throw new IllegalArgumentException(
          s"decimal value does not fit precision ${DecimalRules.MaxPrecision}",
        )
