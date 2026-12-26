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
 * then skips. `dense_rank` shares a number and does not skip. `sum`, `count`, and `avg` use the
 * whole partition when there is no ORDER BY, otherwise RANGE unbounded preceding to the current
 * row, with peers included. An explicit ROWS frame can use unbounded, current row, or a literal N
 * preceding or following. A RANGE literal offset is a value distance on a single numeric ORDER BY
 * key, peers included. A sum or average is null when no value was present. `lag` and `lead` use a
 * literal offset in the partition order. `first_value` and `last_value` use the frame, and are
 * null when the frame is empty. `IGNORE NULLS` skips null source rows on lag, lead, first_value,
 * and last_value. This does not spill.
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
    append(sorted, calls, ranks, aggregates, shifted)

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
    val values = Array.fill(callArr.length)(new Array[Long](length))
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
      while fn < callArr.length do
        callArr(fn).fn match
          case WindowFn.RowNumber => values(fn)(row) = rowNumber
          case WindowFn.Rank => values(fn)(row) = rank
          case WindowFn.DenseRank => values(fn)(row) = dense
          case _ => ()
        fn += 1
      row += 1
    values.toVector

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
        val pick = edgeIn(source, partStart, partEnd, first, ignoreNulls)
        if pick >= 0 then
          var at = partStart
          while at < partEnd do
            picked(at) = pick
            at += 1
      else if frame.units match
          case WindowUnits.Rows => true
          case WindowUnits.Range => false
      then
        var at = partStart
        while at < partEnd do
          val (lo, hi) = rowRange(at, frame.start, frame.end, partStart, partEnd)
          val pick = edgeIn(source, lo, hi, first, ignoreNulls)
          if pick >= 0 then picked(at) = pick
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
          val pick = edgeIn(source, lo, hi, first, ignoreNulls)
          if pick >= 0 then
            var at = groupStart
            while at < groupEnd do
              picked(at) = pick
              at += 1
          group = groupEnd
      row = partEnd
    copyPicked(source, picked, None)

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
        copyValues(
          ints,
          picked,
          intDefault(default),
          (column: Int32Column) => column.values,
          (values, validity) => Int32Column.of(values, validity, length),
        )
      case longs: Int64Column =>
        copyValues(
          longs,
          picked,
          longDefault(default),
          (column: Int64Column) => column.values,
          (values, validity) => Int64Column.of(values, validity, length),
        )
      case reals: Float64Column =>
        copyValues(
          reals,
          picked,
          doubleDefault(default),
          (column: Float64Column) => column.values,
          (values, validity) => Float64Column.of(values, validity, length),
        )
      case floats: Float32Column =>
        copyValues(
          floats,
          picked,
          floatDefault(default),
          (column: Float32Column) => column.values,
          (values, validity) => Float32Column.of(values, validity, length),
        )
      case bools: BoolColumn =>
        copyValues(
          bools,
          picked,
          boolDefault(default).map(flag => if flag then 1.toByte else 0.toByte),
          (column: BoolColumn) => column.values,
          (values, validity) => BoolColumn.of(values, validity, length),
        )
      case texts: DictUtf8Column => copyTexts(texts, picked, utf8Default(default))
      case decimals: DecimalColumn =>
        val values = new Array[Long](length)
        val words = Validity.allocate(length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if Validity.isSet(decimals.validity.words, from) then
              values(row) = decimals.values(from)
              Validity.setBit(words, row)
          else
            decimalDefault(default, decimals.precision, decimals.scale).foreach { value =>
              values(row) = value
              Validity.setBit(words, row)
            }
          row += 1
        DecimalColumn.of(
          decimals.precision,
          decimals.scale,
          values,
          Validity.fromWords(words, length),
          length,
        )
      case binary: BinaryColumn =>
        copyBinary(binary, picked, binaryDefault(default))
      case uuid: UuidColumn =>
        copyUuid(uuid, picked, uuidDefault(default))
      case other =>
        throw new IllegalArgumentException(s"${other.logicalType} is not supported")

  /** One primitive-array copy: picked source rows, or the default when the pick is out. */
  private inline def copyValues[C <: Column, T: scala.reflect.ClassTag](
      source: C,
      picked: Array[Int],
      fallback: Option[T],
      inline valuesOf: C => Array[T],
      inline make: (Array[T], Validity) => Column,
  ): Column =
    val values = new Array[T](picked.length)
    val words = Validity.allocate(picked.length)
    val sourceValues = valuesOf(source)
    var row = 0
    while (row < picked.length) {
      val from = picked(row)
      if (from >= 0) then
        if (Validity.isSet(source.validity.words, from)) then
          values(row) = sourceValues(from)
          Validity.setBit(words, row)
      else
        fallback.foreach { value =>
          values(row) = value
          Validity.setBit(words, row)
        }
      row += 1
    }
    make(values, Validity.fromWords(words, picked.length))

  private def copyTexts(
      source: DictUtf8Column,
      picked: Array[Int],
      fallback: Option[String],
  ): DictUtf8Column =
    val length = picked.length
    val texts = new Array[String](length)
    val words = Validity.allocate(length)
    var row = 0
    while (row < length) {
      val from = picked(row)
      if (from >= 0) then
        if (Validity.isSet(source.validity.words, from)) then
          texts(row) = source.dictionary(source.codes(from))
          Validity.setBit(words, row)
      else
        fallback.foreach { text =>
          texts(row) = text
          Validity.setBit(words, row)
        }
      row += 1
    }
    if (Validity.livePresent(words, length)) then DictUtf8Column.allValid(texts)
    else
      val values = Array.fill(length)(Option.empty[String])
      row = 0
      while (row < length) {
        if (Validity.isSet(words, row)) then values(row) = Some(texts(row))
        row += 1
      }
      DictUtf8Column.fromNullable(scala.collection.immutable.ArraySeq.unsafeWrapArray(values))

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
    val words = Validity.allocate(length)
    var total = 0
    var row = 0
    while row < length do
      val from = picked(row)
      if from >= 0 then
        if Validity.isSet(source.validity.words, from) then
          Validity.setBit(words, row)
          total += source.offsets(from + 1) - source.offsets(from)
      else
        fallback.foreach { bytes =>
          Validity.setBit(words, row)
          total += bytes.length
        }
      row += 1
      offsets(row) = total
    val bytes = new Array[Byte](total)
    var write = 0
    row = 0
    while row < length do
      if Validity.isSet(words, row) then
        val from = picked(row)
        val size = offsets(row + 1) - offsets(row)
        if from >= 0 then System.arraycopy(source.bytes, source.offsets(from), bytes, write, size)
        else
          fallback match
            case Some(value) => value.copyInto(bytes, write)
            case None => ()
        write += size
      row += 1
    BinaryColumn.of(offsets, bytes, Validity.fromWords(words, length), length)

  private def copyUuid(
      source: UuidColumn,
      picked: Array[Int],
      fallback: Option[(Long, Long)],
  ): UuidColumn =
    val length = picked.length
    val msbs = new Array[Long](length)
    val lssbs = new Array[Long](length)
    val words = Validity.allocate(length)
    var row = 0
    while row < length do
      val from = picked(row)
      if from >= 0 then
        if Validity.isSet(source.validity.words, from) then
          Validity.setBit(words, row)
          msbs(row) = source.msbs(from)
          lssbs(row) = source.lssbs(from)
      else
        fallback match
          case Some((msb, lsb)) =>
            Validity.setBit(words, row)
            msbs(row) = msb
            lssbs(row) = lsb
          case None => ()
      row += 1
    UuidColumn.of(msbs, lssbs, Validity.fromWords(words, length), length)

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
      case WindowFn.RowNumber | WindowFn.Rank | WindowFn.DenseRank | WindowFn.Lag(_, _, _, _) |
          WindowFn.Lead(_, _, _, _) | WindowFn.FirstValue(_, _) | WindowFn.LastValue(_, _) =>
        EmptyWriter
      case WindowFn.CountStar =>
        CountWriter(batch.length, None)
      case WindowFn.Count(column) =>
        CountWriter(batch.length, Some(WideGroup.columnAt(batch, column)))
      case WindowFn.Sum(column) =>
        sumWriter(WideGroup.columnAt(batch, column), batch.length, average = false)
      case WindowFn.Avg(column) =>
        sumWriter(WideGroup.columnAt(batch, column), batch.length, average = true)

  private def sumWriter(column: Column, length: Int, average: Boolean): Writer =
    column match
      case ints: Int32Column =>
        if average then
          DoubleAvgWriter(length, ints.values, ints.validity.words, (value: Int) => value.toDouble)
        else LongSumWriter(length, ints.values, ints.validity.words, (value: Int) => value.toLong)
      case longs: Int64Column =>
        if average then
          DoubleAvgWriter(
            length,
            longs.values,
            longs.validity.words,
            (value: Long) => value.toDouble,
          )
        else LongSumWriter(length, longs.values, longs.validity.words, (value: Long) => value)
      case reals: Float64Column =>
        if average then DoubleAvgWriter(length, reals.values, reals.validity.words, identity)
        else DoubleSumWriter(length, reals.values, reals.validity.words, identity)
      case floats: Float32Column =>
        if average then
          DoubleAvgWriter(
            length,
            floats.values,
            floats.validity.words,
            (value: Float) => value.toDouble,
          )
        else
          DoubleSumWriter(
            length,
            floats.values,
            floats.validity.words,
            (value: Float) => value.toDouble,
          )
      case decimals: DecimalColumn =>
        if average then
          DecimalAvgWriter(length, decimals.scale, decimals.values, decimals.validity.words)
        else DecimalWriter(length, decimals.scale, decimals.values, decimals.validity.words)
      case other =>
        val name = if average then "avg" else "sum"
        throw new IllegalArgumentException(s"$name of ${other.logicalType} is not supported")

  private def append(
      batch: ColumnBatch,
      calls: Vector[WindowCall],
      ranks: Vector[Array[Long]],
      aggregates: Vector[Option[Column]],
      shifted: Vector[Option[Column]],
  ): ColumnBatch =
    val added = shifted
      .lazyZip(aggregates)
      .lazyZip(ranks)
      .map { (shift, aggregate, rank) =>
        shift
          .orElse(aggregate)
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
    private val words = source.map(_.validity.words)
    private var count = 0L
    def reset(): Unit = count = 0L
    def add(row: Int): Unit =
      if words.forall(sourceWords => Validity.isSet(sourceWords, row)) then count += 1L
    def write(row: Int): Unit = values(row) = count
    def column: Option[Column] = Some(Int64Column.of(values, Validity.allValid(length), length))

  private final class LongSumWriter[T](
      length: Int,
      source: Array[T],
      words: Array[Long],
      convert: T => Long,
  ) extends Writer:
    private val values = new Array[Long](length)
    private val outWords = Validity.allocate(length)
    private var total = 0L
    private var seen = 0
    def reset(): Unit =
      total = 0L
      seen = 0
    def add(row: Int): Unit =
      if Validity.isSet(words, row) then
        total += convert(source(row))
        seen += 1
    def write(row: Int): Unit =
      if seen > 0 then
        values(row) = total
        Validity.setBit(outWords, row)
    def column: Option[Column] =
      Some(Int64Column.of(values, Validity.fromWords(outWords, length), length))

  private final class DoubleSumWriter[T](
      length: Int,
      source: Array[T],
      words: Array[Long],
      convert: T => Double,
  ) extends Writer:
    private val values = new Array[Double](length)
    private val outWords = Validity.allocate(length)
    private var total = 0.0
    private var seen = 0
    def reset(): Unit =
      total = 0.0
      seen = 0
    def add(row: Int): Unit =
      if Validity.isSet(words, row) then
        total += convert(source(row))
        seen += 1
    def write(row: Int): Unit =
      if seen > 0 then
        values(row) = total
        Validity.setBit(outWords, row)
    def column: Option[Column] =
      Some(Float64Column.of(values, Validity.fromWords(outWords, length), length))

  private final class DoubleAvgWriter[T](
      length: Int,
      source: Array[T],
      words: Array[Long],
      convert: T => Double,
  ) extends Writer:
    private val values = new Array[Double](length)
    private val outWords = Validity.allocate(length)
    private var total = 0.0
    private var seen = 0
    def reset(): Unit =
      total = 0.0
      seen = 0
    def add(row: Int): Unit =
      if Validity.isSet(words, row) then
        total += convert(source(row))
        seen += 1
    def write(row: Int): Unit =
      if seen > 0 then
        values(row) = total / seen.toDouble
        Validity.setBit(outWords, row)
    def column: Option[Column] =
      Some(Float64Column.of(values, Validity.fromWords(outWords, length), length))

  private final class DecimalWriter(
      length: Int,
      scale: Int,
      source: Array[Long],
      words: Array[Long],
  ) extends Writer:
    private val values = new Array[Long](length)
    private val outWords = Validity.allocate(length)
    private var total = 0L
    private var seen = 0
    def reset(): Unit =
      total = 0L
      seen = 0
    def add(row: Int): Unit =
      if Validity.isSet(words, row) then
        total = exactTotal(total, source(row))
        seen += 1
    def write(row: Int): Unit =
      if seen > 0 then
        values(row) = total
        Validity.setBit(outWords, row)
    def column: Option[Column] =
      Some(
        DecimalColumn.of(
          DecimalRules.MaxPrecision,
          scale,
          values,
          Validity.fromWords(outWords, length),
          length,
        ),
      )

  /** Exact unscaled sum, then one double quotient. The 19th digit is still refused. */
  private final class DecimalAvgWriter(
      length: Int,
      scale: Int,
      source: Array[Long],
      words: Array[Long],
  ) extends Writer:
    private val values = new Array[Double](length)
    private val outWords = Validity.allocate(length)
    private var total = 0L
    private var seen = 0
    def reset(): Unit =
      total = 0L
      seen = 0
    def add(row: Int): Unit =
      if Validity.isSet(words, row) then
        total = exactTotal(total, source(row))
        seen += 1
    def write(row: Int): Unit =
      if seen > 0 then
        values(row) = java.math.BigDecimal
          .valueOf(total, scale)
          .divide(java.math.BigDecimal.valueOf(seen.toLong), java.math.MathContext.DECIMAL128)
          .doubleValue()
        Validity.setBit(outWords, row)
    def column: Option[Column] =
      Some(Float64Column.of(values, Validity.fromWords(outWords, length), length))

  private def exactTotal(total: Long, value: Long): Long =
    try Math.addExact(total, value)
    catch
      case _: ArithmeticException =>
        throw new IllegalArgumentException(
          s"decimal value does not fit precision ${DecimalRules.MaxPrecision}",
        )
