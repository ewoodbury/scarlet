package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{HeapArrays, Reservation, ScanBloom, TextRule}

/**
 * Compact runtime filter for the build side of an inner hash join. It carries an inclusive min/max
 * range when the key kind has a total order and a small blocked bloom filter over the build keys.
 * A probe row is removed only when its key is outside the range or definitely absent from the
 * bloom; a null probe key is kept so the join keeps its own null handling. Builds are skipped for
 * an empty or large build side, or when the build keys are not selective enough.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object RuntimeFilter:

  private val MaxBuildRows: Long = 262144L
  private val MaxDistinctKeys: Int = 200000
  private val MinDistinctSlots: Int = 8192
  private val MaxDistinctSlots: Int = 524288
  private val MaxBloomBlocks: Int = 262144
  // A larger build pays for itself when the scan has this many rows for each of its own.
  private val ProbeShare: Long = 4L
  // Two longs a row, as the joined rows themselves take at least that.
  private val WordsPerRow: Long = 2L
  private val MaxBitmapWords: Long = 1L << 26

  private val builtCount = new AtomicInteger
  private val skippedCount = new AtomicInteger
  private val droppedRows = new AtomicLong

  private[scarlet] def filtersBuiltForTest: Int = builtCount.get()
  private[scarlet] def filtersSkippedForTest: Int = skippedCount.get()
  private[scarlet] def rowsFilteredForTest: Long = droppedRows.get()

  private[scarlet] def resetForTest(): Unit =
    builtCount.set(0)
    skippedCount.set(0)
    droppedRows.set(0L)

  private[columnar] enum Bounds:
    case Longs(min: Long, max: Long)
    case Texts(min: String, max: String)

  private def supported(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Utf8 | ColumnKind.Binary | ColumnKind.Uuid =>
      true
    case _ => false

  /**
   * Builds a filter from `batches` over key ordinal `key`. Returns `None` when the build is empty,
   * too large, too high-cardinality, or of an unsupported kind. An integer build of any size is
   * small enough when the scan it filters, of `probeRows` rows, is [[ProbeShare]] times as large.
   *
   * `held` gets the bytes of every array before it is made, and keeps those of the filter. A join
   * is right without a filter, so one that memory has no room for is not built.
   */
  def build(
      batches: Seq[ColumnBatch],
      key: Int,
      kind: ColumnKind,
      probeRows: Long = 0L,
      held: Reservation = new Reservation(None),
  ): Option[JoinFilter] =
    val total = batches.iterator.map(_.length.toLong).sum
    val before = held.bytes
    def roomFor(make: => Option[JoinFilter]): Option[JoinFilter] =
      var kept = before
      try
        val made = make
        kept += made.fold(0L)(_.scanBloom.bytes)
        made
      catch case _: MemoryLimitExceededException => None
      finally held.set(kept)
    val small =
      if !supported(kind) || total <= 0L || total > MaxBuildRows then None
      else roomFor(hashed(batches, key, kind, total.toInt, held))
    val built = small.orElse {
      if total > 0L && total <= probeRows / ProbeShare then
        roomFor(exact(batches, key, kind, held))
      else None
    }
    val _ = (if built.isDefined then builtCount else skippedCount).incrementAndGet()
    built

  private def hashed(
      batches: Seq[ColumnBatch],
      key: Int,
      kind: ColumnKind,
      total: Int,
      held: Reservation,
  ): Option[JoinFilter] =
    val blocks = ColumnHash.nextPowerOfTwo(math.max(16, total))
    if blocks > MaxBloomBlocks then None
    else
      val distinctSlots =
        math.min(
          MaxDistinctSlots,
          ColumnHash.nextPowerOfTwo(math.max(MinDistinctSlots, total * 2)),
        )
      // A block for each key, and a hash and a mark for each place among the distinct keys.
      held.add(blocks * 8L + distinctSlots * 9L)
      val builder = new Builder(kind, blocks, distinctSlots)
      Option.when(absorbBatches(batches, key, kind, builder) && builder.usable)(
        new JoinFilter(kind, builder.bounds, bitmapped(batches, key, kind, builder, held)),
      )

  /**
   * A filter with one bit for each key from the least to the greatest, for a build too large for
   * [[build]]'s other limits. It never takes more than [[WordsPerRow]] longs a build row.
   */
  private def exact(
      batches: Seq[ColumnBatch],
      key: Int,
      kind: ColumnKind,
      held: Reservation,
  ): Option[JoinFilter] =
    val columns = batches.iterator.filter(_.length > 0).flatMap(_.columns.lift(key)).toVector
    val ranges = columns.flatMap(KeyRanges.of)
    val low = ranges.foldLeft(Long.MaxValue)((least, range) => math.min(least, range.low))
    val high = ranges.foldLeft(Long.MinValue)((most, range) => math.max(most, range.high))
    val words = ((high - low) >>> 6) + 1L
    val rows = columns.iterator.map(_.length.toLong).sum
    Option
      .when(
        bitmapKind(kind) && ranges.nonEmpty && high - low >= 0L && words <= rows * WordsPerRow &&
          words <= MaxBitmapWords,
      )(bitsOf(columns, low, words.toInt, held))
      .flatten
      .map { bits =>
        // Integer keys are read from the bits. The one full block never drops a key.
        new JoinFilter(
          kind,
          Some(Bounds.Longs(low, high)),
          new ScanBloom(kind, Array(-1L), bits, low),
        )
      }

  private def bitmapKind(kind: ColumnKind): Boolean =
    kind == ColumnKind.Int32 || kind == ColumnKind.Int64 || kind == ColumnKind.Date

  private def bitmapped(
      batches: Seq[ColumnBatch],
      key: Int,
      kind: ColumnKind,
      builder: Builder,
      held: Reservation,
  ): ScanBloom =
    builder.bounds match
      case Some(Bounds.Longs(min, max))
          if bitmapKind(kind) && max - min >= 0L && max - min < (1L << 25) =>
        val words = ((max - min) >>> 6).toInt + 1
        bitsOf(batches.flatMap(_.columns.lift(key)).toVector, min, words, held)
          .fold(new ScanBloom(kind, builder.blocks))(new ScanBloom(kind, builder.blocks, _, min))
      case _ => new ScanBloom(kind, builder.blocks)

  /**
   * One bit for each present key, from `low` up; None for a column that is not int, long or date.
   */
  private def bitsOf(
      columns: Vector[Column],
      low: Long,
      words: Int,
      held: Reservation,
  ): Option[Array[Long]] =
    held.add(HeapArrays.bytes(words, 8))
    val bits = new Array[Long](words)
    val marked = columns.forall {
      case ints: Int32Column =>
        mark(bits, ints.validity.words, ints.length, low)(row => ints.values(row).toLong)
        true
      case days: DateColumn =>
        mark(bits, days.validity.words, days.length, low)(row => days.values(row).toLong)
        true
      case longs: Int64Column =>
        mark(bits, longs.validity.words, longs.length, low)(row => longs.values(row))
        true
      case _ => false
    }
    Option.when(marked)(bits)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private inline def mark(bits: Array[Long], words: Array[Long], rows: Int, low: Long)(
      inline key: Int => Long,
  ): Unit =
    var row = 0
    while row < rows do
      if Validity.isSet(words, row) then
        val at = key(row) - low
        bits((at >>> 6).toInt) |= 1L << (at & 63L)
      row += 1

  private def absorbBatches(
      batches: Seq[ColumnBatch],
      key: Int,
      kind: ColumnKind,
      builder: Builder,
  ): Boolean =
    val all: Array[ColumnBatch] = batches.toArray
    @tailrec def loop(index: Int): Boolean =
      if index >= all.length then true
      else if !absorbBatch(all(index), key, kind, builder) then false
      else loop(index + 1)
    loop(0)

  private def absorbBatch(
      batch: ColumnBatch,
      key: Int,
      kind: ColumnKind,
      builder: Builder,
  ): Boolean =
    if batch.length == 0 then true
    else
      batch.columns.lift(key) match
        case Some(column) =>
          (kind, column) match
            case (ColumnKind.Int32, typed: Int32Column) =>
              absorbInts(typed.values, typed.validity.words, typed.length, builder)
              true
            case (ColumnKind.Date, typed: DateColumn) =>
              absorbInts(typed.values, typed.validity.words, typed.length, builder)
              true
            case (ColumnKind.Int64, typed: Int64Column) =>
              absorbLongs(typed.values, typed.validity.words, typed.length, builder)
              true
            case (ColumnKind.Timestamp, typed: TimestampColumn) =>
              absorbLongs(typed.values, typed.validity.words, typed.length, builder)
              true
            case (ColumnKind.Time, typed: TimeColumn) =>
              absorbLongs(typed.values, typed.validity.words, typed.length, builder)
              true
            case (ColumnKind.Utf8, typed: DictUtf8Column) =>
              absorbUtf8(typed, builder)
              true
            case (ColumnKind.Binary, typed: BinaryColumn) =>
              absorbBinary(typed, builder)
              true
            case (ColumnKind.Uuid, typed: UuidColumn) =>
              absorbUuid(typed, builder)
              true
            case _ => false
        case None => false

  @tailrec
  private def absorbInts(
      values: Array[Int],
      words: Array[Long],
      length: Int,
      builder: Builder,
      row: Int = 0,
  ): Unit =
    if row < length then
      if Validity.isSet(words, row) then builder.addLong(values(row).toLong)
      absorbInts(values, words, length, builder, row + 1)

  @tailrec
  private def absorbLongs(
      values: Array[Long],
      words: Array[Long],
      length: Int,
      builder: Builder,
      row: Int = 0,
  ): Unit =
    if row < length then
      if Validity.isSet(words, row) then builder.addLong(values(row))
      absorbLongs(values, words, length, builder, row + 1)

  /** Each entry that a row uses counts once, so a repeated text makes one string. */
  private def absorbUtf8(source: DictUtf8Column, builder: Builder): Unit =
    val column = source.fitted(source.length)
    val seen = new Array[Boolean](column.texts.length)
    @tailrec def loop(row: Int): Unit =
      if row < column.length && builder.open then
        if Validity.isSet(column.validity.words, row) then
          val code = column.codes(row)
          if !seen(code) then
            seen(code) = true
            builder.addText(column.texts(code))
        loop(row + 1)
    loop(0)

  @tailrec
  private def absorbBinary(column: BinaryColumn, builder: Builder, row: Int = 0): Unit =
    if row < column.length then
      if Validity.isSet(column.validity.words, row) then
        val start = column.offsets(row)
        builder.addHash(hashBytes(column.bytes, start, column.offsets(row + 1) - start))
      absorbBinary(column, builder, row + 1)

  @tailrec
  private def absorbUuid(column: UuidColumn, builder: Builder, row: Int = 0): Unit =
    if row < column.length then
      if Validity.isSet(column.validity.words, row) then
        builder.addHash(hashUuid(column.msbs(row), column.lssbs(row)))
      absorbUuid(column, builder, row + 1)

  private final class Builder(val kind: ColumnKind, blockCount: Int, distinctSlots: Int):
    val blocks = new Array[Long](blockCount)
    private val minLong = Array(Long.MaxValue)
    private val maxLong = Array(Long.MinValue)
    private val minText = Array("")
    private val maxText = Array("")
    private val hasRange = Array(false)
    private val present = Array(0)
    private val distinctKeys = new Array[Long](distinctSlots)
    private val distinctUsed = new Array[Boolean](distinctSlots)
    private val distinctCount = Array(0)
    private val overflow = Array(false)

    /** False once there are too many keys for a filter. */
    def open: Boolean = !overflow(0)

    def usable: Boolean = present(0) > 0 && !overflow(0)

    def bounds: Option[Bounds] = kind match
      case ColumnKind.Binary | ColumnKind.Uuid => None
      case ColumnKind.Utf8 => Option.when(hasRange(0))(Bounds.Texts(minText(0), maxText(0)))
      case _ => Option.when(hasRange(0))(Bounds.Longs(minLong(0), maxLong(0)))

    def addLong(value: Long): Unit =
      if !hasRange(0) then
        hasRange(0) = true
        minLong(0) = value
        maxLong(0) = value
      else
        if value < minLong(0) then minLong(0) = value
        if value > maxLong(0) then maxLong(0) = value
      addHash(mix64(value))

    def addText(text: String): Unit =
      if !hasRange(0) then
        hasRange(0) = true
        minText(0) = text
        maxText(0) = text
      else
        if TextRule.compare(text, minText(0)) < 0 then minText(0) = text
        if TextRule.compare(text, maxText(0)) > 0 then maxText(0) = text
      addHash(hashString(text))

    def addHash(hash: Long): Unit =
      present(0) = present(0) + 1
      val block = blockIndex(hash, blockCount - 1)
      blocks(block) = blocks(block) | bitMask(hash)
      addDistinct(hash)

    private def addDistinct(hash: Long): Unit =
      if !overflow(0) then
        val slot = (hash ^ (hash >>> 32)).toInt & (distinctSlots - 1)
        if insertDistinct(hash, slot) then
          distinctCount(0) = distinctCount(0) + 1
          if distinctCount(0) > MaxDistinctKeys then overflow(0) = true

    @tailrec
    private def insertDistinct(hash: Long, slot: Int): Boolean =
      if !distinctUsed(slot) then
        distinctUsed(slot) = true
        distinctKeys(slot) = hash
        true
      else if distinctKeys(slot) == hash then false
      else insertDistinct(hash, (slot + 1) & (distinctSlots - 1))

  final class JoinFilter private[columnar] (
      val kind: ColumnKind,
      private val bounds: Option[Bounds],
      val scanBloom: ScanBloom,
  ):
    /** A conservative range hint for a source scan; `None` for keys with no ordered range. */
    def tablePredicate(columnName: String): Option[TablePredicate] =
      bounds.flatMap {
        case Bounds.Longs(min, max) =>
          for
            lower <- longCell(kind, min)
            upper <- longCell(kind, max)
          yield range(columnName, lower, upper, min == max)
        case Bounds.Texts(min, max) =>
          Some(range(columnName, Cell.Utf8(min), Cell.Utf8(max), min == max))
      }

    private def range(
        columnName: String,
        lower: Cell,
        upper: Cell,
        equal: Boolean,
    ): TablePredicate =
      if equal then TablePredicate.Compare(columnName, TableCompareOp.Eq, lower)
      else
        TablePredicate.And(
          TablePredicate.Compare(columnName, TableCompareOp.Ge, lower),
          TablePredicate.Compare(columnName, TableCompareOp.Le, upper),
        )

    private def longCell(kind: ColumnKind, value: Long): Option[Cell] = kind match
      case ColumnKind.Int32 => Some(Cell.Int32(value.toInt))
      case ColumnKind.Int64 => Some(Cell.Int64(value))
      case ColumnKind.Date => Some(Cell.Date(value.toInt))
      case ColumnKind.Timestamp => Some(Cell.Timestamp(value))
      case ColumnKind.Time => Some(Cell.Time(value))
      case _ => None

    /** Filters one probe batch at key ordinal `key`; null probe keys are kept. */
    def filterBatch(batch: ColumnBatch, key: Int): ColumnBatch =
      if batch.length == 0 then batch
      else
        batch.columns.lift(key) match
          case Some(column) =>
            val rows = new Array[Int](batch.length)
            val count = collect(column, rows)
            if count == batch.length then batch
            else
              val placeholders = new AbsentColumns(count)
              val columns = batch.columns.map { source =>
                if placeholders.isAllAbsent(source) then placeholders.column(source, count)
                else ColumnBatches.gather(source, rows, count, count)
              }
              new ColumnBatch(batch.schema, columns, count)
          case None => batch

    private def collect(column: Column, rows: Array[Int]): Int =
      (kind, column) match
        case (ColumnKind.Int32, typed: Int32Column) =>
          collectInts(typed.values, typed.validity.words, typed.length, rows, 0, 0)
        case (ColumnKind.Int64, typed: Int64Column) =>
          collectLongs(typed.values, typed.validity.words, typed.length, rows, 0, 0)
        case (ColumnKind.Date, typed: DateColumn) =>
          collectInts(typed.values, typed.validity.words, typed.length, rows, 0, 0)
        case (ColumnKind.Timestamp, typed: TimestampColumn) =>
          collectLongs(typed.values, typed.validity.words, typed.length, rows, 0, 0)
        case (ColumnKind.Time, typed: TimeColumn) =>
          collectLongs(typed.values, typed.validity.words, typed.length, rows, 0, 0)
        // Text that hardly repeats would need a string for each row. The join looks at its bytes.
        case (ColumnKind.Utf8, typed: DictUtf8Column)
            if typed.texts.length <= math.max(typed.length / 2, FewTexts) =>
          collectUtf8(typed, rows)
        case (ColumnKind.Binary, typed: BinaryColumn) => collectBinary(typed, rows, 0, 0)
        case (ColumnKind.Uuid, typed: UuidColumn) => collectUuid(typed, rows, 0, 0)
        case _ => copyAll(rows, 0, column.length)

    @tailrec
    private def copyAll(rows: Array[Int], row: Int, length: Int): Int =
      if row >= length then length
      else
        rows(row) = row
        copyAll(rows, row + 1, length)

    private def finish(dropped: Int, written: Int): Int =
      if dropped > 0 then
        val _ = droppedRows.addAndGet(dropped.toLong)
      written

    private def collectInts(
        values: Array[Int],
        words: Array[Long],
        length: Int,
        rows: Array[Int],
        rowStart: Int,
        writtenStart: Int,
    ): Int =
      val (low, high, bounded) = bounds match
        case Some(Bounds.Longs(min, max)) => (min, max, true)
        case _ => (0L, 0L, false)
      @tailrec def loop(row: Int, written: Int, dropped: Int): Int =
        if row >= length then finish(dropped, written)
        else if !Validity.isSet(words, row) then
          rows(written) = row
          loop(row + 1, written + 1, dropped)
        else
          val value = values(row).toLong
          if scanBloom.has(value) &&
            (!bounded || (value >= low && value <= high))
          then
            rows(written) = row
            loop(row + 1, written + 1, dropped)
          else loop(row + 1, written, dropped + 1)
      @tailrec def dense(row: Int, written: Int, dropped: Int): Int =
        if row >= length then finish(dropped, written)
        else
          val value = values(row).toLong
          if scanBloom.has(value) &&
            (!bounded || (value >= low && value <= high))
          then
            rows(written) = row
            dense(row + 1, written + 1, dropped)
          else dense(row + 1, written, dropped + 1)
      if Validity.livePresent(words, length) then dense(rowStart, writtenStart, 0)
      else loop(rowStart, writtenStart, 0)

    private def collectLongs(
        values: Array[Long],
        words: Array[Long],
        length: Int,
        rows: Array[Int],
        rowStart: Int,
        writtenStart: Int,
    ): Int =
      val (low, high, bounded) = bounds match
        case Some(Bounds.Longs(min, max)) => (min, max, true)
        case _ => (0L, 0L, false)
      @tailrec def loop(row: Int, written: Int, dropped: Int): Int =
        if row >= length then finish(dropped, written)
        else if !Validity.isSet(words, row) then
          rows(written) = row
          loop(row + 1, written + 1, dropped)
        else
          val value = values(row)
          if scanBloom.has(value) &&
            (!bounded || (value >= low && value <= high))
          then
            rows(written) = row
            loop(row + 1, written + 1, dropped)
          else loop(row + 1, written, dropped + 1)
      @tailrec def dense(row: Int, written: Int, dropped: Int): Int =
        if row >= length then finish(dropped, written)
        else
          val value = values(row)
          if scanBloom.has(value) &&
            (!bounded || (value >= low && value <= high))
          then
            rows(written) = row
            dense(row + 1, written + 1, dropped)
          else dense(row + 1, written, dropped + 1)
      if Validity.livePresent(words, length) then dense(rowStart, writtenStart, 0)
      else loop(rowStart, writtenStart, 0)

    /** Making this many strings costs nothing beside a batch. */
    private inline val FewTexts = 256

    private def collectUtf8(column: DictUtf8Column, rows: Array[Int]): Int =
      val dictionary = column.dictionary
      val keep = Array.tabulate(dictionary.length)(index => keepText(dictionary(index)))
      val codes = column.codes
      val words = column.validity.words
      @tailrec def loop(row: Int, written: Int, dropped: Int): Int =
        if row >= column.length then finish(dropped, written)
        else if !Validity.isSet(words, row) then
          rows(written) = row
          loop(row + 1, written + 1, dropped)
        else if keep(codes(row)) then
          rows(written) = row
          loop(row + 1, written + 1, dropped)
        else loop(row + 1, written, dropped + 1)
      loop(0, 0, 0)

    private def collectBinary(
        column: BinaryColumn,
        rows: Array[Int],
        rowStart: Int,
        writtenStart: Int,
    ): Int =
      val words = column.validity.words
      val offsets = column.offsets
      val bytes = column.bytes
      @tailrec def loop(row: Int, written: Int, dropped: Int): Int =
        if row >= column.length then finish(dropped, written)
        else if !Validity.isSet(words, row) then
          rows(written) = row
          loop(row + 1, written + 1, dropped)
        else
          val start = offsets(row)
          if scanBloom.mightContain(hashBytes(bytes, start, offsets(row + 1) - start)) then
            rows(written) = row
            loop(row + 1, written + 1, dropped)
          else loop(row + 1, written, dropped + 1)
      loop(rowStart, writtenStart, 0)

    private def collectUuid(
        column: UuidColumn,
        rows: Array[Int],
        rowStart: Int,
        writtenStart: Int,
    ): Int =
      val words = column.validity.words
      val msbs = column.msbs
      val lssbs = column.lssbs
      @tailrec def loop(row: Int, written: Int, dropped: Int): Int =
        if row >= column.length then finish(dropped, written)
        else if !Validity.isSet(words, row) then
          rows(written) = row
          loop(row + 1, written + 1, dropped)
        else if scanBloom.mightContain(hashUuid(msbs(row), lssbs(row))) then
          rows(written) = row
          loop(row + 1, written + 1, dropped)
        else loop(row + 1, written, dropped + 1)
      loop(rowStart, writtenStart, 0)

    private def keepText(text: String): Boolean =
      val inRange = bounds match
        case Some(Bounds.Texts(min, max)) =>
          TextRule.compare(text, min) >= 0 && TextRule.compare(text, max) <= 0
        case _ => true
      inRange && scanBloom.mightContain(hashString(text))

  private def blockIndex(hash: Long, mask: Int): Int = ScanBloom.blockIndex(hash, mask)

  private def bitMask(hash: Long): Long = ScanBloom.bitMask(hash)

  private def mix64(value: Long): Long = ScanBloom.mix64(value)

  private def hashUuid(msb: Long, lsb: Long): Long = ScanBloom.hashUuid(msb, lsb)

  private def hashString(text: String): Long = ScanBloom.hashString(text)

  private def hashBytes(bytes: Array[Byte], start: Int, length: Int): Long =
    ScanBloom.hashBytes(bytes, start, length)

end RuntimeFilter
