package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.core.internal.{DecimalRules, SortKey as OrderBy, TextRule}

/**
 * Global sort and limit of wide batches.
 *
 * Sort orders one or more int, long, double, decimal, string, binary, or uuid columns. The general
 * path reads each ordered row from the batch that holds it. A later key may descend. A null orders
 * after every present value, in both directions, and stays null. It does not order as zero or as
 * empty. Binary orders as unsigned bytes, shorter prefix first. Uuid orders the most significant
 * long as unsigned, then the least significant long as unsigned, the order DuckDB uses. A single
 * key whose every value is a present int uses the stable radix. A null, or a long that does not
 * fit in an int, stays on the comparison sort. The last key keeps the input index, and a
 * descending key does not reverse that index. The result is one batch. String dictionaries are
 * rebuilt, because codes belong to one batch. String order is
 * [[com.ewoodbury.scarlet.core.internal.TextRule.compare]], not dictionary code order. An
 * ascending sort of int pairs on column 0 with every key present is the typed sortByIntKey kernel
 * instead (see [[intPairs]]).
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideOrder:

  def sort(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      descending: Boolean,
      second: Option[Int] = None,
      secondDescending: Boolean = false,
  ): ColumnBatch =
    val keys = Vector(OrderBy(ordinal, descending)) ++
      second.toVector.map(next => OrderBy(next, secondDescending))
    sort(batches, keys)

  def sort(batches: Seq[ColumnBatch], keys: Vector[OrderBy]): ColumnBatch = sort(batches, keys, 1)

  def sort(batches: Seq[ColumnBatch], keys: Vector[OrderBy], parallelism: Int): ColumnBatch =
    require(batches.nonEmpty, "sort needs a batch")
    require(keys.nonEmpty, "sort needs a key")
    val indexed = batches.toIndexedSeq
    sameWidth(indexed)
    keys.foreach(key => requireSortable(indexed, key.ordinal))
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then atBatch(indexed, 0)
    else
      intPairs(indexed, keys, parallelism).getOrElse(gather(indexed, order(indexed, keys, total)))

  /**
   * One ascending key on column 0 of [Int32, Int32] batches whose every live key is present:
   * [[RankSplit]], the typed sortByIntKey kernel, sorts each batch as one run on up to parallelism
   * workers and merges the runs into one batch. Its order is (key, batch, row), the same stable
   * order as the radix here, and it moves the two columns without an index gather. A null value
   * stays null. RankSplit orders a null key as zero, so a null key stays here.
   */
  private def intPairs(
      batches: IndexedSeq[ColumnBatch],
      keys: Vector[OrderBy],
      parallelism: Int,
  ): Option[ColumnBatch] =
    val dense = keys == Vector(OrderBy(0, false)) && batches.forall { batch =>
      batch.schema == RankScatter.pairSchema && (batch.columns.headOption match
        case Some(ints: Int32Column) => Validity.livePresent(ints.validity, batch.length)
        case _ => false)
    }
    if dense then RankSplit.sortAndSplit(batches.toVector, 1, math.max(parallelism, 1)).headOption
    else None

  /**
   * The first `count` rows of [[sort]], without sorting the rest. Each batch keeps a bounded heap
   * of its `count` best rows under the same compare, input index last, on up to `parallelism`
   * workers. Only those rows are copied. When several batches contribute more than `count` rows, a
   * second heap of size `count` keeps the global survivors, and only that heap is [[sort]]ed. Ties
   * still keep input order. A `count` that covers every row is [[sort]].
   */
  def top(
      batches: Seq[ColumnBatch],
      keys: Vector[OrderBy],
      count: Int,
      parallelism: Int,
  ): ColumnBatch =
    require(batches.nonEmpty, "sort needs a batch")
    require(keys.nonEmpty, "sort needs a key")
    require(count >= 0, "limit must not be negative")
    val indexed = batches.toIndexedSeq
    sameWidth(indexed)
    keys.foreach(key => requireSortable(indexed, key.ordinal))
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    if count >= total then sort(indexed, keys)
    else
      val starts = indexed.scanLeft(0)(_ + _.length)
      val leadKey = keys.headOption.getOrElse(
        throw new IllegalArgumentException("sort needs at least one key"),
      )
      val kept = MorselScheduler
        .map(indexed.zip(starts).toVector, parallelism) { (_, entry) =>
          val (batch, startOffset) = entry
          val local = IndexedSeq(batch)
          val rows =
            if keys.length == 1 &&
              columnAt(batch, leadKey.ordinal).logicalType == LogicalType.Utf8Dict
            then textTop(batch, leadKey.ordinal, leadKey.descending, count)
            else
              def keyOf(key: OrderBy) =
                sortKey(local, key.ordinal, key.descending, batch.length)
              val lead = keyOf(leadKey)
              // Later keys only break a tie on the lead, so they are read on the first tie.
              lazy val extracted = (lead +: keys.drop(1).map(keyOf)).toArray
              def before(left: Int, right: Int): Boolean =
                val cmp = compareKeys(extracted, left, right)
                if cmp != 0 then cmp < 0 else left < right
              /* An int or long lead ranks rows in the shared heap; text and others keep main's
               * heap. */
              lead match
                case number: SortKey.Number =>
                  rankedTop(batch.length, count, number, keys.sizeIs == 1, before)
                case _ => heapTop(batch.length, count, before)
          rows.map(_ + startOffset)
        }
        .flatten
        .toArray
      val candidates = picked(indexed, kept.sorted)
      // The per-batch heaps can keep `count` rows each. Order only the global `count`.
      if candidates.length > count then top(Seq(candidates), keys, count, 1)
      else limit(Seq(sort(Seq(candidates), keys)), count)

  /** Up to `count` best rows of `[0, until)` under `before`, in no order. */
  private def heapTop(
      until: Int,
      count: Int,
      before: (Int, Int) => Boolean,
  ): Array[Int] =
    val heap = new RowHeap(count, before)
    var row = 0
    while row < until do
      heap.offer(row)
      row += 1
    heap.kept

  /**
   * Each row's rank is its lead value in the key's direction, nulls last, so most rows lose to the
   * root on that alone and sift compares read no column. When the lead is the `only` key, a row
   * that ties with the root loses too, as it comes later.
   */
  private def rankedTop(
      until: Int,
      count: Int,
      lead: SortKey.Number,
      only: Boolean,
      before: (Int, Int) => Boolean,
  ): Array[Int] =
    val heap = new RowHeap(count, before)
    var bar = Long.MaxValue
    var row = 0
    while row < until do
      val rank =
        if !lead.present(row) then Long.MaxValue
        else if lead.descending then ~lead.values(row)
        else lead.values(row)
      if rank <= bar then
        heap.offer(row, rank)
        if heap.full then
          val worst = heap.worst
          bar = if only && worst > Long.MinValue then worst - 1L else worst
      row += 1
    heap.kept

  /**
   * Text-lead top-k: rank the dictionary once, then each row's unique rank is its dictionary rank
   * plus its row index, so the heap compares longs and ties keep input order. Nulls rank last.
   */
  private def textTop(
      batch: ColumnBatch,
      ordinal: Int,
      descending: Boolean,
      count: Int,
  ): Array[Int] =
    val column = columnAt(batch, ordinal) match
      case texts: DictUtf8Column => texts
      case other =>
        throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
    val fitted = column.fitted(batch.length)
    val dictionary = fitted.dictionary
    val order = DictCode.rank(dictionary)
    val codes = fitted.codes
    val words = fitted.validity.words
    val rows = batch.length
    val size = dictionary.length
    val heap = new RowHeap(count, (left, right) => left < right)
    var bar = Long.MaxValue
    var row = 0
    while row < rows do
      val rank =
        if Validity.isSet(words, row) then
          val code = codes(row)
          val ascending = order(code)
          (if descending then size - 1 - ascending else ascending).toLong
        else size.toLong
      val unique = (rank << 32) | row.toLong
      if unique <= bar then
        heap.offer(row, unique)
        if heap.full then bar = heap.worst
      row += 1
    heap.kept

  /**
   * The `count` best rows offered, in no order. Each row comes with a rank, smaller first, that
   * agrees with `before` wherever two ranks differ; equal ranks fall to `before`. The ranks sit
   * next to the kept rows, so most compares read no source column. A max-heap: the root is the
   * worst row kept. The one bounded heap behind [[top]] and the typed int-pair take.
   */
  private[scarlet] final class RowHeap(count: Int, before: (Int, Int) => Boolean):
    private val rows = new Array[Int](count)
    private val ranks = new Array[Long](count)
    private var size = 0

    def full: Boolean = size == count && count > 0

    /** The root's rank. Read it only when [[full]]. */
    def worst: Long = ranks(0)

    /** Small, so even the first compiled tier inlines the common reject into the caller's loop. */
    def offer(row: Int, rank: Long): Unit =
      if size < count || count > 0 && rank <= ranks(0) then place(row, rank)

    /** Offer a row with no rank; `before` alone decides its place. */
    def offer(row: Int): Unit =
      if size < count || count > 0 && before(row, rows(0)) then
        if size < count then insert(row, 0L)
        else replaceRoot(row, 0L)

    private def place(row: Int, rank: Long): Unit =
      if size < count then insert(row, rank)
      else if rank < ranks(0) || before(row, rows(0)) then replaceRoot(row, rank)

    private def insert(row: Int, rank: Long): Unit =
      rows(size) = row
      ranks(size) = rank
      size += 1
      var at = size - 1
      while at > 0 && worse(at, (at - 1) / 2) do
        swap(at, (at - 1) / 2)
        at = (at - 1) / 2

    private def replaceRoot(row: Int, rank: Long): Unit =
      rows(0) = row
      ranks(0) = rank
      var at = 0
      var done = false
      while !done do
        val left = at * 2 + 1
        val right = left + 1
        var worst = at
        if left < size && worse(left, worst) then worst = left
        if right < size && worse(right, worst) then worst = right
        if worst == at then done = true
        else
          swap(at, worst)
          at = worst

    def kept: Array[Int] = java.util.Arrays.copyOf(rows, size)

    /** The ranks of [[kept]], in the same order. */
    def ranked: Array[Long] = java.util.Arrays.copyOf(ranks, size)

    /** Slot `a` holds a worse row than slot `b`. */
    private def worse(a: Int, b: Int): Boolean =
      ranks(a) > ranks(b) || ranks(a) == ranks(b) && before(rows(b), rows(a))

    private def swap(a: Int, b: Int): Unit =
      val row = rows(a)
      rows(a) = rows(b)
      rows(b) = row
      val rank = ranks(a)
      ranks(a) = ranks(b)
      ranks(b) = rank

  /** Rows `ascending` of the batches read as one, in that order. Only those rows are copied. */
  private def picked(batches: IndexedSeq[ColumnBatch], ascending: Array[Int]): ColumnBatch =
    val (_, _, small) = batches.foldLeft((0, 0, Vector.empty[ColumnBatch])) {
      case ((start, next, acc), batch) =>
        val end = start + batch.length
        var stop = next
        while stop < ascending.length && ascending(stop) < end do stop += 1
        val nextAcc =
          if stop > next then
            val rows = ascending.slice(next, stop).map(_ - start)
            val columns =
              batch.columns.map(ColumnBatches.gather(_, rows, rows.length, rows.length))
            acc :+ new ColumnBatch(batch.schema, columns, rows.length)
          else acc
        (end, stop, nextAcc)
    }
    if small.isEmpty then gather(batches.take(1), Array.empty[Int])
    else ColumnBatches.compactDictionaries(ColumnBatches.concat(small))

  def limit(batches: Seq[ColumnBatch], count: Int, skip: Int = 0): ColumnBatch =
    require(count >= 0, "limit must not be negative")
    require(skip >= 0, "offset must not be negative")
    require(batches.nonEmpty, "limit needs a batch")
    val indexed = batches.toIndexedSeq
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    val start = if skip < total then skip else total
    val rest = total - start
    val kept = if count < rest then count else rest
    val head = atBatch(indexed, 0)
    if skip == 0 && kept == head.length && indexed.size == 1 then head
    else
      val order = new Array[Int](kept)
      var slot = 0
      while slot < kept do
        order(slot) = start + slot
        slot += 1
      gather(indexed, order)

  private def keysOf(
      batches: IndexedSeq[ColumnBatch],
      ordinal: Int,
      total: Int,
  ): (Array[Long], Array[Boolean]) =
    val keys = new Array[Long](total)
    val present = new Array[Boolean](total)
    var batch = 0
    var at = 0
    while batch < batches.size do
      val column = columnAt(atBatch(batches, batch), ordinal)
      val length = atBatch(batches, batch).length
      column match
        case ints: Int32Column =>
          var row = 0
          while row < length do
            if ints.isValid(row) then
              keys(at) = ints.values(row).toLong
              present(at) = true
            at += 1
            row += 1
        case longs: Int64Column =>
          var row = 0
          while row < length do
            if longs.isValid(row) then
              keys(at) = longs.values(row)
              present(at) = true
            at += 1
            row += 1
        case dates: DateColumn =>
          var row = 0
          while row < length do
            if dates.isValid(row) then
              keys(at) = dates.values(row).toLong
              present(at) = true
            at += 1
            row += 1
        case stamps: TimestampColumn =>
          var row = 0
          while row < length do
            if stamps.isValid(row) then
              keys(at) = stamps.values(row)
              present(at) = true
            at += 1
            row += 1
        case times: TimeColumn =>
          var row = 0
          while row < length do
            if times.isValid(row) then
              keys(at) = times.values(row)
              present(at) = true
            at += 1
            row += 1
        case other =>
          throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
      batch += 1
    (keys, present)

  private def orderOf(
      keys: Array[Long],
      present: Array[Boolean],
      descending: Boolean,
  ): Array[Int] =
    radixInts(keys, present, descending).getOrElse(compareInts(keys, present, descending))

  /** Stable int radix. [[None]] when a null or a non-int long must use [[compareInts]]. */
  private def radixInts(
      keys: Array[Long],
      present: Array[Boolean],
      descending: Boolean,
  ): Option[Array[Int]] =
    val rows = keys.length
    val packed = new Array[Int](rows)
    if !packInts(keys, present, descending, packed) then None
    else
      val order = new Array[Int](rows)
      var index = 0
      while index < rows do
        order(index) = index
        index += 1
      IntIndexSort.sort(packed, Validity.allValid(rows).words, order)
      Some(order)

  private def packInts(
      keys: Array[Long],
      present: Array[Boolean],
      descending: Boolean,
      packed: Array[Int],
  ): Boolean =
    val rows = keys.length
    var index = 0
    var fits = true
    while index < rows && fits do
      if !present(index) then fits = false
      else
        val key = keys(index)
        if key > Int.MaxValue || key < Int.MinValue then fits = false
        else
          val asInt = key.toInt
          packed(index) = if descending then ~asInt else asInt
      index += 1
    fits

  private def compareInts(
      keys: Array[Long],
      present: Array[Boolean],
      descending: Boolean,
  ): Array[Int] =
    sortIndices(
      keys.length,
      new IndexOrder:
        def before(left: Int, right: Int): Boolean =
          val cmp = placed(
            present(left),
            present(right),
            java.lang.Long.compare(keys(left), keys(right)),
            descending,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  private def textsOf(
      batches: IndexedSeq[ColumnBatch],
      ordinal: Int,
      total: Int,
  ): (Array[String], Array[Boolean]) =
    val keys = new Array[String](total)
    val present = new Array[Boolean](total)
    var batch = 0
    var at = 0
    while batch < batches.size do
      val column = columnAt(atBatch(batches, batch), ordinal)
      val length = atBatch(batches, batch).length
      column match
        case texts: DictUtf8Column =>
          var row = 0
          while row < length do
            if texts.isValid(row) then
              keys(at) = texts.texts(texts.codes(row))
              present(at) = true
            else keys(at) = ""
            at += 1
            row += 1
        case other =>
          throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
      batch += 1
    (keys, present)

  private def order(
      batches: IndexedSeq[ColumnBatch],
      keys: Vector[OrderBy],
      total: Int,
  ): Array[Int] =
    val extracted = keys.map(key => sortKey(batches, key.ordinal, key.descending, total)).toArray
    orderOfKeys(extracted)

  private def orderOfKey(key: SortKey): Array[Int] = key match
    case SortKey.Number(values, present, descending) => orderOf(values, present, descending)
    case SortKey.Text(values, present, descending) => orderOfText(values, present, descending)
    case SortKey.Real(values, present, descending) => orderOfDouble(values, present, descending)
    case SortKey.Decimal(values, scale, present, descending) =>
      orderOfDecimal(values, scale, present, descending)
    case SortKey.Binary(offsets, bytes, present, descending) =>
      orderOfBinary(offsets, bytes, present, descending)
    case SortKey.Uuid(msbs, lssbs, present, descending) =>
      orderOfUuid(msbs, lssbs, present, descending)

  private def orderOfKeys(keys: Array[SortKey]): Array[Int] =
    if keys.length == 1 then orderOfKey(keys(0))
    else if keyLength(keys(0)) < RadixRows then compareKeyOrder(keys)
    else radixKeys(keys).getOrElse(compareKeyOrder(keys))

  /**
   * Fewest rows for the multi-key radix. Each of its passes clears and scans 65536 buckets, which
   * costs more than a compare sort of a top's few winners.
   */
  private val RadixRows = 1 << 15

  /**
   * Stable int radix passes, last key first, so each pass keeps the order of the keys after it.
   * [[None]] when a key is not a fully present int, or a long outside int.
   */
  private def radixKeys(keys: Array[SortKey]): Option[Array[Int]] =
    val rows = keyLength(keys(0))
    val packed = keys.iterator
      .map {
        case SortKey.Number(values, present, descending) =>
          val out = new Array[Int](rows)
          Option.when(packInts(values, present, descending, out))(out)
        case _ => None
      }
      .takeWhile(_.isDefined)
      .flatten
      .toVector
    Option.when(packed.length == keys.length) {
      val order = Array.range(0, rows)
      val words = Validity.allValid(rows).words
      packed.reverseIterator.foreach(IntIndexSort.sort(_, words, order))
      order
    }

  private def compareKeyOrder(keys: Array[SortKey]): Array[Int] =
    sortIndices(
      keyLength(keys(0)),
      new IndexOrder:
        def before(left: Int, right: Int): Boolean =
          val cmp = compareKeys(keys, left, right)
          if cmp != 0 then cmp < 0 else left < right,
    )

  private def compareKeys(keys: Array[SortKey], left: Int, right: Int): Int =
    var i = 0
    var cmp = 0
    while i < keys.length && cmp == 0 do
      cmp = keyCompare(keys(i), left, right)
      i += 1
    cmp

  private def sortKey(
      batches: IndexedSeq[ColumnBatch],
      ordinal: Int,
      descending: Boolean,
      total: Int,
  ): SortKey =
    columnAt(atBatch(batches, 0), ordinal).logicalType match
      case LogicalType.Int32 | LogicalType.Int64 | LogicalType.Date | LogicalType.Timestamp |
          LogicalType.Time =>
        val (values, present) = keysOf(batches, ordinal, total)
        SortKey.Number(values, present, descending)
      case LogicalType.Utf8Dict =>
        val (values, present) = textsOf(batches, ordinal, total)
        SortKey.Text(values, present, descending)
      case LogicalType.Float64 =>
        val (values, present) = doublesOf(batches, ordinal, total)
        SortKey.Real(values, present, descending)
      case LogicalType.Decimal(_, _)
          if Decimal128.anyWide(batches.map(columnAt(_, ordinal))) =>
        val (highs, lows, present) = Decimal128.sortWords(batches.map(columnAt(_, ordinal)), total)
        SortKey.Uuid(highs, lows, present, descending)
      case LogicalType.Decimal(_, _) =>
        val (values, scale, present) = decimalsOf(batches, ordinal, total)
        SortKey.Decimal(values, scale, present, descending)
      case LogicalType.Binary =>
        val (offsets, bytes, present) = binariesOf(batches, ordinal, total)
        SortKey.Binary(offsets, bytes, present, descending)
      case LogicalType.Uuid =>
        val (msbs, lssbs, present) = uuidsOf(batches, ordinal, total)
        SortKey.Uuid(msbs, lssbs, present, descending)
      case other =>
        throw new IllegalArgumentException(s"sort column $ordinal is $other")

  private def doublesOf(
      batches: IndexedSeq[ColumnBatch],
      ordinal: Int,
      total: Int,
  ): (Array[Double], Array[Boolean]) =
    val keys = new Array[Double](total)
    val present = new Array[Boolean](total)
    var batch = 0
    var at = 0
    while batch < batches.size do
      val column = columnAt(atBatch(batches, batch), ordinal)
      val length = atBatch(batches, batch).length
      column match
        case doubles: Float64Column =>
          var row = 0
          while row < length do
            if doubles.isValid(row) then
              keys(at) = doubles.values(row)
              present(at) = true
            at += 1
            row += 1
        case other =>
          throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
      batch += 1
    (keys, present)

  private def decimalsOf(
      batches: IndexedSeq[ColumnBatch],
      ordinal: Int,
      total: Int,
  ): (Array[Long], Int, Array[Boolean]) =
    val first = columnAt(atBatch(batches, 0), ordinal) match
      case column: DecimalColumn => column
      case other =>
        throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
    val scale = first.scale
    val keys = new Array[Long](total)
    val present = new Array[Boolean](total)
    var batch = 0
    var at = 0
    while batch < batches.size do
      val column = columnAt(atBatch(batches, batch), ordinal)
      val length = atBatch(batches, batch).length
      column match
        case decimals: DecimalColumn if decimals.scale == scale =>
          var row = 0
          while row < length do
            if decimals.isValid(row) then
              keys(at) = decimals.values(row)
              present(at) = true
            at += 1
            row += 1
        case other =>
          throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
      batch += 1
    (keys, scale, present)

  private def binariesOf(
      batches: IndexedSeq[ColumnBatch],
      ordinal: Int,
      total: Int,
  ): (Array[Int], Array[Byte], Array[Boolean]) =
    val offsets = new Array[Int](total + 1)
    val present = new Array[Boolean](total)
    var at = 0
    var size = 0
    var batch = 0
    while batch < batches.size do
      val column = columnAt(atBatch(batches, batch), ordinal)
      val length = atBatch(batches, batch).length
      column match
        case binaries: BinaryColumn =>
          var row = 0
          while row < length do
            if binaries.isValid(row) then
              present(at) = true
              size += binaries.offsets(row + 1) - binaries.offsets(row)
            offsets(at + 1) = size
            at += 1
            row += 1
        case other =>
          throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
      batch += 1
    val bytes = new Array[Byte](size)
    at = 0
    batch = 0
    while batch < batches.size do
      val column = columnAt(atBatch(batches, batch), ordinal)
      val length = atBatch(batches, batch).length
      column match
        case binaries: BinaryColumn =>
          var row = 0
          while row < length do
            if present(at) then
              val chunk = offsets(at + 1) - offsets(at)
              System.arraycopy(binaries.bytes, binaries.offsets(row), bytes, offsets(at), chunk)
            at += 1
            row += 1
        case _ => ()
      batch += 1
    (offsets, bytes, present)

  private def uuidsOf(
      batches: IndexedSeq[ColumnBatch],
      ordinal: Int,
      total: Int,
  ): (Array[Long], Array[Long], Array[Boolean]) =
    val msbs = new Array[Long](total)
    val lssbs = new Array[Long](total)
    val present = new Array[Boolean](total)
    var batch = 0
    var at = 0
    while batch < batches.size do
      val column = columnAt(atBatch(batches, batch), ordinal)
      val length = atBatch(batches, batch).length
      column match
        case uuids: UuidColumn =>
          var row = 0
          while row < length do
            if uuids.isValid(row) then
              msbs(at) = uuids.msbs(row)
              lssbs(at) = uuids.lssbs(row)
              present(at) = true
            at += 1
            row += 1
        case other =>
          throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
      batch += 1
    (msbs, lssbs, present)

  /** A missing key sorts after a present key. Descending flips only the present values. */
  private def placed(
      leftPresent: Boolean,
      rightPresent: Boolean,
      compare: Int,
      descending: Boolean,
  ): Int =
    if leftPresent != rightPresent then if leftPresent then -1 else 1
    else if descending then -compare
    else compare

  private def keyCompare(key: SortKey, left: Int, right: Int): Int = key match
    case SortKey.Number(values, present, descending) =>
      placed(
        present(left),
        present(right),
        java.lang.Long.compare(values(left), values(right)),
        descending,
      )
    case SortKey.Text(values, present, descending) =>
      placed(
        present(left),
        present(right),
        TextRule.compare(values(left), values(right)),
        descending,
      )
    case SortKey.Real(values, present, descending) =>
      placed(
        present(left),
        present(right),
        java.lang.Double.compare(values(left), values(right)),
        descending,
      )
    case SortKey.Decimal(values, scale, present, descending) =>
      placed(
        present(left),
        present(right),
        DecimalRules.compare(values(left), scale, values(right), scale),
        descending,
      )
    case SortKey.Binary(offsets, bytes, present, descending) =>
      placed(
        present(left),
        present(right),
        BinaryKey.compareBinary(
          bytes,
          offsets(left),
          offsets(left + 1),
          bytes,
          offsets(right),
          offsets(right + 1),
        ),
        descending,
      )
    case SortKey.Uuid(msbs, lssbs, present, descending) =>
      placed(
        present(left),
        present(right),
        BinaryKey.compareUuid(msbs(left), lssbs(left), msbs(right), lssbs(right)),
        descending,
      )

  private def keyLength(key: SortKey): Int = key match
    case SortKey.Number(values, _, _) => values.length
    case SortKey.Text(values, _, _) => values.length
    case SortKey.Real(values, _, _) => values.length
    case SortKey.Decimal(values, _, _, _) => values.length
    case SortKey.Binary(_, _, present, _) => present.length
    case SortKey.Uuid(_, _, present, _) => present.length

  private def requireSortable(batches: IndexedSeq[ColumnBatch], ordinal: Int): Unit =
    columnAt(atBatch(batches, 0), ordinal).logicalType match
      case LogicalType.Int32 | LogicalType.Int64 | LogicalType.Float64 | LogicalType.Utf8Dict |
          LogicalType.Decimal(_, _) | LogicalType.Date | LogicalType.Timestamp | LogicalType.Time |
          LogicalType.Binary | LogicalType.Uuid =>
        ()
      case other =>
        throw new IllegalArgumentException(s"sort column $ordinal is $other")

  private enum SortKey:
    case Number(values: Array[Long], present: Array[Boolean], descending: Boolean)
    case Text(values: Array[String], present: Array[Boolean], descending: Boolean)
    case Real(values: Array[scala.Double], present: Array[Boolean], descending: Boolean)
    case Decimal(
        values: Array[Long],
        scale: Int,
        present: Array[Boolean],
        descending: Boolean,
    )
    case Binary(
        offsets: Array[Int],
        bytes: Array[Byte],
        present: Array[Boolean],
        descending: Boolean,
    )
    case Uuid(
        msbs: Array[Long],
        lssbs: Array[Long],
        present: Array[Boolean],
        descending: Boolean,
    )

  private def orderOfDouble(
      keys: Array[Double],
      present: Array[Boolean],
      descending: Boolean,
  ): Array[Int] =
    sortIndices(
      keys.length,
      new IndexOrder:
        def before(left: Int, right: Int): Boolean =
          val cmp = placed(
            present(left),
            present(right),
            java.lang.Double.compare(keys(left), keys(right)),
            descending,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  private def orderOfDecimal(
      keys: Array[Long],
      scale: Int,
      present: Array[Boolean],
      descending: Boolean,
  ): Array[Int] =
    sortIndices(
      keys.length,
      new IndexOrder:
        def before(left: Int, right: Int): Boolean =
          val cmp = placed(
            present(left),
            present(right),
            DecimalRules.compare(keys(left), scale, keys(right), scale),
            descending,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  private def orderOfBinary(
      offsets: Array[Int],
      bytes: Array[Byte],
      present: Array[Boolean],
      descending: Boolean,
  ): Array[Int] =
    sortIndices(
      present.length,
      new IndexOrder:
        def before(left: Int, right: Int): Boolean =
          val cmp = placed(
            present(left),
            present(right),
            BinaryKey.compareBinary(
              bytes,
              offsets(left),
              offsets(left + 1),
              bytes,
              offsets(right),
              offsets(right + 1),
            ),
            descending,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  private def orderOfUuid(
      msbs: Array[Long],
      lssbs: Array[Long],
      present: Array[Boolean],
      descending: Boolean,
  ): Array[Int] =
    sortIndices(
      present.length,
      new IndexOrder:
        def before(left: Int, right: Int): Boolean =
          val cmp = placed(
            present(left),
            present(right),
            BinaryKey.compareUuid(msbs(left), lssbs(left), msbs(right), lssbs(right)),
            descending,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  private def orderOfText(
      keys: Array[String],
      present: Array[Boolean],
      descending: Boolean,
  ): Array[Int] =
    sortIndices(
      keys.length,
      new IndexOrder:
        def before(left: Int, right: Int): Boolean =
          val cmp = placed(
            present(left),
            present(right),
            TextRule.compare(keys(left), keys(right)),
            descending,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  /** Orders row indexes. `before` is a strict total order, including the input index. */
  private abstract class IndexOrder:
    def before(left: Int, right: Int): Boolean

  private def sortIndices(length: Int, orderBy: IndexOrder): Array[Int] =
    val order = new Array[Int](length)
    var index = 0
    while index < length do
      order(index) = index
      index += 1
    if length < 2 then order
    else
      val scratch = new Array[Int](length)
      var width = 1
      var src = order
      var dst = scratch
      var swapped = false
      while width < length do
        var start = 0
        while start < length do
          val mid = math.min(start + width, length)
          val end = math.min(start + width + width, length)
          var left = start
          var right = mid
          var out = start
          while out < end do
            val takeLeft =
              if right == end then true
              else if left == mid then false
              else orderBy.before(src(left), src(right))
            if takeLeft then
              dst(out) = src(left)
              left += 1
            else
              dst(out) = src(right)
              right += 1
            out += 1
          start = end
        val swap = src
        src = dst
        dst = swap
        swapped = !swapped
        width += width
      if swapped then System.arraycopy(src, 0, order, 0, length)
      order

  /**
   * Rows `order` of the batches read as one, in that order. Each index is a row of the
   * concatenation, and the copy reads that batch directly. String dictionaries keep only the
   * strings the gathered rows use.
   */
  private[columnar] def gather(batches: IndexedSeq[ColumnBatch], order: Array[Int]): ColumnBatch =
    val count = order.length
    val head = atBatch(batches, 0)
    val columns =
      if batches.size == 1 then
        head.columns.map(column => ColumnBatches.gather(column, order, count, count))
      else
        agree(batches)
        val starts = prefixes(batches)
        head.columns.indices.toVector.map(ordinal => taken(batches, starts, ordinal, order))
    ColumnBatches.compactDictionaries(new ColumnBatch(head.schema, columns, count))

  /** Prefix start of each batch, so a global row maps to one batch and one local row. */
  private def prefixes(batches: IndexedSeq[ColumnBatch]): Array[Int] =
    val starts = new Array[Int](batches.size)
    var index = 0
    var at = 0
    while index < batches.size do
      starts(index) = at
      at += atBatch(batches, index).length
      index += 1
    starts

  /** Rightmost batch whose prefix start is at or before `row`. Starts are non-decreasing. */
  private def batchOf(starts: Array[Int], row: Int): Int =
    var lo = 0
    var hi = starts.length
    while lo + 1 < hi do
      val mid = (lo + hi) >>> 1
      if starts(mid) <= row then lo = mid else hi = mid
    lo

  private def agree(batches: IndexedSeq[ColumnBatch]): Unit =
    val schema = atBatch(batches, 0).schema
    var index = 1
    while index < batches.size do
      val other = atBatch(batches, index).schema
      if !schema.iterator.sameElements(other.iterator) then
        throw new IllegalArgumentException("sort batches disagree on schema")
      index += 1

  /** One output column. A null slot stays zero. A present bool is stored as 0 or 1. */
  private def taken(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  ): Column =
    val count = order.length
    columnAt(atBatch(batches, 0), ordinal) match
      case _: Int32Column =>
        val values = new Array[Int](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: Int32Column => values(slot) = source.values(local)
              case _ => disagree()
        }
        Int32Column.of(values, validity, count)
      case _: Int64Column =>
        val values = new Array[Long](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: Int64Column => values(slot) = source.values(local)
              case _ => disagree()
        }
        Int64Column.of(values, validity, count)
      case _: Float64Column =>
        val values = new Array[Double](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: Float64Column => values(slot) = source.values(local)
              case _ => disagree()
        }
        Float64Column.of(values, validity, count)
      case _: Float32Column =>
        val values = new Array[Float](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: Float32Column => values(slot) = source.values(local)
              case _ => disagree()
        }
        Float32Column.of(values, validity, count)
      case _: BoolColumn =>
        val values = new Array[Byte](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: BoolColumn =>
                val bit = source.values(local).toInt
                values(slot) = if bit != 0 then 1.toByte else 0.toByte
              case _ => disagree()
        }
        BoolColumn.of(values, validity, count)
      case _: DateColumn =>
        val values = new Array[Int](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: DateColumn => values(slot) = source.values(local)
              case _ => disagree()
        }
        DateColumn.of(values, validity, count)
      case _: TimestampColumn =>
        val values = new Array[Long](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: TimestampColumn => values(slot) = source.values(local)
              case _ => disagree()
        }
        TimestampColumn.of(values, validity, count)
      case _: TimeColumn =>
        val values = new Array[Long](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: TimeColumn => values(slot) = source.values(local)
              case _ => disagree()
        }
        TimeColumn.of(values, validity, count)
      case first: DecimalColumn if Decimal128.anyWide(batches.map(columnAt(_, ordinal))) =>
        val (highs, lows) = (new Array[Long](count), new Array[Long](count))
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: DecimalColumn =>
                highs(slot) = source.highAt(local)
                lows(slot) = source.lows(local)
              case _ => disagree()
        }
        Decimal128.column(first.precision, first.scale, highs, lows, validity, count)
      case first: DecimalColumn =>
        val values = new Array[Long](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: DecimalColumn => values(slot) = source.values(local)
              case _ => disagree()
        }
        DecimalColumn.trusted(first.precision, first.scale, values, validity, count)
      case _: DictUtf8Column =>
        val codes = new Array[Int](count)
        val words = DictUtf8Column.Words.empty
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: DictUtf8Column =>
                val code = source.codes(local)
                codes(slot) = words.intern(
                  source.texts,
                  code,
                  DictUtf8Column.hashAt(source.hashesFor(count), source.texts, code),
                )
              case _ => disagree()
        }
        words.column(codes, validity, count)
      case _: UuidColumn =>
        val msbs = new Array[Long](count)
        val lsbs = new Array[Long](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: UuidColumn =>
                msbs(slot) = source.msbs(local)
                lsbs(slot) = source.lssbs(local)
              case _ => disagree()
        }
        UuidColumn.of(msbs, lsbs, validity, count)
      case _: BinaryColumn =>
        val offsets = new Array[Int](count + 1)
        var bytes = 0
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          column match
            case source: BinaryColumn =>
              val size =
                if valid then source.offsets(local + 1) - source.offsets(local) else 0
              bytes += size
              offsets(slot + 1) = bytes
            case _ => disagree()
        }
        val copied = new Array[Byte](bytes)
        var write = 0
        val again = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: BinaryColumn =>
                val size = offsets(slot + 1) - offsets(slot)
                System.arraycopy(source.bytes, source.offsets(local), copied, write, size)
                write += size
              case _ => disagree()
        }
        if again.capacity != count then disagree()
        BinaryColumn.of(offsets, copied, validity, count)

  /**
   * Walks `order`. `use` sees the output slot, the source column, the local row, and whether that
   * row is present. The returned bitmap has one bit per output row.
   */
  private def each(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  )(use: (Int, Column, Int, Boolean) => Unit): Validity =
    val count = order.length
    val words = Validity.allocate(count)
    var slot = 0
    var word = 0L
    var wordAt = 0
    while slot < count do
      val global = order(slot)
      val batch = batchOf(starts, global)
      val local = global - starts(batch)
      val column = columnAt(atBatch(batches, batch), ordinal)
      val valid = column.isValid(local)
      use(slot, column, local, valid)
      if valid then word |= 1L << (slot & 63)
      if (slot & 63) == 63 then
        words(wordAt) = word
        word = 0L
        wordAt += 1
      slot += 1
    if (count & 63) != 0 then words(wordAt) = word
    Validity.fromWords(words, count)

  private def disagree(): Nothing =
    throw new IllegalArgumentException("sort batches disagree on schema")

  private def sameWidth(batches: IndexedSeq[ColumnBatch]): Unit =
    val width = atBatch(batches, 0).columns.size
    var index = 1
    while index < batches.size do
      if atBatch(batches, index).columns.size != width then
        throw new IllegalArgumentException("sort batches have different widths")
      index += 1

  private def atBatch(batches: IndexedSeq[ColumnBatch], index: Int): ColumnBatch =
    batches.lift(index).getOrElse {
      throw new IllegalArgumentException(s"batch $index outside ${batches.size}")
    }

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columns.size}")
    }
