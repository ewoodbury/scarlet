package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.core.internal.{SortKey as OrderBy, Texts}

/**
 * Global sort and limit of wide batches. Sort orders int, long, double, decimal, string, binary,
 * or uuid columns. A null orders after every present value, in both directions, unless the key
 * asks for `nullsFirst`, and stays null. Binary orders as unsigned bytes, shorter prefix first;
 * uuid orders each long as unsigned. A fully present single int key uses the stable radix, and a
 * descending key does not reverse the input index. String order is
 * [[com.ewoodbury.scarlet.core.internal.TextRule.compare]]. Int pairs on column 0 with every key
 * present use the typed sortByIntKey kernel (see [[intPairs]]).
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
    WideOrderColumns.sameWidth(indexed)
    keys.foreach(key => requireSortable(indexed, key.ordinal))
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then WideOrderColumns.atBatch(indexed, 0)
    else
      intPairs(indexed, keys, parallelism).getOrElse(
        gather(indexed, RowKeys.of(indexed, keys, parallelism).order(parallelism), parallelism),
      )

  /**
   * One ascending key on column 0 of [Int32, Int32] batches whose every live key is present:
   * [[RankSplit]] sorts each batch and merges the runs. A null key stays here, since RankSplit
   * orders a null key as zero.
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

  /** The bytes that [[sort]] holds for each row besides the rows and their copy. */
  def orderBytes(keys: Vector[LogicalType]): Long = RowKeys.bytesPerRow(keys.iterator)

  /** The first `count` rows of [[sort]], without sorting the rest. Ties keep input order. */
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
    WideOrderColumns.sameWidth(indexed)
    keys.foreach(key => requireSortable(indexed, key.ordinal))
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    if count >= total then sort(indexed, keys, parallelism)
    else if count > HeapRows then
      val rows = RowKeys.of(indexed, keys, parallelism).first(count, parallelism)
      gather(indexed, rows, parallelism)
    else
      val starts = indexed.scanLeft(0)(_ + _.length)
      val kept = MorselScheduler
        .map(indexed.zip(starts).toVector, parallelism) { (_, entry) =>
          val (batch, startOffset) = entry
          heapTop(batch, keys, count).map(_ + startOffset)
        }
        .flatten
        .toArray
      val candidates = picked(indexed, kept.sorted)
      gather(
        Vector(candidates),
        RowKeys.of(Vector(candidates), keys, 1, count).first(count, 1),
      )

  /** With more rows to keep than this, all rows are ranked together. */
  private val HeapRows = 1 << 12

  /** The `count` best rows of `batch`, in no order. */
  private def heapTop(batch: ColumnBatch, keys: Vector[OrderBy], count: Int): Array[Int] =
    val one = Vector(batch)
    keys match
      case Vector(OrderBy(ordinal, descending, nullsFirst))
          if WideOrderColumns.columnAt(batch, ordinal).logicalType == LogicalType.Utf8Dict =>
        textTop(batch, ordinal, descending, nullsFirst, count)
      case _ =>
        val lead = RowKeys.of(one, keys.take(1), 1)
        // Later keys only break a tie on the first, so they are read on the first tie.
        lazy val all = if keys.sizeIs == 1 then lead else RowKeys.of(one, keys, 1)
        rankedTop(
          batch.length,
          count,
          lead,
          keys.sizeIs == 1 && lead.single,
          (left, right) =>
            val found = all.compare(left, right)
            if found != 0 then found < 0 else left < right,
        )

  /** Up to `count` best rows of `[0, until)` by their rank, and by `before` when ranks tie. */
  private def rankedTop(
      until: Int,
      count: Int,
      lead: RowKeys,
      only: Boolean,
      before: (Int, Int) => Boolean,
  ): Array[Int] =
    val heap = new RowHeap(count, before)
    var bar = Long.MaxValue
    var row = 0
    while row < until do
      val rank = lead.rank(row)
      if rank <= bar then
        heap.offer(row, rank)
        if heap.full then
          val worst = heap.worst
          bar = if only && worst > Long.MinValue then worst - 1L else worst
      row += 1
    heap.kept

  /**
   * Text-lead top-k without decoding strings or sorting the dictionary.
   *
   * Ties keep input order. Once the heap holds `count` rows and its worst entry is present, any
   * dictionary code >= that worst entry is marked rejected and skipped in O(1) on later rows.
   */
  private def textTop(
      batch: ColumnBatch,
      ordinal: Int,
      descending: Boolean,
      nullsFirst: Boolean,
      count: Int,
  ): Array[Int] =
    val rows = batch.length
    if count == 0 || rows == 0 then Array.emptyIntArray
    else
      val column = WideOrderColumns.columnAt(batch, ordinal) match
        case texts: DictUtf8Column => texts
        case other =>
          throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
      val texts = column.texts
      val codes = column.codes
      val words = column.validity.words
      val allPresent = Validity.livePresent(words, rows)
      val heap = new TextRowHeap(count, texts, codes, words, allPresent, descending, nullsFirst)
      val useRejected = rows > count && texts.length <= rows * 2
      val rejected =
        if useRejected then new Array[Boolean](texts.length) else Array.emptyBooleanArray
      var barValid = false
      var barCode = -1
      var barAllNulls = false
      var row = 0
      while row < rows do
        val present = allPresent || Validity.isSet(words, row)
        if !heap.full then
          heap.insert(row)
          if heap.full then
            val worst = heap.root
            if allPresent || Validity.isSet(words, worst) then
              barValid = true
              barCode = codes(worst)
            else if nullsFirst then barAllNulls = true
        else if barAllNulls then row = rows
        else if !present then
          if nullsFirst then
            heap.replaceRoot(row)
            val worst = heap.root
            if allPresent || Validity.isSet(words, worst) then
              barValid = true
              barCode = codes(worst)
            else
              barValid = false
              barAllNulls = true
        else
          val code = codes(row)
          if !barValid then
            heap.replaceRoot(row)
            val worst = heap.root
            if allPresent || Validity.isSet(words, worst) then
              barValid = true
              barCode = codes(worst)
          else if !useRejected || !rejected(code) then
            val cmp =
              if code == barCode then 0
              else
                val raw = texts.compare(code, barCode)
                if descending then -raw else raw
            if cmp < 0 then
              heap.replaceRoot(row)
              barCode = codes(heap.root)
            else if useRejected then rejected(code) = true
        row += 1
      heap.kept

  /** Unboxed max-heap of row indices for [[textTop]] so the hot loop allocates no closures. */
  private final class TextRowHeap(
      capacity: Int,
      texts: Texts,
      codes: Array[Int],
      words: Array[Long],
      allPresent: Boolean,
      descending: Boolean,
      nullsFirst: Boolean,
  ):
    private val heap = new Array[Int](capacity)
    private var size = 0

    def full: Boolean = size == capacity
    def root: Int = heap(0)
    def kept: Array[Int] = if size == capacity then heap else java.util.Arrays.copyOf(heap, size)

    def insert(row: Int): Unit =
      heap(size) = row
      var at = size
      size += 1
      while at > 0 do
        val parent = (at - 1) >>> 1
        if worse(heap(at), heap(parent)) then
          val held = heap(at)
          heap(at) = heap(parent)
          heap(parent) = held
          at = parent
        else at = 0

    def replaceRoot(row: Int): Unit =
      heap(0) = row
      var at = 0
      var done = false
      while !done do
        val left = (at << 1) + 1
        val right = left + 1
        var pick = at
        if left < size && worse(heap(left), heap(pick)) then pick = left
        if right < size && worse(heap(right), heap(pick)) then pick = right
        if pick == at then done = true
        else
          val held = heap(at)
          heap(at) = heap(pick)
          heap(pick) = held
          at = pick

    private def worse(a: Int, b: Int): Boolean =
      val aPresent = allPresent || Validity.isSet(words, a)
      val bPresent = allPresent || Validity.isSet(words, b)
      val cmp =
        if aPresent && bPresent then
          val raw = texts.compare(codes(a), codes(b))
          if descending then -raw else raw
        else if aPresent == bPresent then 0
        else if aPresent then if nullsFirst then 1 else -1
        else if nullsFirst then -1
        else 1
      cmp > 0 || (cmp == 0 && a > b)

  /** The `count` best rows offered, in no order. Equal ranks fall to `before`. */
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
    val head = WideOrderColumns.atBatch(indexed, 0)
    if skip == 0 && kept == head.length && indexed.size == 1 then head
    else
      val order = new Array[Int](kept)
      var slot = 0
      while slot < kept do
        order(slot) = start + slot
        slot += 1
      gather(indexed, order)

  private def requireSortable(batches: IndexedSeq[ColumnBatch], ordinal: Int): Unit =
    WideOrderColumns.columnAt(WideOrderColumns.atBatch(batches, 0), ordinal).logicalType match
      case LogicalType.Int32 | LogicalType.Int64 | LogicalType.Float64 | LogicalType.Utf8Dict |
          LogicalType.Decimal(_, _) | LogicalType.Date | LogicalType.Timestamp | LogicalType.Time |
          LogicalType.Binary | LogicalType.Uuid =>
        ()
      case other =>
        throw new IllegalArgumentException(s"sort column $ordinal is $other")

  /** Rows `order` of the batches read as one, in that order. */
  private[columnar] def gather(
      batches: IndexedSeq[ColumnBatch],
      order: Array[Int],
      parallelism: Int = 1,
  ): ColumnBatch =
    val count = order.length
    val head = WideOrderColumns.atBatch(batches, 0)
    val take: Int => Column =
      if batches.size == 1 then
        ordinal =>
          ColumnBatches.gather(WideOrderColumns.columnAt(head, ordinal), order, count, count)
      else
        agree(batches)
        val starts = prefixes(batches)
        val at = WideOrderColumns.batchesOf(starts, order)
        WideOrderColumns.taken(batches, starts, _, order, at)
    val workers = if count < ParallelRows then 1 else math.max(parallelism, 1)
    val columns =
      MorselScheduler.mapSteps(head.columns.indices.toVector, workers)((_, ordinal) =>
        take(ordinal),
      )
    ColumnBatches.compactDictionaries(new ColumnBatch(head.schema, columns, count))

  private val ParallelRows = 1 << 16

  /** Prefix start of each batch, so a global row maps to one batch and one local row. */
  private def prefixes(batches: IndexedSeq[ColumnBatch]): Array[Int] =
    val starts = new Array[Int](batches.size)
    var index = 0
    var at = 0
    while index < batches.size do
      starts(index) = at
      at += WideOrderColumns.atBatch(batches, index).length
      index += 1
    starts

  /** Rightmost batch whose prefix start is at or before `row`. Starts are non-decreasing. */
  private[scarlet] def batchOf(starts: Array[Int], row: Int): Int =
    var lo = 0
    var hi = starts.length
    while lo + 1 < hi do
      val mid = (lo + hi) >>> 1
      if starts(mid) <= row then lo = mid else hi = mid
    lo

  private def agree(batches: IndexedSeq[ColumnBatch]): Unit =
    val schema = WideOrderColumns.atBatch(batches, 0).schema
    var index = 1
    while index < batches.size do
      val other = WideOrderColumns.atBatch(batches, index).schema
      if !schema.iterator.sameElements(other.iterator) then
        throw new IllegalArgumentException("sort batches disagree on schema")
      index += 1
