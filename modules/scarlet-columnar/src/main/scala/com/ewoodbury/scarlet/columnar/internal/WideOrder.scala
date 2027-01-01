package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.core.internal.{DecimalRules, FloatOrder, SortKey as OrderBy, Texts}

/**
 * Global sort and limit of wide batches. Sort orders int, long, double, float, decimal, string,
 * binary, or uuid columns. A null orders after every present value, in both directions, unless the
 * key asks for `nullsFirst`, and stays null. Binary orders as unsigned bytes, shorter prefix
 * first; uuid orders each long as unsigned. A fully present single int key uses the stable radix,
 * and a descending key does not reverse the input index. String order is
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
      intPairs(indexed, keys, parallelism).getOrElse(gather(indexed, order(indexed, keys, total)))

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
              WideOrderColumns.columnAt(batch, leadKey.ordinal).logicalType == LogicalType.Utf8Dict
            then textTop(batch, leadKey.ordinal, leadKey.descending, leadKey.nullsFirst, count)
            else
              def keyOf(key: OrderBy) =
                sortKey(local, key.ordinal, key.descending, key.nullsFirst, batch.length)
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

  /** Rank is the lead value in the key's direction, nulls first or last as the key asks. */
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
        if !lead.present(row) then if lead.nullsFirst then Long.MinValue else Long.MaxValue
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
      val current = WideOrderColumns.atBatch(batches, batch)
      val column = WideOrderColumns.columnAt(current, ordinal)
      val length = current.length
      column match
        case ints: Int32Column =>
          val words = ints.validity.words
          val values = ints.values
          var row = 0
          while row < length do
            if Validity.isSet(words, row) then
              keys(at) = values(row).toLong
              present(at) = true
            at += 1
            row += 1
        case longs: Int64Column =>
          val words = longs.validity.words
          val values = longs.values
          var row = 0
          while row < length do
            if Validity.isSet(words, row) then
              keys(at) = values(row)
              present(at) = true
            at += 1
            row += 1
        case dates: DateColumn =>
          val words = dates.validity.words
          val values = dates.values
          var row = 0
          while row < length do
            if Validity.isSet(words, row) then
              keys(at) = values(row).toLong
              present(at) = true
            at += 1
            row += 1
        case stamps: TimestampColumn =>
          val words = stamps.validity.words
          val values = stamps.values
          var row = 0
          while row < length do
            if Validity.isSet(words, row) then
              keys(at) = values(row)
              present(at) = true
            at += 1
            row += 1
        case times: TimeColumn =>
          val words = times.validity.words
          val values = times.values
          var row = 0
          while row < length do
            if Validity.isSet(words, row) then
              keys(at) = values(row)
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
      nullsFirst: Boolean,
  ): Array[Int] =
    // The radix runs only when every row is present, so null placement cannot change it.
    radixInts(keys, present, descending).getOrElse(
      compareInts(keys, present, descending, nullsFirst),
    )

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
      nullsFirst: Boolean,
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
            nullsFirst,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  /**
   * The texts of the rows, and the entry that each row has. No codes means that each row has the
   * entry of its own number.
   */
  private def textsOf(
      batches: IndexedSeq[ColumnBatch],
      ordinal: Int,
      total: Int,
  ): (Texts, Array[Int], Array[Boolean]) =
    val columns = batches.map { batch =>
      WideOrderColumns.columnAt(batch, ordinal) match
        case texts: DictUtf8Column => texts
        case other =>
          throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
    }.toArray
    val present = new Array[Boolean](total)
    // The place of a text among the texts of all batches, or a string where one batch has strings.
    val encoded = columns.forall(_.texts.encoded)
    val alone = columns.length == 1
    val refs = if alone || !encoded then Array.emptyLongArray else new Array[Long](total)
    val strings = if alone || encoded then Array.empty[String] else Array.fill(total)("")
    var leaves = Array.empty[Texts]
    var batch = 0
    var at = 0
    while batch < columns.length do
      val column = columns(batch)
      val (texts, first) = (column.texts, leaves.length)
      if refs.length > 0 then
        leaves = leaves ++ (if texts.picked then texts.leaves else Array(texts))
      val length = WideOrderColumns.atBatch(batches, batch).length
      var row = 0
      while row < length do
        if column.isValid(row) then
          present(at) = true
          val code = column.codes(row)
          if refs.length > 0 then
            val ref = if texts.picked then texts.refs(code) else code.toLong
            refs(at) = ref + (first.toLong << 32)
          else if strings.length > 0 then strings(at) = texts(code)
        at += 1
        row += 1
      batch += 1
    if alone then (columns(0).texts, columns(0).codes, present)
    else if encoded then (Texts.pick(leaves, refs, total, false), Array.emptyIntArray, present)
    else (Texts.of(strings), Array.emptyIntArray, present)

  private def compareTexts(
      texts: Texts,
      codes: Array[Int],
      present: Array[Boolean],
      left: Int,
      right: Int,
  ): Int =
    // A null row has no entry.
    if !present(left) || !present(right) then 0
    else if codes.length == 0 then texts.compare(left, right)
    else texts.compare(codes(left), codes(right))

  private def order(
      batches: IndexedSeq[ColumnBatch],
      keys: Vector[OrderBy],
      total: Int,
  ): Array[Int] =
    val extracted =
      keys.map(key => sortKey(batches, key.ordinal, key.descending, key.nullsFirst, total)).toArray
    orderOfKeys(extracted)

  private def orderOfKey(key: SortKey): Array[Int] = key match
    case SortKey.Number(values, present, descending, nullsFirst) =>
      orderOf(values, present, descending, nullsFirst)
    case SortKey.Text(texts, codes, present, descending, nullsFirst) =>
      orderOfText(texts, codes, present, descending, nullsFirst)
    case SortKey.Real(values, present, descending, nullsFirst) =>
      orderOfDouble(values, present, descending, nullsFirst)
    case SortKey.Decimal(values, scale, present, descending, nullsFirst) =>
      orderOfDecimal(values, scale, present, descending, nullsFirst)
    case SortKey.Binary(offsets, bytes, present, descending, nullsFirst) =>
      orderOfBinary(offsets, bytes, present, descending, nullsFirst)
    case SortKey.Uuid(msbs, lssbs, present, descending, nullsFirst) =>
      orderOfUuid(msbs, lssbs, present, descending, nullsFirst)

  private def orderOfKeys(keys: Array[SortKey]): Array[Int] =
    if keys.length == 1 then orderOfKey(keys(0))
    else if keyLength(keys(0)) < RadixRows then compareKeyOrder(keys)
    else radixKeys(keys).getOrElse(compareKeyOrder(keys))

  /**
   * Fewest rows for the multi-key radix; below it a compare sort of the few winners is cheaper.
   */
  private val RadixRows = 1 << 15

  /** Stable int radix passes, last key first. [[None]] when a key is not a fully present int. */
  private def radixKeys(keys: Array[SortKey]): Option[Array[Int]] =
    val rows = keyLength(keys(0))
    val packed = keys.iterator
      .map {
        case SortKey.Number(values, present, descending, _) =>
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
      nullsFirst: Boolean,
      total: Int,
  ): SortKey =
    WideOrderColumns.columnAt(WideOrderColumns.atBatch(batches, 0), ordinal).logicalType match
      case LogicalType.Int32 | LogicalType.Int64 | LogicalType.Date | LogicalType.Timestamp |
          LogicalType.Time =>
        val (values, present) = keysOf(batches, ordinal, total)
        SortKey.Number(values, present, descending, nullsFirst)
      case LogicalType.Utf8Dict =>
        val (texts, codes, present) = textsOf(batches, ordinal, total)
        SortKey.Text(texts, codes, present, descending, nullsFirst)
      case LogicalType.Float64 | LogicalType.Float32 =>
        val (values, present) = doublesOf(batches, ordinal, total)
        SortKey.Real(values, present, descending, nullsFirst)
      case LogicalType.Decimal(_, _)
          if Decimal128.anyWide(batches.map(WideOrderColumns.columnAt(_, ordinal))) =>
        val (highs, lows, present) =
          Decimal128.sortWords(batches.map(WideOrderColumns.columnAt(_, ordinal)), total)
        SortKey.Uuid(highs, lows, present, descending, nullsFirst)
      case LogicalType.Decimal(_, _) =>
        val (values, scale, present) = decimalsOf(batches, ordinal, total)
        SortKey.Decimal(values, scale, present, descending, nullsFirst)
      case LogicalType.Binary =>
        val (offsets, bytes, present) = binariesOf(batches, ordinal, total)
        SortKey.Binary(offsets, bytes, present, descending, nullsFirst)
      case LogicalType.Uuid =>
        val (msbs, lssbs, present) = uuidsOf(batches, ordinal, total)
        SortKey.Uuid(msbs, lssbs, present, descending, nullsFirst)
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
      val column = WideOrderColumns.columnAt(WideOrderColumns.atBatch(batches, batch), ordinal)
      val length = WideOrderColumns.atBatch(batches, batch).length
      column match
        case doubles: Float64Column =>
          var row = 0
          while row < length do
            if doubles.isValid(row) then
              keys(at) = doubles.values(row)
              present(at) = true
            at += 1
            row += 1
        case floats: Float32Column =>
          var row = 0
          while row < length do
            if floats.isValid(row) then
              keys(at) = floats.values(row).toDouble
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
    val first = WideOrderColumns.columnAt(WideOrderColumns.atBatch(batches, 0), ordinal) match
      case column: DecimalColumn => column
      case other =>
        throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
    val scale = first.scale
    val keys = new Array[Long](total)
    val present = new Array[Boolean](total)
    var batch = 0
    var at = 0
    while batch < batches.size do
      val column = WideOrderColumns.columnAt(WideOrderColumns.atBatch(batches, batch), ordinal)
      val length = WideOrderColumns.atBatch(batches, batch).length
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
      val column = WideOrderColumns.columnAt(WideOrderColumns.atBatch(batches, batch), ordinal)
      val length = WideOrderColumns.atBatch(batches, batch).length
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
      val column = WideOrderColumns.columnAt(WideOrderColumns.atBatch(batches, batch), ordinal)
      val length = WideOrderColumns.atBatch(batches, batch).length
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
      val column = WideOrderColumns.columnAt(WideOrderColumns.atBatch(batches, batch), ordinal)
      val length = WideOrderColumns.atBatch(batches, batch).length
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

  /** A missing key sorts after a present key unless `nullsFirst`, in either direction. */
  private def placed(
      leftPresent: Boolean,
      rightPresent: Boolean,
      compare: Int,
      descending: Boolean,
      nullsFirst: Boolean,
  ): Int =
    if leftPresent != rightPresent then
      if nullsFirst then if leftPresent then 1 else -1
      else if leftPresent then -1
      else 1
    else if descending then -compare
    else compare

  private def keyCompare(key: SortKey, left: Int, right: Int): Int = key match
    case SortKey.Number(values, present, descending, nullsFirst) =>
      placed(
        present(left),
        present(right),
        java.lang.Long.compare(values(left), values(right)),
        descending,
        nullsFirst,
      )
    case SortKey.Text(texts, codes, present, descending, nullsFirst) =>
      placed(
        present(left),
        present(right),
        compareTexts(texts, codes, present, left, right),
        descending,
        nullsFirst,
      )
    case SortKey.Real(values, present, descending, nullsFirst) =>
      placed(
        present(left),
        present(right),
        FloatOrder.compare(values(left), values(right)),
        descending,
        nullsFirst,
      )
    case SortKey.Decimal(values, scale, present, descending, nullsFirst) =>
      placed(
        present(left),
        present(right),
        DecimalRules.compare(values(left), scale, values(right), scale),
        descending,
        nullsFirst,
      )
    case SortKey.Binary(offsets, bytes, present, descending, nullsFirst) =>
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
        nullsFirst,
      )
    case SortKey.Uuid(msbs, lssbs, present, descending, nullsFirst) =>
      placed(
        present(left),
        present(right),
        BinaryKey.compareUuid(msbs(left), lssbs(left), msbs(right), lssbs(right)),
        descending,
        nullsFirst,
      )

  private def keyLength(key: SortKey): Int = key match
    case SortKey.Number(values, _, _, _) => values.length
    case SortKey.Text(_, _, present, _, _) => present.length
    case SortKey.Real(values, _, _, _) => values.length
    case SortKey.Decimal(values, _, _, _, _) => values.length
    case SortKey.Binary(_, _, present, _, _) => present.length
    case SortKey.Uuid(_, _, present, _, _) => present.length

  private def requireSortable(batches: IndexedSeq[ColumnBatch], ordinal: Int): Unit =
    WideOrderColumns.columnAt(WideOrderColumns.atBatch(batches, 0), ordinal).logicalType match
      case LogicalType.Int32 | LogicalType.Int64 | LogicalType.Float64 | LogicalType.Float32 |
          LogicalType.Utf8Dict | LogicalType.Decimal(_, _) | LogicalType.Date |
          LogicalType.Timestamp | LogicalType.Time | LogicalType.Binary | LogicalType.Uuid =>
        ()
      case other =>
        throw new IllegalArgumentException(s"sort column $ordinal is $other")

  private enum SortKey:
    case Number(
        values: Array[Long],
        present: Array[Boolean],
        descending: Boolean,
        nullsFirst: Boolean,
    )
    case Text(
        texts: Texts,
        codes: Array[Int],
        present: Array[Boolean],
        descending: Boolean,
        nullsFirst: Boolean,
    )
    case Real(
        values: Array[scala.Double],
        present: Array[Boolean],
        descending: Boolean,
        nullsFirst: Boolean,
    )
    case Decimal(
        values: Array[Long],
        scale: Int,
        present: Array[Boolean],
        descending: Boolean,
        nullsFirst: Boolean,
    )
    case Binary(
        offsets: Array[Int],
        bytes: Array[Byte],
        present: Array[Boolean],
        descending: Boolean,
        nullsFirst: Boolean,
    )
    case Uuid(
        msbs: Array[Long],
        lssbs: Array[Long],
        present: Array[Boolean],
        descending: Boolean,
        nullsFirst: Boolean,
    )

  private def orderOfDouble(
      keys: Array[Double],
      present: Array[Boolean],
      descending: Boolean,
      nullsFirst: Boolean,
  ): Array[Int] =
    sortIndices(
      keys.length,
      new IndexOrder:
        def before(left: Int, right: Int): Boolean =
          val cmp = placed(
            present(left),
            present(right),
            FloatOrder.compare(keys(left), keys(right)),
            descending,
            nullsFirst,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  private def orderOfDecimal(
      keys: Array[Long],
      scale: Int,
      present: Array[Boolean],
      descending: Boolean,
      nullsFirst: Boolean,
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
            nullsFirst,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  private def orderOfBinary(
      offsets: Array[Int],
      bytes: Array[Byte],
      present: Array[Boolean],
      descending: Boolean,
      nullsFirst: Boolean,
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
            nullsFirst,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  private def orderOfUuid(
      msbs: Array[Long],
      lssbs: Array[Long],
      present: Array[Boolean],
      descending: Boolean,
      nullsFirst: Boolean,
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
            nullsFirst,
          )
          if cmp != 0 then cmp < 0 else left < right,
    )

  private def orderOfText(
      texts: Texts,
      codes: Array[Int],
      present: Array[Boolean],
      descending: Boolean,
      nullsFirst: Boolean,
  ): Array[Int] =
    sortIndices(
      present.length,
      new IndexOrder:
        def before(left: Int, right: Int): Boolean =
          val cmp = placed(
            present(left),
            present(right),
            compareTexts(texts, codes, present, left, right),
            descending,
            nullsFirst,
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

  /** Rows `order` of the batches read as one, in that order. */
  private[columnar] def gather(batches: IndexedSeq[ColumnBatch], order: Array[Int]): ColumnBatch =
    val count = order.length
    val head = WideOrderColumns.atBatch(batches, 0)
    val columns =
      if batches.size == 1 then
        head.columns.map(column => ColumnBatches.gather(column, order, count, count))
      else
        agree(batches)
        val starts = prefixes(batches)
        head.columns.indices.toVector.map(ordinal =>
          WideOrderColumns.taken(batches, starts, ordinal, order),
        )
    ColumnBatches.compactDictionaries(new ColumnBatch(head.schema, columns, count))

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
