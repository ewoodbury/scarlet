package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.{DecimalRules, SortKey as OrderBy, TextRule}

/**
 * Global sort and limit of wide batches.
 *
 * Sort concatenates batches in order, then orders one or more int, long, double, decimal, or
 * string columns. A later key may descend. A null orders after every present value, in both
 * directions, and stays null. It does not order as zero or as empty. A single key whose every
 * value is a present int uses the stable radix. A null, or a long that does not fit in an int,
 * stays on the comparison sort. The last key keeps the input index, and a descending key does not
 * reverse that index. The result is one batch. String dictionaries are rebuilt, because codes
 * belong to one batch. String order is [[TextRule.compare]], not dictionary code order.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object WideOrder:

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

  def sort(batches: Seq[ColumnBatch], keys: Vector[OrderBy]): ColumnBatch =
    require(batches.nonEmpty, "sort needs a batch")
    require(keys.nonEmpty, "sort needs a key")
    val indexed = batches.toIndexedSeq
    sameWidth(indexed)
    keys.foreach(key => requireSortable(indexed, key.ordinal))
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then atBatch(indexed, 0)
    else gather(indexed, order(indexed, keys, total))

  /**
   * The first `count` rows of [[sort]], without sorting the rest. Each batch keeps a bounded heap
   * of its `count` best rows under the same compare, input index last, on up to `parallelism`
   * workers. Only those rows are copied, in input order, and that small batch is [[sort]]ed and
   * cut, so ties still keep input order. A `count` that covers every row is [[sort]].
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
      val kept = MorselScheduler
        .map(indexed.indices.toVector, parallelism) { (_, at) =>
          val batch = indexed(at)
          if direct(batch, keys) then
            inPlace(batch, null, batch.length, keys, count).map(_ + starts(at))
          else
            val local = IndexedSeq(batch)
            def keyOf(key: OrderBy) = sortKey(local, key.ordinal, key.descending, batch.length)
            val lead = keyOf(keys(0))
            // Later keys only break a tie on the lead, so they are read on the first tie.
            lazy val extracted = (lead +: keys.drop(1).map(keyOf)).toArray
            val rows = heapTop(
              batch.length,
              count,
              lead,
              (left, right) => {
                val cmp = compareKeys(extracted, left, right)
                if cmp != 0 then cmp < 0 else left < right
              },
            )
            rows.map(_ + starts(at))
        }
        .flatten
        .toArray
      limit(Seq(sort(Seq(picked(indexed, kept.sorted)), keys)), count)

  /** True when every key is an int or long column of `batch`, so a top compares it in place. */
  def direct(batch: ColumnBatch, keys: Vector[OrderBy]): Boolean =
    keys.forall(key => batch.columns.lift(key.ordinal).exists(onColumn(_, false).isDefined))

  /**
   * The best `count` of rows `rows(0 until n)` of one batch whose keys are all [[direct]], in
   * input order. `rows` must ascend. The batch is not sorted and only the winners are copied.
   */
  def topRows(
      batch: ColumnBatch,
      rows: Array[Int],
      n: Int,
      keys: Vector[OrderBy],
      count: Int,
  ): ColumnBatch =
    require(direct(batch, keys), "an in-place top needs int or long keys")
    picked(IndexedSeq(batch), inPlace(batch, rows, n, keys, count).sorted)

  /**
   * Batch rows of the best `count` of `rows(0 until n)` (`null`: every row), in no order. Every
   * key is read from its int or long column: nothing is copied out. Text and other keys never come
   * here; they stay on [[heapTop]].
   */
  private def inPlace(
      batch: ColumnBatch,
      rows: Array[Int],
      n: Int,
      keys: Vector[OrderBy],
      count: Int,
  ): Array[Int] =
    val cmps = keys.flatMap(key => onColumn(columnAt(batch, key.ordinal), key.descending)).toArray
    def tied(left: Int, right: Int): Boolean =
      var i = 0
      var cmp = 0
      while i < cmps.length && cmp == 0 do
        cmp = cmps(i)(left, right)
        i += 1
      if cmp != 0 then cmp < 0 else left < right
    // The lead settles most rows straight off its column; a tie walks every key.
    val down = keys(0).descending
    val first: (Int, Int) => Boolean = columnAt(batch, keys(0).ordinal) match
      case ints: Int32Column =>
        val (values, words) = (ints.values, ints.validity.words)
        (left, right) =>
          val present = Validity.isSet(words, left)
          if present != Validity.isSet(words, right) then present
          else if !present || values(left) == values(right) then tied(left, right)
          else (values(left) < values(right)) != down
      case longs: Int64Column =>
        val (values, words) = (longs.values, longs.validity.words)
        (left, right) =>
          val present = Validity.isSet(words, left)
          if present != Validity.isSet(words, right) then present
          else if !present || values(left) == values(right) then tied(left, right)
          else (values(left) < values(right)) != down
      case _ => tied
    val before: (Int, Int) => Boolean =
      if rows == null then first else (left, right) => first(rows(left), rows(right))
    // A max-heap on `before`: the root is the worst row kept. Positions ascend with rows.
    val heap = new Array[Int](math.min(count, n))
    var size = 0
    def swap(a: Int, b: Int): Unit =
      val held = heap(a)
      heap(a) = heap(b)
      heap(b) = held
    var at = 0
    while at < n do
      if size < heap.length then
        heap(size) = at
        size += 1
        var child = size - 1
        while child > 0 && before(heap((child - 1) / 2), heap(child)) do
          swap(child, (child - 1) / 2)
          child = (child - 1) / 2
      else if heap.length > 0 && before(at, heap(0)) then
        heap(0) = at
        var parent = 0
        var done = false
        while !done do
          val left = parent * 2 + 1
          val right = left + 1
          var worst = parent
          if left < size && before(heap(worst), heap(left)) then worst = left
          if right < size && before(heap(worst), heap(right)) then worst = right
          if worst == parent then done = true
          else
            swap(parent, worst)
            parent = worst
      at += 1
    val kept = java.util.Arrays.copyOf(heap, size)
    if rows == null then kept else kept.map(rows(_))

  /** A key compare read straight off an int or long column. `None` for other columns. */
  private def onColumn(column: Column, descending: Boolean): Option[(Int, Int) => Int] =
    def on(words: Array[Long], cmp: (Int, Int) => Int): (Int, Int) => Int = (left, right) =>
      val l = Validity.isSet(words, left)
      val r = Validity.isSet(words, right)
      if l != r then (if l then -1 else 1)
      else if !l then 0
      else if descending then -cmp(left, right)
      else cmp(left, right)
    column match
      case ints: Int32Column =>
        val values = ints.values
        Some(
          on(ints.validity.words, (left, right) => Integer.compare(values(left), values(right))),
        )
      case longs: Int64Column =>
        val values = longs.values
        Some(on(longs.validity.words, (l, r) => java.lang.Long.compare(values(l), values(r))))
      case _ => None

  /** Up to `count` best rows of `[0, until)` under `before`, in no order. */
  private def heapTop(
      until: Int,
      count: Int,
      lead: SortKey,
      before: (Int, Int) => Boolean,
  ): Array[Int] =
    // An int or long first key settles most rows against the root without the full compare.
    val (values, present, descending) = lead match
      case SortKey.Number(values, present, descending) => (values, present, descending)
      case _ => (Array.emptyLongArray, Array.emptyBooleanArray, false)
    val fast = values.length == until
    def beats(row: Int, root: Int): Boolean =
      if !fast then before(row, root)
      else if present(row) != present(root) then present(row)
      else if !present(row) then before(row, root)
      else
        val cmp = java.lang.Long.compare(values(row), values(root))
        if cmp == 0 then before(row, root) else (cmp < 0) != descending
    // A max-heap on `before`: the root is the worst row kept.
    val heap = new Array[Int](count)
    var size = 0
    def down(start: Int): Unit =
      var at = start
      var done = false
      while !done do
        val left = at * 2 + 1
        val right = left + 1
        var worst = at
        if left < size && before(heap(worst), heap(left)) then worst = left
        if right < size && before(heap(worst), heap(right)) then worst = right
        if worst == at then done = true
        else
          val swap = heap(at)
          heap(at) = heap(worst)
          heap(worst) = swap
          at = worst
    var row = 0
    while row < until do
      if size < count then
        heap(size) = row
        size += 1
        var at = size - 1
        while at > 0 && before(heap((at - 1) / 2), heap(at)) do
          val parent = (at - 1) / 2
          val swap = heap(at)
          heap(at) = heap(parent)
          heap(parent) = swap
          at = parent
      else if count > 0 && beats(row, heap(0)) then
        heap(0) = row
        down(0)
      row += 1
    java.util.Arrays.copyOf(heap, size)

  /** Rows `ascending` of the batches read as one, in that order. Only those rows are copied. */
  private def picked(batches: IndexedSeq[ColumnBatch], ascending: Array[Int]): ColumnBatch =
    val pieces = Vector.newBuilder[ColumnBatch]
    var start = 0
    var next = 0
    batches.foreach { batch =>
      val end = start + batch.length
      var stop = next
      while stop < ascending.length && ascending(stop) < end do stop += 1
      if stop > next then
        val rows = ascending.slice(next, stop).map(_ - start)
        val columns = batch.columns.map(ColumnBatches.gather(_, rows, rows.length, rows.length))
        pieces += new ColumnBatch(batch.schema, columns, rows.length)
      next = stop
      start = end
    }
    val small = pieces.result()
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
              keys(at) = texts.dictionary(texts.codes(row))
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

  private def orderOfKeys(keys: Array[SortKey]): Array[Int] =
    if keys.length == 1 then orderOfKey(keys(0))
    else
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
      case LogicalType.Int32 | LogicalType.Int64 =>
        val (values, present) = keysOf(batches, ordinal, total)
        SortKey.Number(values, present, descending)
      case LogicalType.Utf8Dict =>
        val (values, present) = textsOf(batches, ordinal, total)
        SortKey.Text(values, present, descending)
      case LogicalType.Float64 =>
        val (values, present) = doublesOf(batches, ordinal, total)
        SortKey.Real(values, present, descending)
      case LogicalType.Decimal(_, _) =>
        val (values, scale, present) = decimalsOf(batches, ordinal, total)
        SortKey.Decimal(values, scale, present, descending)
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

  private def keyLength(key: SortKey): Int = key match
    case SortKey.Number(values, _, _) => values.length
    case SortKey.Text(values, _, _) => values.length
    case SortKey.Real(values, _, _) => values.length
    case SortKey.Decimal(values, _, _, _) => values.length

  private def requireSortable(batches: IndexedSeq[ColumnBatch], ordinal: Int): Unit =
    columnAt(atBatch(batches, 0), ordinal).logicalType match
      case LogicalType.Int32 | LogicalType.Int64 | LogicalType.Float64 | LogicalType.Utf8Dict |
          LogicalType.Decimal(_, _) =>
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
   * Rows `order` of the batches read as one, in that order. String dictionaries keep only the
   * strings the gathered rows use.
   */
  private[columnar] def gather(batches: IndexedSeq[ColumnBatch], order: Array[Int]): ColumnBatch =
    val whole = ColumnBatches.concat(batches.toVector)
    val columns = whole.columns.map(ColumnBatches.gather(_, order, order.length, order.length))
    ColumnBatches.compactDictionaries(new ColumnBatch(whole.schema, columns, order.length))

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
