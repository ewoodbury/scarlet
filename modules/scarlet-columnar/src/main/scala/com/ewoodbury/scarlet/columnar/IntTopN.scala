package com.ewoodbury.scarlet.columnar

import java.util.concurrent.atomic.AtomicInteger

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.SortKey

/**
 * Top-N and full sort of int pairs by effective value descending, then effective key ascending.
 *
 * A null value or key orders as zero and stays null. Ties keep input order: the earlier source
 * batch, then the smaller row id. The selected and batch entries are [[WideOrder.sort]] and
 * [[WideOrder.top]] on those two keys, the same code as a SQL `ORDER BY`.
 *
 * [[takeOwned]] is a bounded heap over fully present int arrays. A stripe aliases the partition
 * arrays and offers each survivor in source order. It does not copy the arrays and it does not
 * build a survivor index. An empty step list keeps every row. Two int-slot steps are the same pair
 * of predicates a folded count applies. Stripes keep their own heaps and merge once, so the cut
 * does not change the winners.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object IntTopN:

  private val batchCalls = new AtomicInteger

  /**
   * [[sortSelected]] and [[takeSelected]] calls since the last [[resetBatchesForTest]].
   * [[sortBatches]] and [[takeBatches]] count through those entries.
   */
  private[scarlet] def batchCallsForTest: Int = batchCalls.get

  /** Clears [[batchCallsForTest]]. */
  private[scarlet] def resetBatchesForTest(): Unit =
    batchCalls.set(0)

  def takeSelected(selected: Vector[Selected], limit: Int): ColumnBatch =
    require(limit >= 0, s"top-N limit must be non-negative, got $limit")
    ordered(selected.map(pairsOf), Some(limit))

  def takeBatches(batches: Vector[ColumnBatch], limit: Int): ColumnBatch =
    require(limit >= 0, s"top-N limit must be non-negative, got $limit")
    ordered(batches.map(checked), Some(limit))

  /**
   * Top `limit` rows of fully present `parts`, in source order across the vector.
   *
   * `steps` empty keeps every row. Otherwise every step is an int key or value slot, applied in
   * order, and a failure stops the row. There is no validity bitmap: a null is not representable
   * on these arrays. Each stripe is one contiguous slice and holds those arrays by reference.
   * `parallelism` stripes run at once. Each keeps its own heap of `limit` and the heaps merge on
   * the caller. The sequence number is the row's place in the concatenated source, so a tie still
   * prefers the earlier row.
   */
  def takeOwned(
      parts: Vector[(Array[Int], Array[Int])],
      steps: List[Selection.Step],
      limit: Int,
      parallelism: Int,
  ): ColumnBatch =
    require(limit >= 0, s"top-N limit must be non-negative, got $limit")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    if (limit == 0) then ColumnBatches.emptyIntPairs
    else
      val total = ownedRows(parts)
      if (total == 0) then ColumnBatches.emptyIntPairs
      else
        val cap = math.min(limit, total)
        val stripes = cut(parts, parallelism)
        val heaps = Array.tabulate(stripes.length)(_ => new Bound(cap))
        walkStripes(stripes, steps, heaps, parallelism)
        merge(heaps, cap)

  def sortSelected(selected: Vector[Selected]): Vector[ColumnBatch] =
    Vector(ordered(selected.map(pairsOf), None))

  def sortBatches(batches: Vector[ColumnBatch]): Vector[ColumnBatch] =
    Vector(ordered(batches.map(checked), None))

  private def checked(batch: ColumnBatch): ColumnBatch =
    val _ = checkedPair(batch)
    batch

  /** The selected rows of one pair batch, copied out in row order. */
  private def pairsOf(one: Selected): ColumnBatch =
    val (keys, values) = checkedPair(one.batch)
    val columns = Vector(keys, values).map(ColumnBatches.gather(_, one.rows, one.count, one.count))
    new ColumnBatch(one.batch.schema, columns, one.count)

  /**
   * [[WideOrder]] on value descending, then key ascending, ties in input order. A null orders as
   * zero: when any pair holds one, the sort reads zero-filled copies appended as columns 2 and 3,
   * and the output keeps the original columns, nulls and all. `limit` [[None]] is the full sort.
   */
  private def ordered(batches: Vector[ColumnBatch], limit: Option[Int]): ColumnBatch =
    val _ = batchCalls.incrementAndGet()
    val parts = batches.filter(_.length > 0)
    val total = parts.foldLeft(0L)(_ + _.length)
    require(total <= Int.MaxValue.toLong, s"int top-N input reached $total rows")
    if parts.isEmpty || limit.contains(0) then ColumnBatches.emptyIntPairs
    else
      val zeroed = parts.exists(_.columns.exists(c => !Validity.livePresent(c.validity, c.length)))
      val views =
        if !zeroed then parts
        else
          parts.map(b =>
            new ColumnBatch(b.schema ++ b.schema, b.columns ++ b.columns.map(zero), b.length),
          )
      val keys =
        if zeroed then Vector(SortKey(3, true), SortKey(2, false))
        else Vector(SortKey(1, true), SortKey(0, false))
      val out = limit match
        case Some(n) if n < total => WideOrder.top(views, keys, n, 1)
        case _ => WideOrder.sort(views, keys)
      if !zeroed then out else new ColumnBatch(out.schema.take(2), out.columns.take(2), out.length)

  /** The column with every null read as zero, all present. */
  private def zero(column: Column): Column = column match
    case ints: Int32Column =>
      val out = new Array[Int](ints.length)
      var row = 0
      while row < ints.length do
        if Validity.isSet(ints.validity.words, row) then out(row) = ints.values(row)
        row += 1
      Int32Column.of(out, Validity.allValid(ints.length), ints.length)
    case other => other

  /** Source rows, after the key and value lengths agree. Zero when `parts` is empty. */
  private def ownedRows(parts: Vector[(Array[Int], Array[Int])]): Int =
    var total = 0L
    val rows = parts.iterator
    while (rows.hasNext) {
      val (keys, values) = rows.next()
      require(keys.length == values.length, "key and value arrays differ in length")
      total += keys.length.toLong
    }
    require(total <= Int.MaxValue.toLong, s"int top-N input reached $total rows")
    total.toInt

  /**
   * Contiguous slices, at most `parallelism` per partition. Earlier slices take the extra row. A
   * stripe's sequence base is the concatenated index of its first row.
   */
  private def cut(
      parts: Vector[(Array[Int], Array[Int])],
      parallelism: Int,
  ): Vector[Stripe] =
    val workers = math.max(parallelism, 1)
    var partBase = 0
    var acc = Vector.empty[Stripe]
    val rows = parts.iterator
    while (rows.hasNext) {
      val (keys, values) = rows.next()
      val length = keys.length
      if (length > 0) then
        val pieces = math.min(workers, length)
        val base = length / pieces
        val extra = length % pieces
        var piece = 0
        var start = 0
        while (piece < pieces) {
          val width = base + (if (piece < extra) then 1 else 0)
          acc = acc :+ new Stripe(keys, values, start, width, partBase + start)
          start += width
          piece += 1
        }
      partBase += length
    }
    acc

  /** One fused note per stripe, then that stripe's survivors enter its heap. */
  private def walkStripes(
      stripes: Vector[Stripe],
      steps: List[Selection.Step],
      heaps: Array[Bound],
      parallelism: Int,
  ): Unit =
    steps match
      case Nil =>
        val _ = MorselScheduler.map(stripes, parallelism) { (index, stripe) =>
          ColumnMetrics.fused()
          walkAll(stripe, heaps(index))
        }
      case Selection.Step.Int32(ordinal, keep) :: Nil =>
        require(ordinal == 0 || ordinal == 1, s"top-N ordinal $ordinal is not a pair column")
        val pred = captured(keep)
        val _ = MorselScheduler.map(stripes, parallelism) { (index, stripe) =>
          ColumnMetrics.fused()
          walkOne(stripe, heaps(index), ordinal, pred)
        }
      case Selection.Step.Int32(left, leftKeep) :: Selection.Step.Int32(right, rightKeep) :: Nil =>
        require(left == 0 || left == 1, s"top-N ordinal $left is not a pair column")
        require(right == 0 || right == 1, s"top-N ordinal $right is not a pair column")
        val keepLeft = captured(leftKeep)
        val keepRight = captured(rightKeep)
        val _ = MorselScheduler.map(stripes, parallelism) { (index, stripe) =>
          ColumnMetrics.fused()
          walkTwo(stripe, heaps(index), left, keepLeft, right, keepRight)
        }
      case other =>
        val prepared = prepare(other)
        val _ = MorselScheduler.map(stripes, parallelism) { (index, stripe) =>
          ColumnMetrics.fused()
          walkEach(stripe, heaps(index), prepared)
        }

  private def walkAll(stripe: Stripe, heap: Bound): Unit =
    val keys = stripe.keys
    val values = stripe.values
    val end = stripe.start + stripe.length
    var row = stripe.start
    var seq = stripe.seqBase
    while (row < end) {
      heap.offer(keys(row), values(row), seq, true, true)
      row += 1
      seq += 1
    }

  private def walkOne(
      stripe: Stripe,
      heap: Bound,
      ordinal: Int,
      keep: Int => Boolean,
  ): Unit =
    val keys = stripe.keys
    val values = stripe.values
    val column = if (ordinal == 0) keys else values
    val end = stripe.start + stripe.length
    var row = stripe.start
    var seq = stripe.seqBase
    while (row < end) {
      if (keep(column(row))) then heap.offer(keys(row), values(row), seq, true, true)
      row += 1
      seq += 1
    }

  private def walkTwo(
      stripe: Stripe,
      heap: Bound,
      leftOrdinal: Int,
      keepLeft: Int => Boolean,
      rightOrdinal: Int,
      keepRight: Int => Boolean,
  ): Unit =
    val keys = stripe.keys
    val values = stripe.values
    val left = if (leftOrdinal == 0) keys else values
    val right = if (rightOrdinal == 0) keys else values
    val end = stripe.start + stripe.length
    var row = stripe.start
    var seq = stripe.seqBase
    while (row < end) {
      if (keepLeft(left(row)) && keepRight(right(row))) then
        heap.offer(keys(row), values(row), seq, true, true)
      row += 1
      seq += 1
    }

  private def walkEach(
      stripe: Stripe,
      heap: Bound,
      steps: List[(Int, Int => Boolean)],
  ): Unit =
    val keys = stripe.keys
    val values = stripe.values
    val end = stripe.start + stripe.length
    var row = stripe.start
    var seq = stripe.seqBase
    while (row < end) {
      if (keeps(steps, keys, values, row)) then heap.offer(keys(row), values(row), seq, true, true)
      row += 1
      seq += 1
    }

  @tailrec
  private def keeps(
      steps: List[(Int, Int => Boolean)],
      keys: Array[Int],
      values: Array[Int],
      row: Int,
  ): Boolean =
    steps match
      case Nil => true
      case (ordinal, keep) :: rest =>
        val column = if (ordinal == 0) keys else values
        keep(column(row)) && keeps(rest, keys, values, row)

  /** One function per step, not one per row. A bare trait is wrapped once here. */
  private def captured(predicate: ColumnKernel.Int32Predicate): Int => Boolean =
    predicate match
      case direct: Selection.Int32Function => direct.call
      case other =>
        val fallback = other
        value => fallback(value)

  private def prepare(steps: List[Selection.Step]): List[(Int, Int => Boolean)] =
    steps.map {
      case Selection.Step.Int32(ordinal, predicate) =>
        require(ordinal == 0 || ordinal == 1, s"top-N ordinal $ordinal is not a pair column")
        (ordinal, captured(predicate))
      case other =>
        require(false, s"owned top-N steps are int slots, found $other")
        (0, (_: Int) => false)
    }

  private def merge(heaps: Array[Bound], cap: Int): ColumnBatch =
    if (heaps.length == 1) then finish(heaps(0))
    else
      val combined = new Bound(cap)
      var index = 0
      while (index < heaps.length) {
        heaps(index).drainInto(combined)
        index += 1
      }
      finish(combined)

  private def finish(heap: Bound): ColumnBatch =
    if (heap.isEmpty) then ColumnBatches.emptyIntPairs else heap.toBatch

  /** One slice of one partition. `keys` and `values` are the partition arrays, not copies. */
  private final class Stripe(
      val keys: Array[Int],
      val values: Array[Int],
      val start: Int,
      val length: Int,
      val seqBase: Int,
  )

  private def checkedPair(batch: ColumnBatch): (Int32Column, Int32Column) =
    require(
      batch.columns.length == 2,
      s"int top-N expected two Int32 columns, got ${batch.schema.mkString("[", ", ", "]")}",
    )
    val keys = ColumnHash.int32At(batch, 0)
    val values = ColumnHash.int32At(batch, 1)
    require(
      keys.length == batch.length && values.length == batch.length,
      s"key length ${keys.length}, value length ${values.length}, and batch length ${batch.length} disagree",
    )
    (keys, values)

  /**
   * Binary heap of the current top-N. Root is the worst winner (smallest value, then largest key,
   * then largest seq) so a worse candidate is rejected in one compare.
   */
  private final class Bound(limit: Int):
    private val keys = new Array[Int](limit)
    private val values = new Array[Int](limit)
    private val seqs = new Array[Int](limit)
    private val keyPresent = new Array[Boolean](limit)
    private val valuePresent = new Array[Boolean](limit)
    private var size = 0

    def offer(
        key: Int,
        value: Int,
        seq: Int,
        keyOk: Boolean,
        valueOk: Boolean,
    ): Unit =
      if (size < limit) then
        keys(size) = key
        values(size) = value
        seqs(size) = seq
        keyPresent(size) = keyOk
        valuePresent(size) = valueOk
        siftUp(size)
        size += 1
      else if (better(value, key, seq, values(0), keys(0), seqs(0))) then
        keys(0) = key
        values(0) = value
        seqs(0) = seq
        keyPresent(0) = keyOk
        valuePresent(0) = valueOk
        siftDown(0)

    def isEmpty: Boolean = size == 0

    /** Offers every occupied slot into `target`. This heap stays as it is. */
    def drainInto(target: Bound): Unit =
      var index = 0
      val rows = size
      while (index < rows) {
        target.offer(
          keys(index),
          values(index),
          seqs(index),
          keyPresent(index),
          valuePresent(index),
        )
        index += 1
      }

    def toBatch: ColumnBatch =
      val count = size
      val outKeys = new Array[Int](count)
      val outValues = new Array[Int](count)
      val outKeyWords = Validity.allocate(count)
      val outValueWords = Validity.allocate(count)
      var slot = count
      while (slot > 0) {
        slot -= 1
        outKeys(slot) = keys(0)
        outValues(slot) = values(0)
        if (keyPresent(0)) then Validity.setBit(outKeyWords, slot)
        if (valuePresent(0)) then Validity.setBit(outValueWords, slot)
        popRoot()
      }
      RankScatter.pairs(outKeys, outKeyWords, outValues, outValueWords, count)

    private def popRoot(): Unit =
      size -= 1
      if (size > 0) then
        keys(0) = keys(size)
        values(0) = values(size)
        seqs(0) = seqs(size)
        keyPresent(0) = keyPresent(size)
        valuePresent(0) = valuePresent(size)
        siftDown(0)

    private def siftUp(start: Int): Unit =
      var child = start
      while (child > 0) {
        val parent = (child - 1) >>> 1
        if (
            worse(
              values(child),
              keys(child),
              seqs(child),
              values(parent),
              keys(parent),
              seqs(parent),
            )
          )
        then
          swap(child, parent)
          child = parent
        else child = 0
      }

    private def siftDown(start: Int): Unit =
      var parent = start
      var walking = true
      while (walking) {
        val left = (parent << 1) + 1
        if (left >= size) then walking = false
        else
          val right = left + 1
          val pick =
            if (
                right < size && worse(
                  values(right),
                  keys(right),
                  seqs(right),
                  values(left),
                  keys(left),
                  seqs(left),
                )
              )
            then right
            else left
          if (
              worse(
                values(pick),
                keys(pick),
                seqs(pick),
                values(parent),
                keys(parent),
                seqs(parent),
              )
            )
          then
            swap(pick, parent)
            parent = pick
          else walking = false
      }

    private def swap(left: Int, right: Int): Unit =
      val key = keys(left)
      keys(left) = keys(right)
      keys(right) = key
      val value = values(left)
      values(left) = values(right)
      values(right) = value
      val seq = seqs(left)
      seqs(left) = seqs(right)
      seqs(right) = seq
      val keyOk = keyPresent(left)
      keyPresent(left) = keyPresent(right)
      keyPresent(right) = keyOk
      val valueOk = valuePresent(left)
      valuePresent(left) = valuePresent(right)
      valuePresent(right) = valueOk

    /** True when `a` should appear after `b` in (value DESC, key ASC, seq ASC). */
    private def worse(
        aValue: Int,
        aKey: Int,
        aSeq: Int,
        bValue: Int,
        bKey: Int,
        bSeq: Int,
    ): Boolean =
      if (aValue != bValue) then aValue < bValue
      else if (aKey != bKey) then aKey > bKey
      else aSeq > bSeq

    /** True when `a` should appear before `b`. */
    private def better(
        aValue: Int,
        aKey: Int,
        aSeq: Int,
        bValue: Int,
        bKey: Int,
        bSeq: Int,
    ): Boolean =
      worse(bValue, bKey, bSeq, aValue, aKey, aSeq)
