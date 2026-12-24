package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.core.internal.SortKey

/**
 * Top-N and full sort of int pairs by effective value descending, then effective key ascending.
 *
 * A null value or key orders as zero and stays null. Ties keep input order: the earlier source
 * batch, then the smaller row id. The selected and batch entries are [[WideOrder.sort]] and
 * [[WideOrder.top]] on those two keys, the same code as a SQL `ORDER BY`.
 *
 * [[takeOwned]] is a bounded heap over fully present int arrays. A stripe wraps the partition
 * arrays without copying them and runs the typed int filters as chunk kernels of
 * [[NarrowPipeline.foldKept]], the pass a fused SQL filter takes, so each survivor reaches a
 * [[Best]] heap in source order. An empty step list keeps every row. Stripes keep their own heaps
 * and merge once, so the cut does not change the winners.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object IntTopN:

  private val batchCalls = new AtomicInteger

  /**
   * [[sortSelected]] and [[takeSelected]] calls since the last [[resetBatchesForTest]].
   * [[sortBatches]] and [[takeBatches]] count through those entries.
   */
  private[scarlet] def batchCallsForTest: Int = batchCalls.get

  /** Clears [[batchCallsForTest]] and [[bestCallsForTest]]. */
  private[scarlet] def resetBatchesForTest(): Unit =
    batchCalls.set(0)
    bestCalls.set(0)

  private val bestCalls = new AtomicInteger

  /** [[Best]] heaps built since the last [[resetBatchesForTest]]. */
  private[scarlet] def bestCallsForTest: Int = bestCalls.get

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
   * `parallelism` stripes run at once. Each keeps its own [[Best]] of `limit`. The winners line up
   * in source order and one sort cuts them, so a tie still prefers the earlier row.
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
        val keeps = prepare(steps)
        val won = MorselScheduler.map(cut(parts, parallelism), parallelism) { (_, stripe) =>
          ColumnMetrics.fused()
          val best = new Best(math.min(limit, stripe.length))
          NarrowPipeline.foldKept(
            stripe.batch,
            keeps,
            stripe.start,
            stripe.start + stripe.length,
            best,
          )
          best.ranked
        }
        packedPairs(won, limit)

  /**
   * The `limit` best of the packed winners of every stripe or [[Best]], as `[key, value]` pairs.
   * Equal pairs are the same output row, so the packed sort needs no tie on the index.
   */
  def packedPairs(won: Seq[Array[Long]], limit: Int): ColumnBatch =
    val packed = new Array[Long](won.foldLeft(0)(_ + _.length))
    var at = 0
    won.foreach { part =>
      System.arraycopy(part, 0, packed, at, part.length)
      at += part.length
    }
    java.util.Arrays.sort(packed)
    val kept = math.min(limit, packed.length)
    val (keys, values) = (new Array[Int](kept), new Array[Int](kept))
    var slot = 0
    while slot < kept do
      values(slot) = ~(packed(slot) >> 32).toInt
      keys(slot) = packed(slot).toInt ^ Int.MinValue
      slot += 1
    val all = Validity.allValid(kept)
    new ColumnBatch(
      ColumnBatches.emptyIntPairs.schema,
      Vector(Int32Column.of(keys, all, kept), Int32Column.of(values, all, kept)),
      kept,
    )

  /**
   * The heap a fused narrow pass feeds ([[NarrowPipeline.fold]], and [[takeOwned]]): the `limit`
   * best int pairs it is offered, value descending then key ascending. A null key or value is not
   * ranked; it sets [[sawNull]], and the caller then runs a path that orders nulls itself.
   */
  final class Best(limit: Int) extends NarrowPipeline.RowSink:
    val _ = bestCalls.incrementAndGet()
    private val heap = new WideOrder.RowHeap(limit, Earlier)
    private var row = 0
    var sawNull = false

    def add(key: Long, keyPresent: Boolean, value: Long, valuePresent: Boolean): Unit =
      if keyPresent && valuePresent then
        heap.offer(row, (~value << 32) | ((key.toInt ^ Int.MinValue) & 0xffffffffL))
        row += 1
      else sawNull = true

    def keyColumn(column: Column, from: Int, until: Int): Unit = ()

    def ranked: Array[Long] = heap.ranked

  /** Rows arrive in order, so an equal pair keeps the earlier row. */
  private val Earlier: (Int, Int) => Boolean = (left, right) => left < right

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
  private def ordered(
      batches: Vector[ColumnBatch],
      limit: Option[Int],
  ): ColumnBatch =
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
   * Contiguous slices, at most `parallelism` per partition, in source order. Earlier slices take
   * the extra row.
   */
  private[columnar] def cut(
      parts: Vector[(Array[Int], Array[Int])],
      parallelism: Int,
  ): Vector[Stripe] =
    val workers = math.max(parallelism, 1)
    var acc = Vector.empty[Stripe]
    val rows = parts.iterator
    while (rows.hasNext) {
      val (keys, values) = rows.next()
      val length = keys.length
      if (length > 0) then
        val all = Validity.allValid(length)
        val columns =
          Vector(Int32Column.of(keys, all, length), Int32Column.of(values, all, length))
        val batch = new ColumnBatch(ColumnBatches.emptyIntPairs.schema, columns, length)
        val pieces = math.min(workers, length)
        val base = length / pieces
        val extra = length % pieces
        var piece = 0
        var start = 0
        while (piece < pieces) {
          val width = base + (if (piece < extra) then 1 else 0)
          acc = acc :+ new Stripe(batch, start, width)
          start += width
          piece += 1
        }
    }
    acc

  /** One function per step, not one per row. A bare trait is wrapped once here. */
  private def captured(predicate: ColumnKernel.Int32Predicate): Int => Boolean =
    predicate match
      case direct: Selection.Int32Function => direct.call
      case other =>
        val fallback = other
        value => fallback(value)

  private[columnar] def prepare(steps: List[Selection.Step]): List[(Int, Int => Boolean)] =
    steps.map {
      case Selection.Step.Int32(ordinal, predicate) =>
        require(ordinal == 0 || ordinal == 1, s"top-N ordinal $ordinal is not a pair column")
        (ordinal, captured(predicate))
      case other =>
        require(false, s"owned top-N steps are int slots, found $other")
        (0, (_: Int) => false)
    }

  /** One slice of one partition. `batch` wraps the partition arrays; they are not copied. */
  private[columnar] final class Stripe(val batch: ColumnBatch, val start: Int, val length: Int)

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
