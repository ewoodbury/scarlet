package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  ColumnBatches,
  KeyHash,
  WideGroup,
  WideGroupList,
}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.Measure

/**
 * Thread-local pre-aggregation ahead of the [[ColumnGroup]] exchange. Each worker folds its own
 * run of batches into a partial table, and only those partial rows are exchanged and merged. A
 * partial table has the group output shape, so it merges as a group of its own: counts, sums, and
 * present counts add, and min and max fold again. An average is a sum and a present count, so it
 * needs nothing extra.
 *
 * It runs only when a sample of the keys shows the input shrinking by [[MinShrink]] or more, and
 * by at least four times the worker count. Each worker emits its own partial row per group, so a
 * smaller repeat factor leaves the exchange about as many rows as the input and pays for a second
 * fold.
 */
private[execution] object LocalGroup:

  /** Sampled rows per sampled group at or above which the local fold runs. */
  val MinShrink = 8

  /**
   * Sampled repeats required per worker. Below this, the partial rows of every worker together are
   * not enough smaller than the input to pay for the local fold.
   */
  private val RepeatsPerWorker = 4

  /** Rows of each key, on average, that make a fold of nearby rows worth its table. */
  private val NearRepeats = 8.0

  /** Rows of each key that make a fold per worker worth it when one table finishes them all. */
  private val SomeRepeats = 4L

  /** Bits that count the keys of nearby rows: a few for each row of a sample. */
  private val MarkBits = 1 << 17

  /** Sampled first-key values per bucket at or above which a multi-key split uses it alone. */
  private val MinPerBucket = 8

  /** Keys are sampled in this many windows spread evenly over the input. */
  private val Windows = 8

  /** Rows per sampled window: the whole sample is about `Windows * WindowRows` rows. */
  private val WindowRows = 512

  /**
   * The most recent sample on this thread, reused when `shrinks` and `spreads` judge the same
   * input. Holds both the full-key hashes and the first-key hashes from the same walk, so a
   * multi-key decision samples once. Keyed by batch identity: partial batches from a local fold
   * are a different vector and are sampled afresh.
   *
   * Held through a `WeakReference`, so a finished query's batches stay reachable only while
   * something else holds them; pool threads do not keep the last query's data alive.
   */
  private final case class Sampled(
      batches: Vector[ColumnBatch],
      keys: Vector[Int],
      hashes: Array[Int],
      firstHashes: Array[Int],
  )

  private val sampleCache = new ThreadLocal[Option[java.lang.ref.WeakReference[Sampled]]] {
    override def initialValue(): Option[java.lang.ref.WeakReference[Sampled]] = None
  }

  /** The cached sample, when the weak entry still holds one. */
  private def cachedSample(): Option[Sampled] =
    sampleCache.get().flatMap(ref => Option(ref.get()))

  /** How a list of partial tables becomes final groups. */
  final case class Merge(keys: Vector[Int], measures: Vector[Measure])

  /** A partial table per worker, its fields, and the group over them that finishes the query. */
  final case class Partials(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      merge: Merge,
  ):

    /** Folds one bucket of partial rows and drops the count of partial rows. */
    def finish(bucket: Seq[ColumnBatch]): (Vector[ColumnField], ColumnBatch) =
      val (_, merged) = WideGroup
        .listed(bucket, fields, merge.keys, merge.measures)
        .getOrElse(WideGroupList.aggregate(bucket, fields, merge.keys, merge.measures))
      val columns = merged.columns.toVector.patch(merge.keys.size, Nil, 1)
      (fields, new ColumnBatch(columns.map(_.logicalType), columns, merged.length))

  /**
   * The partial tables of `batches`, or None when this group must scatter its rows: a distinct,
   * float, bool, or byte measure, a key the local kernels do not group, too little shrinkage, or a
   * working set that could spill.
   */
  def partials(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  )(
      fold: (Seq[ColumnBatch], Vector[ColumnField]) => (Vector[ColumnField], ColumnBatch),
  ): Option[Partials] =
    val rows = batches.iterator.map(_.length).sum
    val estimate = WideGroupSpill.retainedBytes(rows, fields.size)
    val eligible =
      rows > 0 && keys.distinct.size == keys.size && keys.forall(groups(fields, _)) &&
        measures.forall(mergeable(fields, _)) && !query.memory.shouldSpill(estimate)
    val par = math.max(query.conf.threadPoolSize, 1)
    Option.when(eligible && shrinks(batches, keys, rows, par)) {
      val runs = split(batches, rows, par)
      // The fold reserves what its table takes.
      val folded = query.mapMorsels(runs, par)((_, run) => fold(run, fields))
      val outFields = folded.headOption
        .map(_._1)
        .getOrElse(throw new IllegalStateException("a local group has no run"))
      Partials(folded.map(_._2), outFields, mergeOf(keys.size, measures))
    }

  /**
   * Whether the sampled keys repeat enough for a local fold on `par` workers: at least
   * [[MinShrink]] times each, and at least [[RepeatsPerWorker]] times each worker.
   */
  def shrinks(batches: Vector[ColumnBatch], keys: Vector[Int], rows: Int, par: Int): Boolean =
    val hashes = sample(batches, keys, rows)._1
    val need = math.max(MinShrink.toLong, par.toLong * RepeatsPerWorker)
    distinct(hashes).toLong * need <= hashes.length.toLong

  /** Whether the sampled keys repeat [[SomeRepeats]] times each on average. */
  def repeats(batches: Vector[ColumnBatch], keys: Vector[Int], rows: Int): Boolean =
    val hashes = sample(batches, keys, rows)._1
    distinct(hashes).toLong * SomeRepeats <= hashes.length.toLong

  /**
   * Whether the rows of `batches`, read one after another from the file, hold each key at least
   * [[NearRepeats]] times. A fold of each such stretch then sends an exchange far fewer rows, even
   * when the whole table has too many keys for one table per worker.
   */
  def repeatsNearby(batches: Vector[ColumnBatch], keys: Vector[Int]): Boolean =
    val rows = batches.iterator.map(_.length).sum
    val marks = new Array[Long](MarkBits >>> 6)
    batches.foreach(batch => mark(KeyHash.of(batch, keys), batch.length, marks))
    val clear = marks.iterator.map(word => 64 - java.lang.Long.bitCount(word)).sum
    // Linear counting: the share of bits still clear tells how many keys were marked.
    clear > 0 &&
    -MarkBits.toDouble * math.log(clear.toDouble / MarkBits) * NearRepeats <= rows.toDouble

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def mark(hashAt: Int => Int, rows: Int, marks: Array[Long]): Unit =
    var row = 0
    while row < rows do
      val at = hashAt(row) & (MarkBits - 1)
      marks(at >>> 6) |= 1L << at
      row += 1

  /**
   * Whether the sampled values of `key` alone are numerous enough to fill `width` buckets evenly.
   * A split on that key then needs no hash of the other keys.
   */
  def spreads(batches: Vector[ColumnBatch], key: Int, width: Int): Boolean =
    val rows = batches.iterator.map(_.length).sum
    distinct(firstSample(batches, key, rows)).toLong >= width.toLong * MinPerBucket

  /** The first-key hashes from the cached walk when it judged this input, else a fresh walk. */
  private def firstSample(batches: Vector[ColumnBatch], key: Int, rows: Int): Array[Int] =
    cachedSample() match
      case Some(cached) if (cached.batches eq batches) && cached.keys.headOption.contains(key) =>
        cached.firstHashes
      case _ => sample(batches, Vector(key), rows)._1

  /** How many different values `hashes` holds. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[execution] def distinct(hashes: Array[Int]): Int =
    val slots = Integer.highestOneBit(math.max(hashes.length, 8)) << 2
    // Zero marks an empty slot, so a zero hash is counted apart.
    val seen = new Array[Int](slots)
    var zero = 0
    var found = 0
    var i = 0
    while i < hashes.length do
      val hash = hashes(i)
      if hash == 0 then zero = 1
      else
        var at = (hash * 0x9e3779b9) >>> 7 & (slots - 1)
        while seen(at) != 0 && seen(at) != hash do at = (at + 1) & (slots - 1)
        if seen(at) == 0 then
          seen(at) = hash
          found += 1
      i += 1
    found + zero

  /**
   * The full-key hashes and first-key hashes of every row of a small input, else of [[Windows]]
   * evenly spaced windows of [[WindowRows]] consecutive rows. Consecutive rows keep the repeats of
   * clustered keys visible. The sample is about 4,096 hashes, gathered in a single primitive walk
   * over both key sets and reused for the next decision on the same input.
   */
  private def sample(
      batches: Vector[ColumnBatch],
      keys: Vector[Int],
      rows: Int,
  ): (Array[Int], Array[Int]) =
    cachedSample() match
      case Some(cached) if (cached.batches eq batches) && cached.keys == keys =>
        (cached.hashes, cached.firstHashes)
      case _ =>
        val (hashes, firstHashes) = gather(batches, keys, rows)
        sampleCache.set(
          Some(new java.lang.ref.WeakReference(Sampled(batches, keys, hashes, firstHashes))),
        )
        (hashes, firstHashes)

  private def gather(
      batches: Vector[ColumnBatch],
      keys: Vector[Int],
      rows: Int,
  ): (Array[Int], Array[Int]) =
    val starts = batches.scanLeft(0)(_ + _.length).toArray
    val windows =
      if rows <= Windows * WindowRows then Array((0, rows))
      else Array.tabulate(Windows)(at => (at * (rows / Windows), WindowRows))
    val size = math.min(rows, Windows * WindowRows)
    val hashes = new Array[Int](size)
    val firstHashes = if keys.size == 1 then hashes else new Array[Int](size)
    val first = keys match
      case head +: _ => head
      case _ => throw new IllegalArgumentException("a sample needs at least one key")
    val filled =
      fillWindows(windows, 0, batches.toArray, starts, keys, first, hashes, firstHashes, 0)
    (java.util.Arrays.copyOf(hashes, filled), java.util.Arrays.copyOf(firstHashes, filled))

  private def fillWindows(
      windows: Array[(Int, Int)],
      at: Int,
      batches: Array[ColumnBatch],
      starts: Array[Int],
      keys: Vector[Int],
      first: Int,
      hashes: Array[Int],
      firstHashes: Array[Int],
      filled: Int,
  ): Int =
    if at >= windows.length then filled
    else
      val (from, length) = windows(at)
      val next =
        fillBatches(batches, starts, 0, from, length, keys, first, hashes, firstHashes, filled)
      fillWindows(windows, at + 1, batches, starts, keys, first, hashes, firstHashes, next)

  private def fillBatches(
      batches: Array[ColumnBatch],
      starts: Array[Int],
      batchAt: Int,
      from: Int,
      length: Int,
      keys: Vector[Int],
      first: Int,
      hashes: Array[Int],
      firstHashes: Array[Int],
      filled: Int,
  ): Int =
    if batchAt >= batches.length then filled
    else
      val batch = batches(batchAt)
      val low = math.max(from - starts(batchAt), 0)
      val high = math.min(from + length - starts(batchAt), batch.length)
      val next =
        if low >= high then filled
        else
          fillRows(
            batch,
            KeyHash.of(batch, keys),
            KeyHash.of(batch, Vector(first)),
            low,
            high,
            hashes,
            firstHashes,
            filled,
          )
      fillBatches(
        batches,
        starts,
        batchAt + 1,
        from,
        length,
        keys,
        first,
        hashes,
        firstHashes,
        next,
      )

  private def fillRows(
      batch: ColumnBatch,
      hashAt: Int => Int,
      firstHashAt: Int => Int,
      row: Int,
      high: Int,
      hashes: Array[Int],
      firstHashes: Array[Int],
      filled: Int,
  ): Int =
    if row >= high then filled
    else
      hashes(filled) = hashAt(row)
      firstHashes(filled) = firstHashAt(row)
      fillRows(batch, hashAt, firstHashAt, row + 1, high, hashes, firstHashes, filled + 1)

  /**
   * At most about `par` runs of consecutive batches with near-equal rows. A batch longer than a
   * run is sliced, so one large input batch still folds on every worker.
   */
  private[execution] def split(
      batches: Vector[ColumnBatch],
      rows: Int,
      par: Int,
  ): Vector[Vector[ColumnBatch]] =
    val target = math.max((rows + par - 1) / par, 1)
    val pieces = batches.flatMap { batch =>
      if batch.length <= target then Vector(batch) else ColumnBatches.slice(batch, target)
    }
    val starts = pieces.scanLeft(0)(_ + _.length)
    pieces.zip(starts).groupBy((_, start) => start / target).toVector.sortBy(_._1).map {
      (_, run) => run.map(_._1)
    }

  private[execution] def groups(fields: Vector[ColumnField], key: Int): Boolean =
    fields.lift(key).map(_.kind).exists(KeyHash.supports)

  /** Float sums depend on addition order, so they keep the order the exchange gives them. */
  private[execution] def mergeable(fields: Vector[ColumnField], measure: Measure): Boolean =
    val kind = fields.lift(measure.source).map(_.kind)
    val plain = kind.exists {
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 => true
      case ColumnKind.Decimal(_, _) => true
      case _ => false
    }
    val temporal = kind.exists {
      case ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time => true
      case _ => false
    }
    measure match
      case Measure.Sum(_) => plain && !kind.contains(ColumnKind.Utf8)
      case Measure.Min(_) | Measure.Max(_) | Measure.Present(_) => plain || temporal
      case Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) |
          Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
        false

  /** A partial row is the keys, the row count, then one column per measure. */
  private[execution] def mergeOf(keys: Int, measures: Vector[Measure]): Merge =
    val counted: Measure = Measure.Sum(keys)
    val merged = measures.zipWithIndex.map { (measure, index) =>
      val at = keys + 1 + index
      measure match
        case Measure.Min(_) => Measure.Min(at)
        case Measure.Max(_) => Measure.Max(at)
        case Measure.Sum(_) | Measure.Present(_) | Measure.Distinct(_) | Measure.StdDev(_, _) |
            Measure.Variance(_, _) | Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
          Measure.Sum(at)
    }
    Merge(Vector.range(0, keys), counted +: merged)
