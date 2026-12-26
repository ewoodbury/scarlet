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
   * Sampled repeats required per worker. Below this, the partial rows of every worker together
   * are not enough smaller than the input to pay for the local fold.
   */
  private val RepeatsPerWorker = 4

  /** Sampled first-key values per bucket at or above which a multi-key split uses it alone. */
  private val MinPerBucket = 8

  /** Keys are sampled in this many windows spread evenly over the input. */
  private val Windows = 8

  private val WindowRows = 8192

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
      val folded = query.memory.withReservation(estimate) {
        query.mapMorsels(runs, par)((_, run) => fold(run, fields))
      }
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
    val hashes = sample(batches, keys, rows)
    val need = math.max(MinShrink.toLong, par.toLong * RepeatsPerWorker)
    distinct(hashes).toLong * need <= hashes.length.toLong

  /**
   * Whether the sampled values of `key` alone are numerous enough to fill `width` buckets evenly.
   * A split on that key then needs no hash of the other keys.
   */
  def spreads(batches: Vector[ColumnBatch], key: Int, width: Int): Boolean =
    val rows = batches.iterator.map(_.length).sum
    distinct(sample(batches, Vector(key), rows)).toLong >= width.toLong * MinPerBucket

  private def distinct(hashes: Array[Int]): Int =
    java.util.Arrays.sort(hashes)
    hashes.indices.count(at => at == 0 || hashes(at) != hashes(at - 1))

  /**
   * The key hashes of every row of a small input, else of [[Windows]] evenly spaced windows of
   * consecutive rows. Consecutive rows keep the repeats of clustered keys visible.
   */
  private def sample(batches: Vector[ColumnBatch], keys: Vector[Int], rows: Int): Array[Int] =
    val starts = batches.scanLeft(0)(_ + _.length)
    val windows =
      if rows <= Windows * WindowRows then Vector((0, rows))
      else Vector.tabulate(Windows)(at => (at * (rows / Windows), WindowRows))
    windows.iterator.flatMap { (from, length) =>
      batches.iterator.zip(starts.iterator).flatMap { (batch, start) =>
        val low = math.max(from - start, 0)
        val high = math.min(from + length - start, batch.length)
        if low >= high then Iterator.empty[Int]
        else
          val hashAt = KeyHash.of(batch, keys)
          Iterator.range(low, high).map(hashAt)
      }
    }.toArray

  /**
   * At most about `par` runs of consecutive batches with near-equal rows. A batch longer than a
   * run is sliced, so one large input batch still folds on every worker.
   */
  private def split(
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

  private def groups(fields: Vector[ColumnField], key: Int): Boolean =
    fields.lift(key).map(_.kind).exists {
      case ColumnKind.Decimal(_, _) => false
      case kind => KeyHash.supports(kind)
    }

  /** Float sums depend on addition order, so they keep the order the exchange gives them. */
  private def mergeable(fields: Vector[ColumnField], measure: Measure): Boolean =
    val kind = fields.lift(measure.source).map(_.kind)
    val plain = kind.exists {
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 => true
      case ColumnKind.Decimal(_, _) => true
      case _ => false
    }
    measure match
      case Measure.Sum(_) => plain && !kind.contains(ColumnKind.Utf8)
      case Measure.Min(_) | Measure.Max(_) | Measure.Present(_) => plain
      case Measure.Distinct(_) => false

  /** A partial row is the keys, the row count, then one column per measure. */
  private def mergeOf(keys: Int, measures: Vector[Measure]): Merge =
    val counted: Measure = Measure.Sum(keys)
    val merged = measures.zipWithIndex.map { (measure, index) =>
      val at = keys + 1 + index
      measure match
        case Measure.Min(_) => Measure.Min(at)
        case Measure.Max(_) => Measure.Max(at)
        case Measure.Sum(_) | Measure.Present(_) | Measure.Distinct(_) => Measure.Sum(at)
    }
    Merge(Vector.range(0, keys), counted +: merged)
