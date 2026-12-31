package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, KeyRanges, NarrowPipeline}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Groups on a key the input is loaded in order of, such as `l_orderkey` in `lineitem`. Each piece
 * of the input is folded alone. Only the few keys that two pieces share are merged, so no row goes
 * through an exchange.
 */
private[execution] object ClusteredGroup:

  /** Pieces needed before their key ranges say anything about the rest of the input. */
  private val MinPieces = 3

  /** Partial rows that may need a merge, as a share of all: one in this many. */
  private val SharedShare = 4

  /** How much more of a key's span than of the file's rows a sample may cover. */
  private val SampleSlack = 4.0

  /** How far the row groups' ranges of a key may overlap: their sum over the file's range. */
  val MaxSpread = 1.5

  /** Rows below which an exchange costs too little to avoid. */
  private val MinRows = 8192L

  /** The first key whose ranges barely overlap from one piece to the next. */
  def key(pieces: Vector[ColumnBatch], keys: Vector[Int]): Option[Int] =
    val held = pieces.filter(_.length > 0)
    if held.sizeIs < MinPieces then None
    else
      keys.find { at =>
        held.forall(_.columns.lift(at).exists(KeyRanges.covers)) && {
          val ranges = held.flatMap(_.columns.lift(at).flatMap(KeyRanges.of))
          ranges.sizeIs == held.size && KeyRanges.narrow(ranges)
        }
      }

  /**
   * Whether a sample read from `rows` rows of the file covers about as small a part of a key's
   * whole `span` as those are of all `total` rows.
   */
  def follows(
      sample: Vector[ColumnBatch],
      at: Int,
      rows: Long,
      span: Double,
      total: Long,
  ): Boolean =
    val ranges = sample.flatMap(_.columns.lift(at).flatMap(KeyRanges.of))
    val low = ranges.foldLeft(Long.MaxValue)((least, range) => math.min(least, range.low))
    val high = ranges.foldLeft(Long.MinValue)((most, range) => math.max(most, range.high))
    ranges.nonEmpty &&
    (high.toDouble - low.toDouble + 1.0) * total.toDouble <= span * rows.toDouble * SampleSlack

  /** Whether the sampled chunks have a key in order, each from where the last one ended. */
  def inOrder(sample: Vector[ColumnBatch], at: Int): Boolean =
    val ranges = sample.flatMap(_.columns.lift(at).flatMap(KeyRanges.of))
    ranges.lazyZip(ranges.drop(1)).forall((one, next) => one.high <= next.low)

  /**
   * The groups of one partial table that can still count: those that pass `having`, and those of
   * its least and its greatest key, which its neighbours may have rows of. The others are whole
   * when [[KeyRanges.meetAtEnds]] holds for the ranges of all partial tables.
   */
  def cut(
      partial: ColumnBatch,
      fields: Vector[ColumnField],
      at: Int,
      range: KeyRanges.Range,
      having: Vector[NarrowPipeline.Step],
  ): Vector[ColumnBatch] =
    val ends = KeyRanges.ends(range)
    val passed = NarrowPipeline.run(fields, partial, having, 0, partial.length)._2
    Vector(KeyRanges.common(partial, at, ends), KeyRanges.alone(passed, at, ends))
      .filter(_.length > 0)

  /**
   * [[finish]] of tables that were [[cut]] by key `at`, whose ranges before that were `ranges`.
   */
  def finishCut(
      partials: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keyCount: Int,
      measures: Vector[Measure],
      at: Int,
      ranges: Vector[KeyRanges.Range],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val shared = KeyRanges.shared(ranges)
    val split = partials.map(KeyRanges.split(_, at, shared))
    val whole = split.map(_._1).filter(_.length > 0)
    val common = split.map(_._2).filter(_.length > 0)
    val merged =
      if common.isEmpty then Vector.empty[ColumnBatch]
      else
        val merge = LocalGroup.mergeOf(keyCount, measures)
        Vector(LocalGroup.Partials(common, fields, merge).finish(common)._2)
    inParts(whole ++ merged, fields, query)

  /**
   * Finishes partial tables whose leading columns are the group keys. None when too many keys are
   * shared, so the caller merges through its exchange. Groups that `having` drops may be left out,
   * and then they are never copied.
   */
  def finish(
      partials: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keyCount: Int,
      measures: Vector[Measure],
      having: Vector[NarrowPipeline.Step],
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    key(partials, (0 until keyCount).toVector).flatMap { at =>
      val shared = KeyRanges.shared(partials.flatMap(_.columns.lift(at).flatMap(KeyRanges.of)))
      val par = math.max(query.conf.threadPoolSize, 1)
      val common = query
        .mapMorsels(partials, par)((_, part) => KeyRanges.common(part, at, shared))
        .filter(_.length > 0)
      val rows = partials.iterator.map(_.length.toLong).sum
      val commonRows = common.iterator.map(_.length.toLong).sum
      Option.when(commonRows * SharedShare <= rows) {
        val merge = LocalGroup.mergeOf(keyCount, measures)
        val whole = query
          .mapMorsels(partials, par) { (_, part) =>
            // The sums of a shared key are not whole yet, so its rows go whatever the filter says.
            val passed =
              if having.isEmpty then part
              else NarrowPipeline.run(fields, part, having, 0, part.length)._2
            KeyRanges.alone(passed, at, shared)
          }
          .filter(_.length > 0)
        val merged =
          if common.isEmpty then Vector.empty[ColumnBatch]
          else Vector(LocalGroup.Partials(common, fields, merge).finish(common)._2)
        inParts(whole ++ merged, fields, query)
      }
    }

  /**
   * Groups rows that were not folded yet. Rows of a key found in one run only are folded with that
   * run, and the rest are folded together, so any measure is right and each key's rows keep their
   * order. None when no key is clustered, or too many rows have a shared key.
   */
  def rows(batches: Vector[ColumnBatch], keys: Vector[Int], query: QueryContext)(
      fold: Seq[ColumnBatch] => (Vector[ColumnField], ColumnBatch),
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    val held = batches.filter(_.length > 0)
    val total = held.iterator.map(_.length.toLong).sum
    if query.memory.enabled || total < MinRows then None
    else
      key(held, keys).flatMap { at =>
        val par = math.max(query.conf.threadPoolSize, 1)
        val runs = inRuns(held, at, total / (par * 2L) + 1L)
        val shared = KeyRanges.shared(runs.flatMap(span(_, at)))
        val split = query.mapMorsels(runs, par)((_, run) =>
          run.map(batch => KeyRanges.split(batch, at, shared)),
        )
        val common = split.flatMap(_.map(_._2)).filter(_.length > 0)
        val commonRows = common.iterator.map(_.length.toLong).sum
        Option.when(commonRows * SharedShare <= total) {
          val whole = split.map(_.map(_._1).filter(_.length > 0)).filter(_.nonEmpty)
          val groups = if common.isEmpty then whole else whole :+ common
          val done = query.mapMorsels(groups, par)((_, group) => fold(group))
          inParts(done.map(_._2), done.headOption.fold(Vector.empty)(_._1), query)
        }
      }

  /**
   * The groups in as many partitions as an exchange would make, however many pieces there were.
   */
  private def inParts(
      pieces: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      query: QueryContext,
  ): Vector[Partition[WideColumnExchange.ColumnSlice]] =
    val width = math.max(query.conf.defaultPartitions, 1)
    val dealt = pieces.zipWithIndex.groupMap(_._2 % width)(_._1)
    Vector.tabulate(width) { at =>
      val held = dealt.getOrElse(at, Vector(ColumnSlices.empty(fields)))
      Partition(held.map(WideColumnExchange.ColumnSlice(fields, _)))
    }

  /** Batches next to each other in key order, about `target` rows a run, each in input order. */
  private def inRuns(
      batches: Vector[ColumnBatch],
      at: Int,
      target: Long,
  ): Vector[Vector[ColumnBatch]] =
    val sorted = batches.zipWithIndex.sortBy { (batch, _) =>
      batch.columns.lift(at).flatMap(KeyRanges.of).fold(Long.MinValue)(_.low)
    }
    val (done, last, _) = sorted.foldLeft(
      (Vector.empty[Vector[(ColumnBatch, Int)]], Vector.empty[(ColumnBatch, Int)], 0L),
    ) { case ((runs, open, rows), item) =>
      val next = rows + item._1.length
      if next >= target then (runs :+ (open :+ item), Vector.empty[(ColumnBatch, Int)], 0L)
      else (runs, open :+ item, next)
    }
    (if last.isEmpty then done else done :+ last).map(_.sortBy(_._2).map(_._1))

  private def span(run: Vector[ColumnBatch], at: Int): Option[KeyRanges.Range] =
    run.flatMap(_.columns.lift(at).flatMap(KeyRanges.of)).reduceLeftOption { (one, two) =>
      KeyRanges.Range(math.min(one.low, two.low), math.max(one.high, two.high))
    }
