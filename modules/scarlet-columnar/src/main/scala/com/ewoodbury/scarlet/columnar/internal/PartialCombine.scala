package com.ewoodbury.scarlet.columnar.internal

/**
 * Partial-aggregate each morsel, then merge the partials of one input batch.
 *
 * The merge is the map-side combine: one partial per input batch goes to the exchange, instead of
 * one partial per morsel. A batch that is already a single morsel keeps that partial. Input
 * batches stay separate, so the exchange still sees one partial from each of them.
 */
private[scarlet] object PartialCombine:

  def perBatch(
      batches: Vector[ColumnBatch],
      batchSize: Int,
      parallelism: Int,
      partial: ColumnBatch => ColumnBatch,
      merge: ColumnBatch => ColumnBatch,
  ): Vector[ColumnBatch] =
    require(batchSize > 0, s"batch size must be positive, got $batchSize")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    if (batches.isEmpty) then Vector.empty
    else
      val (sizes, partials) = partialMorsels(batches, batchSize, parallelism, partial)
      mergeMorsels(sizes, partials, parallelism, merge)

  /**
   * [[perBatch]] for a selection. Each live prefix `[0, count)` is cut into index ranges of
   * `batchSize`. The id array is not copied. A `count` of zero is one empty range, so the exchange
   * still sees one partial per input batch. The partials are dense, and [[mergeMorsels]] combines
   * them.
   */
  def perBatchSelected(
      selected: Vector[Selected],
      batchSize: Int,
      parallelism: Int,
      partial: (Selected, Int, Int) => ColumnBatch,
      merge: ColumnBatch => ColumnBatch,
  ): Vector[ColumnBatch] =
    require(batchSize > 0, s"batch size must be positive, got $batchSize")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    if (selected.isEmpty) then Vector.empty
    else
      val groups = selected.map(one => ranges(one, batchSize))
      val partials = MorselScheduler.map(groups.flatten, parallelism) { (_, span) =>
        partial(span.selected, span.from, span.until)
      }
      mergeMorsels(groups.map(_.length), partials, parallelism, merge)

  /** One partial per morsel, in input order. `sizes` counts the morsels of each input batch. */
  def partialMorsels(
      batches: Vector[ColumnBatch],
      batchSize: Int,
      parallelism: Int,
      partial: ColumnBatch => ColumnBatch,
  ): (Vector[Int], Vector[ColumnBatch]) =
    require(batchSize > 0, s"batch size must be positive, got $batchSize")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    val groups = batches.map(batch => ColumnBatches.slice(batch, batchSize))
    val partials = MorselScheduler.map(groups.flatten, parallelism) { (_, morsel) =>
      partial(morsel)
    }
    (groups.map(_.length), partials)

  /**
   * [[mergeMorsels]] on the calling thread. Same grouping, same merge, same visit per gathered
   * piece. A handful of short partials costs more to dispatch than to combine.
   */
  def mergeOnCaller(
      sizes: Vector[Int],
      partials: Vector[ColumnBatch],
      merge: ColumnBatch => ColumnBatch,
  ): Vector[ColumnBatch] =
    if (sizes.isEmpty) then Vector.empty
    else
      gather(sizes, partials).map { piece =>
        ColumnMetrics.visit()
        if (piece.combine) then merge(piece.batch) else piece.batch
      }

  /** Merge the morsel partials of each input batch. A single morsel stays as it is. */
  def mergeMorsels(
      sizes: Vector[Int],
      partials: Vector[ColumnBatch],
      parallelism: Int,
      merge: ColumnBatch => ColumnBatch,
  ): Vector[ColumnBatch] =
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    if (sizes.isEmpty) then Vector.empty
    else
      val gathered = gather(sizes, partials)
      MorselScheduler.map(gathered.map(_.batch), parallelism) { (index, batch) =>
        val piece = gathered.lift(index).getOrElse {
          throw new IllegalArgumentException(s"missing partial $index")
        }
        if (piece.combine) then merge(batch) else batch
      }

  /**
   * One group of partials per input batch, in batch order. `sizes` counts the partials of each
   * batch. The partials are not concatenated.
   */
  private[columnar] def groupPartials(
      sizes: Vector[Int],
      partials: Vector[ColumnBatch],
  ): Vector[Vector[ColumnBatch]] =
    val seed: (Vector[ColumnBatch], Vector[Vector[ColumnBatch]]) =
      (partials, Vector.empty[Vector[ColumnBatch]])
    val (left, groups) = sizes.foldLeft(seed) { (state, size) =>
      val (rest, acc) = state
      require(size > 0, s"morsel group size must be positive, got $size")
      val (group, tail) = rest.splitAt(size)
      if (group.length != size) then
        throw new IllegalArgumentException(
          s"morsel group has ${group.length} partials, expected $size",
        )
      (tail, acc :+ group)
    }
    if (left.nonEmpty) then
      throw new IllegalArgumentException(s"${left.length} partials were not grouped")
    groups

  private final case class Span(selected: Selected, from: Int, until: Int)

  /** Index ranges of one live prefix. `count == 0` is one empty range. The id array is shared. */
  private def ranges(one: Selected, batchSize: Int): Vector[Span] =
    ColumnBatches.cuts(one.count, batchSize).map { case (start, length) =>
      Span(one, start, start + length)
    }

  private final case class Piece(batch: ColumnBatch, combine: Boolean)

  private def gather(sizes: Vector[Int], partials: Vector[ColumnBatch]): Vector[Piece] =
    val seed: (Vector[ColumnBatch], Vector[Piece]) = (partials, Vector.empty[Piece])
    val (left, pieces) = sizes.foldLeft(seed) { (state, size) =>
      val (rest, acc) = state
      val (group, tail) = rest.splitAt(size)
      val piece =
        if (size <= 1) then
          Piece(
            group.headOption.getOrElse(
              throw new IllegalArgumentException("morsel group is empty"),
            ),
            combine = false,
          )
        else Piece(ColumnBatches.concat(group), combine = true)
      (tail, acc :+ piece)
    }
    if (left.nonEmpty) then
      throw new IllegalArgumentException(s"${left.length} partials were not grouped")
    pieces
