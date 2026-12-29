package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{TablePredicate, TableSource}

/**
 * Where the rows of one batch come from: `rows` rows of row group `group`, from its chunks `first`
 * to `last`. These chunks are in one `piece` of the group. A worker gets all rows of a piece in
 * order, but other workers may get the pieces before and after it.
 */
private[scarlet] final case class ChunkSpan(
    rows: Int,
    group: Int,
    first: Int,
    last: Int,
    piece: Int,
)

/**
 * A [[TableSource]] that can decode row groups in bounded chunks directly on parallel worker
 * threads, passing each surviving chunk's projected [[WideInput]] columns to a per-worker
 * accumulator without materializing whole row-group batches.
 */
private[scarlet] trait ChunkedTableSource extends TableSource:

  /**
   * Decodes all surviving row groups in parallel across up to `workers` decode threads. Each
   * worker initializes its own state via `newState()`, receives each surviving chunk's projected
   * columns (aligned to `projection.getOrElse(schema.map(_.name))`) and where they come from via
   * `onChunk`, and returns its final state. `onChunk` answers true when nothing it keeps reads the
   * arrays of the columns again, so that the source may write its next rows there.
   */
  def foldChunks[S](
      projection: Option[Seq[String]],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomColumn: Option[String],
      compares: Vector[ScanColumnCompare],
      workers: Int,
      newState: () => S,
      onChunk: (S, Vector[WideInput], ChunkSpan) => Boolean,
  ): Vector[S]
