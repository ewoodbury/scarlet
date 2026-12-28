package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{TablePredicate, TableSource}

/**
 * A [[TableSource]] that can decode row groups in bounded chunks directly on parallel worker
 * threads, passing each surviving chunk's projected [[WideInput]] columns to a per-worker
 * accumulator without materializing whole row-group batches.
 */
private[scarlet] trait ChunkedTableSource extends TableSource:

  /**
   * Decodes all surviving row groups in parallel across up to `workers` decode threads. Each
   * worker initializes its own state via `newState()`, receives each surviving chunk's projected
   * columns (aligned to `projection.getOrElse(schema.map(_.name))`) and row count via `onChunk`,
   * and returns its final state.
   */
  def foldChunks[S](
      projection: Option[Seq[String]],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomColumn: Option[String],
      compares: Vector[ScanColumnCompare],
      workers: Int,
      newState: () => S,
      onChunk: (S, Vector[WideInput], Int, Int, Int) => Unit,
  ): Vector[S]
