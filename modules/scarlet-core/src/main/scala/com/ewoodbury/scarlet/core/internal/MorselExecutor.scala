package com.ewoodbury.scarlet.core.internal

/**
 * Runs morsel work on a pool owned by the runtime. [[shutdown]] / [[close]] releases that pool.
 * The process-wide compatibility executor used when no explicit context is in scope is not closed
 * by a runtime that merely shares it.
 */
private[scarlet] trait MorselExecutor extends AutoCloseable:
  def map[M, A](morsels: Vector[M], parallelism: Int)(worker: (Int, M) => A): Vector[A]

  /** [[map]] for steps inside one pass over a batch, which are not visits to a morsel. */
  def mapSteps[M, A](steps: Vector[M], parallelism: Int)(worker: (Int, M) => A): Vector[A] =
    map(steps, parallelism)(worker)

  def mapByThread[M, A](morsels: Vector[M], parallelism: Int)(worker: (Int, M) => A): Vector[A]

  def shutdown(): Unit

  def close(): Unit = shutdown()
