package com.ewoodbury.scarlet.javaapi

import java.lang.invoke.MethodHandles
import java.time.Duration
import java.util.concurrent.TimeUnit

import scala.annotation.unused
import scala.concurrent.duration.FiniteDuration

import com.ewoodbury.scarlet.core.QueryOptions as CoreQueryOptions
import com.ewoodbury.scarlet.javaapi.internal.{CancellationHandles, QueryOptionsHandles}

/**
 * Per-query bounds for one action, with Java types at the boundary: a working-set memory limit,
 * per-query spill caps, a timeout as a `java.time.Duration`, and a [[Cancellation]] handle. Build
 * one with `QueryOptions.builder`; every field defaults to today's behavior (no memory or row
 * limit, the process spill caps, no timeout, no cancellation). The options apply to the action
 * that takes them only and never mutate the process conf.
 */
final class QueryOptions private[javaapi] (@unused private val options: CoreQueryOptions)

/** Builds [[QueryOptions]] values. */
object QueryOptions:
  QueryOptionsHandles.install(MethodHandles.lookup())

  /** Starts a builder with every field at its default. */
  def builder(): Builder =
    new Builder(None, None, None, None, None)

  /**
   * Sets the fields one at a time and builds the options. The `timeout` is the number of
   * nanoseconds in the `java.time.Duration`; a duration that elapses fails the query at its next
   * checkpoint with `java.util.concurrent.TimeoutException`.
   */
  final class Builder private[javaapi] (
      memoryLimitBytes: Option[Long],
      maxInputRows: Option[Long],
      maxResultRows: Option[Long],
      timeout: Option[FiniteDuration],
      cancellation: Option[Cancellation],
  ):

    /**
     * Bounds the accounted working set the execution engine reserves for the query to `bytes`; it
     * is not a hard heap cap. A reservation over the limit fails the query with
     * `MemoryLimitExceededException`.
     */
    def memoryLimitBytes(bytes: Long): Builder =
      rebuilt(memoryLimitBytes = Some(bytes))

    /**
     * Bounds the leaf source rows of the action. Past this, the action fails with
     * `RowLimitExceededException`, which names the limit. A non-positive value is rejected.
     */
    def maxInputRows(rows: Long): Builder =
      rebuilt(maxInputRows = Some(rows))

    /**
     * Bounds the rows an action returns. Past this, the action fails with
     * `RowLimitExceededException`. A count or other scalar aggregate is not bounded by this. A
     * non-positive value is rejected.
     */
    def maxResultRows(rows: Long): Builder =
      rebuilt(maxResultRows = Some(rows))

    /**
     * Fails the query with `java.util.concurrent.TimeoutException` when `timeout` elapses, at its
     * next checkpoint. Cancellation is cooperative: a single long user function is not preempted.
     */
    def timeout(timeout: Duration): Builder =
      rebuilt(timeout = Some(durationOf(timeout)))

    /**
     * Guards the query with `cancellation`: calling its `cancel` from any thread stops the query
     * at its next checkpoint with `java.util.concurrent.CancellationException`.
     */
    def cancellation(cancellation: Cancellation): Builder =
      rebuilt(cancellation = Some(cancellation))

    /** Builds the options; every field left unset keeps its default. */
    def build(): QueryOptions =
      new QueryOptions(
        CoreQueryOptions(
          memoryLimitBytes = memoryLimitBytes,
          maxInputRows = maxInputRows,
          maxResultRows = maxResultRows,
          timeout = timeout,
          cancellation = cancellation.map(handle => CancellationHandles.token(handle)),
        ),
      )

    private def rebuilt(
        memoryLimitBytes: Option[Long] = this.memoryLimitBytes,
        maxInputRows: Option[Long] = this.maxInputRows,
        maxResultRows: Option[Long] = this.maxResultRows,
        timeout: Option[FiniteDuration] = this.timeout,
        cancellation: Option[Cancellation] = this.cancellation,
    ): Builder =
      new Builder(
        memoryLimitBytes,
        maxInputRows,
        maxResultRows,
        timeout,
        cancellation,
      )

  private def durationOf(timeout: Duration): FiniteDuration =
    FiniteDuration(timeout.toNanos, TimeUnit.NANOSECONDS)
