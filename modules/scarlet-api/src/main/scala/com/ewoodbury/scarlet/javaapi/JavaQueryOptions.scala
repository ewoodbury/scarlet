package com.ewoodbury.scarlet.javaapi

import java.time.Duration
import java.util.concurrent.TimeUnit

import scala.concurrent.duration.FiniteDuration

import com.ewoodbury.scarlet.core.QueryOptions

/**
 * Per-query bounds for one action, with Java types at the boundary: a working-set memory limit,
 * per-query spill caps, a timeout as a `java.time.Duration`, and a [[JavaCancellation]] handle.
 * Build one with `JavaQueryOptions.builder`; every field defaults to today's behavior (no limit,
 * the process spill caps, no timeout, no cancellation). The options apply to the action that takes
 * them only and never mutate the process conf.
 */
final class JavaQueryOptions private[javaapi] (private[javaapi] val options: QueryOptions)

/** Builds [[JavaQueryOptions]] values. */
object JavaQueryOptions:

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
      spillMaxFiles: Option[Int],
      spillMaxBytes: Option[Long],
      timeout: Option[FiniteDuration],
      cancellation: Option[JavaCancellation],
  ):

    /**
     * Bounds the accounted working set the execution engine reserves for the query to `bytes`; it
     * is not a hard heap cap. A reservation over the limit fails the query with
     * `MemoryLimitExceededException`.
     */
    def memoryLimitBytes(bytes: Long): Builder =
      new Builder(Some(bytes), spillMaxFiles, spillMaxBytes, timeout, cancellation)

    /** Exclusive cap on the files one spill store may publish for this query. */
    def spillMaxFiles(files: Int): Builder =
      new Builder(memoryLimitBytes, Some(files), spillMaxBytes, timeout, cancellation)

    /** Exclusive cap on the bytes one spill store may publish for this query. */
    def spillMaxBytes(bytes: Long): Builder =
      new Builder(memoryLimitBytes, spillMaxFiles, Some(bytes), timeout, cancellation)

    /**
     * Fails the query with `java.util.concurrent.TimeoutException` when `timeout` elapses, at its
     * next checkpoint. Cancellation is cooperative: a single long user function is not preempted.
     */
    def timeout(timeout: Duration): Builder =
      new Builder(
        memoryLimitBytes,
        spillMaxFiles,
        spillMaxBytes,
        Some(durationOf(timeout)),
        cancellation,
      )

    /**
     * Guards the query with `cancellation`: calling its `cancel` from any thread stops the query
     * at its next checkpoint with `java.util.concurrent.CancellationException`.
     */
    def cancellation(cancellation: JavaCancellation): Builder =
      new Builder(memoryLimitBytes, spillMaxFiles, spillMaxBytes, timeout, Some(cancellation))

    /** Builds the options; every field left unset keeps its default. */
    def build(): JavaQueryOptions =
      new JavaQueryOptions(
        QueryOptions(
          memoryLimitBytes,
          spillMaxFiles,
          spillMaxBytes,
          timeout,
          cancellation.map(handle => handle.token),
        ),
      )

  private def durationOf(timeout: Duration): FiniteDuration =
    FiniteDuration(timeout.toNanos, TimeUnit.NANOSECONDS)
