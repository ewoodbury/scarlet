package com.ewoodbury.scarlet.core.internal

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}

import scala.concurrent.duration.FiniteDuration

import com.ewoodbury.scarlet.core.{CancellationToken, QueryOptions}

/** Internal per-query spill caps, hidden from the public bytecode of [[QueryOptions]]. */
private[scarlet] final class SpillCaps(val files: Option[Int], val bytes: Option[Long])

/** Internal factories and spill-cap readers for [[QueryOptions]]. */
private[scarlet] object QueryOptionsAccess:

  private val ctor: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[QueryOptions], MethodHandles.lookup())
      .findConstructor(
        classOf[QueryOptions],
        MethodType.methodType(
          java.lang.Void.TYPE,
          classOf[Option[?]],
          classOf[SpillCaps],
          classOf[Option[?]],
          classOf[Option[?]],
          classOf[Option[?]],
          classOf[Option[?]],
        ),
      )

  private val spillGetter: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[QueryOptions], MethodHandles.lookup())
      .findGetter(classOf[QueryOptions], "spill", classOf[SpillCaps])

  def build(
      memoryLimitBytes: Option[Long],
      spill: SpillCaps,
      timeout: Option[FiniteDuration],
      cancellation: Option[CancellationToken],
      maxInputRows: Option[Long],
      maxResultRows: Option[Long],
  ): QueryOptions =
    ctor.invoke(
      memoryLimitBytes,
      spill,
      timeout,
      cancellation,
      maxInputRows,
      maxResultRows,
    ) match
      case found: QueryOptions => found
      case _ => throw new IllegalStateException("QueryOptions constructor returned another type")

  def withSpill(
      memoryLimitBytes: Option[Long] = None,
      spillMaxFiles: Option[Int] = None,
      spillMaxBytes: Option[Long] = None,
      timeout: Option[FiniteDuration] = None,
      cancellation: Option[CancellationToken] = None,
      maxInputRows: Option[Long] = None,
      maxResultRows: Option[Long] = None,
  ): QueryOptions =
    build(
      memoryLimitBytes,
      SpillCaps(spillMaxFiles, spillMaxBytes),
      timeout,
      cancellation,
      maxInputRows,
      maxResultRows,
    )

  private def spillOf(options: QueryOptions): SpillCaps =
    spillGetter.invoke(options) match
      case found: SpillCaps => found
      case _ => throw new IllegalStateException("QueryOptions is missing its spill caps")

  def spillMaxFiles(options: QueryOptions): Option[Int] = spillOf(options).files

  def spillMaxBytes(options: QueryOptions): Option[Long] = spillOf(options).bytes
