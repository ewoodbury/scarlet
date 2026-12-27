package com.ewoodbury.scarlet.execution

import scala.collection.mutable

import com.ewoodbury.scarlet.core.internal.{Plan, StageId}

/**
 * Row shuffles for the typed sorts. The caller supplies the key and the ordering. A null component
 * is replaced only in the order key. The original row stays null.
 */
private[execution] object SortStages:

  /** Effective string key. A null key orders as `""`. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def stringKey(pair: (String, Int)): String =
    pair._1 match
      case null => ""
      case key => key

  /**
   * Order key for `(Long, Long)` value sort: value descending, then key ascending. A null orders
   * as zero. The pair itself is not rewritten.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.Product",
    ),
  )
  def longValueKey(pair: (Long, Long)): (Long, Long) =
    (longOrZero(pair.productElement(1)), longOrZero(pair.productElement(0)))

  /**
   * Order key for `(String, Int)` value sort: value descending, then key ascending. A null value
   * orders as zero. A null key orders as `""`. The pair itself is not rewritten.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.Product",
    ),
  )
  def stringValueKey(pair: (String, Int)): (Int, String) =
    (intOrZero(pair.productElement(1)), stringOrEmpty(pair.productElement(0)))

  /** Effective int key of `(Int, Long)`. A null key orders as zero. The pair is not rewritten. */
  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Product"))
  def intLongKey(pair: (Int, Long)): Int =
    intOrZero(pair.productElement(0))

  /**
   * Order key for `(Int, Long)` value sort: value descending, then key ascending. A null orders as
   * zero. The pair itself is not rewritten.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Product"))
  def intLongValueKey(pair: (Int, Long)): (Long, Int) =
    (longOrZero(pair.productElement(1)), intOrZero(pair.productElement(0)))

  /**
   * Range-partitions and locally sorts. The typed sorts share this shuffle. The caller supplies
   * the key function and the ordering.
   */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  def shuffle[A, B](
      ctx: StageBuilder.BuildContext,
      source: Plan[A],
      keyFunc: A => B,
      ordering: Ordering[B],
      plan: Plan[?],
      builderMap: mutable.Map[StageId, StageBuilder.StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[?]]) =
    val (sourceStageId, _) =
      StageBuilder.buildStagesFromPlan(ctx, source, builderMap, dependencies)
    val numPartitions = ctx.query.conf.defaultPartitions
    val shuffleId = StageBuilder.createShuffleStageUnified(
      ctx,
      Seq(sourceStageId),
      SortByWideOp(
        SortWideOpMeta(
          numPartitions = numPartitions,
          keyFunc = keyFunc,
          ordering = ordering,
        ),
      ),
      builderMap,
      dependencies,
    )
    (shuffleId, Some(plan))

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private inline def orDefault[V: scala.reflect.ClassTag](cell: Any, zero: V): V =
    cell match
      case value: V => value
      case _ => zero

  private def longOrZero(cell: Any): Long = orDefault(cell, 0L)

  private def intOrZero(cell: Any): Int = orDefault(cell, 0)

  private def stringOrEmpty(cell: Any): String = orDefault(cell, "")
