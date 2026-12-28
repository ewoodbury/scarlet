package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnHash, GroupByKey, IntLongMap}

import Executor.Columns

/**
 * `groupByKey` of an int-to-long `mapValues`.
 *
 * The scan under the map is interpreted, then [[IntLongMap.widen]] runs the function once on each
 * present value. Interpreting the map node as well would run it twice. A null input value stays
 * null and the function is not called.
 * [[com.ewoodbury.scarlet.columnar.internal.HashExchange.partitionAll]] then drops a null key and
 * keeps that null value. The int key table builds the lists. This is not `reduceByKey`, and this
 * group does not spill. The widened batches and the int key table are reserved against the active
 * query's memory account once, before the table is built, and released on return.
 */
private[execution] object IntLongGroup:

  def columns(
      child: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = child match
    case PhysicalOp.IntLongMapValue(under, mapper) =>
      val pairs = RunNarrow.pairsOf(
        RunColumns.interpretAt(under, None, preserveAbsence, ordinals),
      )
      val fn = longValue(mapper)
      Columns.GroupedIntLongs(
        reserved(retainedEstimate(pairs.iterator.map(_.length).sum)) {
          val widened = pairs.map(batch => IntLongMap.widen(batch, 0, batch.length, fn))
          GroupByKey.intLong(
            widened,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
          )
        },
      )
    case _ =>
      throw new IllegalStateException("int-long groupByKey expected mapValues to long")

  /** Runs `body` with one reservation against the active query's memory account. */
  private def reserved[A](estimate: Long)(body: => A): A =
    PhysicalPlanner.activeQueryContext.memory.withReservation(estimate)(body)

  /** Retained bytes for `rows` int-long rows plus the int key table over them. */
  private def retainedEstimate(rows: Int): Long =
    if rows == 0 then 0L
    else WideGroupSpill.retainedBytes(rows, 2) + 8L * ColumnHash.tableSize(rows)

  /** Named erasure boundary. [[FunctionWitness.declaredIntToLong]] checked `apply$mcJI$sp`. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def longValue(mapper: Any): Int => Long =
    mapper.asInstanceOf[Int => Long]
