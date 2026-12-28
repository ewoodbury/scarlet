package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.columnar.internal.*

import Executor.Columns
import RunColumns.interpretAt

/**
 * `reduceByKey` of a triple project whose schema is `[Int32, Int64]`.
 *
 * An int inner hash join under that project sums each probe hit under the projected key.
 * [[com.ewoodbury.scarlet.columnar.internal.JoinWrite]] is not called. Partials are finished by
 * [[com.ewoodbury.scarlet.columnar.internal.TripleIntLongSum.exchange]], the same exchange
 * [[com.ewoodbury.scarlet.columnar.internal.TripleIntLongSum.reduce]] uses, which calls
 * [[com.ewoodbury.scarlet.columnar.internal.HashAggregate.sumInt64]]. The map may replace the join
 * key, so that second exchange stays. Any other project still interprets the child, and a join
 * there still writes its match columns. Each of those morsels is summed with `sumInt64` and folded
 * with [[com.ewoodbury.scarlet.columnar.internal.HashAggregate.mergeSumPartials]].
 *
 * The reducer has to be addition. Any other `(Long, Long) => Long` declines before a sum is
 * published, after the map has run. A map result that is not `(Int, Long)` declines first, with
 * that name. Each call reserves its retained working set against the active query's memory
 * account once, before the hash tables are built, and releases it on return.
 */
private[execution] object IntLongReduce:

  private val columnsCalls = new AtomicInteger

  /** [[columns]] entries since the last [[resetColumnsForTest]]. */
  private[scarlet] def columnsCallsForTest: Int = columnsCalls.get

  /** Clears [[columnsCallsForTest]]. */
  private[scarlet] def resetColumnsForTest(): Unit =
    columnsCalls.set(0)

  def columns(
      child: PhysicalOp,
      reduceFunc: Any,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val _ = columnsCalls.incrementAndGet()
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    child match
      case PhysicalOp.Project(inputOp, mapper) =>
        val absence = preserveAbsence || child.requestsTripleAbsence
        val adapted = TripleToIntLong.adapt(mapper)
        PlanJoin.exchangedJoin(inputOp) match
          case Some((leftOp, rightOp)) if addsLongs(reduceFunc) =>
            Columns.Pairs(
              reserved(floorEstimate) {
                RunJoin.projectSum(leftOp, rightOp, absence, ordinals, adapted)
              },
            )
          case Some((leftOp, rightOp)) =>
            reserved(floorEstimate) {
              RunJoin.projectVisit(leftOp, rightOp, absence, ordinals, adapted)
            }
            throw new ColumnarFallback("int-long reduceByKey is the sum")
          case None if addsLongs(reduceFunc) =>
            val triples = triplesOf(inputOp, selectedPartition, absence, ordinals)
            Columns.Pairs(
              reserved(retainedEstimate(triples.iterator.map(_.length).sum)) {
                TripleIntLongSum.reduce(
                  triples,
                  PhysicalPlanner.shuffleWidth,
                  PhysicalPlanner.parallelism,
                  PhysicalPlanner.batchSize,
                  adapted,
                )
              },
            )
          case None =>
            val triples = triplesOf(inputOp, selectedPartition, absence, ordinals)
            reserved(retainedEstimate(triples.iterator.map(_.length).sum)) {
              TripleIntLongSum.projectAll(
                triples,
                PhysicalPlanner.parallelism,
                PhysicalPlanner.batchSize,
                adapted,
              )
            }
            throw new ColumnarFallback("int-long reduceByKey is the sum")
      case PhysicalOp.IntLongMapValue(inputOp, mapper) if addsLongs(reduceFunc) =>
        // The scan under the map. Interpreting the map node would run the function twice.
        val pairs = RunNarrow.pairsOf(
          interpretAt(inputOp, selectedPartition, preserveAbsence, ordinals),
        )
        Columns.Pairs(
          reserved(retainedEstimate(pairs.iterator.map(_.length).sum)) {
            IntLongMap.reduce(
              pairs,
              PhysicalPlanner.shuffleWidth,
              PhysicalPlanner.parallelism,
              PhysicalPlanner.batchSize,
              longValue(mapper),
            )
          },
        )
      case _: PhysicalOp.IntLongMapValue =>
        throw new ColumnarFallback("int-long reduceByKey is the sum")
      case _ =>
        throw new ColumnarFallback("int-long reduceByKey expected a triple project")

  /** Runs `body` with one reservation against the active query's memory account. */
  private def reserved[A](estimate: Long)(body: => A): A =
    PhysicalPlanner.activeQueryContext.memory.withReservation(estimate)(body)

  /** Retained bytes for `rows` int-long rows plus the partial hash tables over them. */
  private def retainedEstimate(rows: Int): Long =
    WideGroupSpill.retainedBytes(rows, 2) + 8L * ColumnHash.tableSize(rows)

  /** Floor for a call whose input batches are built inside the kernel: one row's worth. */
  private def floorEstimate: Long = retainedEstimate(1)

  private def triplesOf(
      inputOp: PhysicalOp,
      selectedPartition: Option[Int],
      absence: Boolean,
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    tripleBatches(interpretAt(inputOp, selectedPartition, absence, ordinals))

  private def tripleBatches(columns: Columns): Vector[ColumnBatch] =
    columns match
      case Columns.Triples(parts) => parts
      case _ => throw new ColumnarFallback("int-long reduceByKey expected triples")

  /** Named erasure boundary. [[FunctionWitness.declaredIntToLong]] checked `apply$mcJI$sp`. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def longValue(mapper: Any): Int => Long =
    mapper.asInstanceOf[Int => Long]

  /**
   * Addition, checked by calling the function. The body is not read. `max` and `min` miss one of
   * these points and stay on the row path. A reducer that is not `(Long, Long) => Long` is not
   * addition; the caller then runs the map so a non-`(Int, Long)` cell can decline by name.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Equals"))
  private def addsLongs(reduceFunc: Any): Boolean =
    try
      val fn = reduceFunc.asInstanceOf[(Long, Long) => Long]
      fn(1L, 2L) == 3L && fn(5L, 0L) == 5L && fn(-2L, 2L) == 0L
    catch case _: ClassCastException => false
