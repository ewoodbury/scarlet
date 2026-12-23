package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan, TypedAggregate}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Checksums for a parent above an int-to-long `mapValues`.
 *
 * [[check]] compares the row collect with the kept columnar child. A mismatch throws. [[judge]]
 * returns `GAP` above a ratio of 2 and `OK` otherwise. [[exitCode]] is 1 when any verdict is
 * `FAIL`.
 */
object FoundationParents:

  private val names: Vector[String] = Vector(
    "filter-above",
    "count-above",
    "key-above",
    "reduce-other",
  )

  /**
   * Checksums at `rows`. `count-above`, `filter-above`, and `reduce-other` lower. `key-above` must
   * not. A checksum mismatch throws.
   */
  def check(rows: Int): Unit =
    observe(rows).foreach { one =>
      if !one.matched then
        throw new IllegalStateException(
          s"${one.name} checksums row=${one.rowChecksum} kept=${one.keptChecksum}",
        )
    }

  /** `OK` at a ratio of 2 or below. Above 2 is `GAP`. */
  def judge(ratio: Double): String =
    if ratio > 2.0 then "GAP" else "OK"

  /** `1` when any verdict is `FAIL`. `GAP` stays `0`. */
  def exitCode(verdicts: Seq[String]): Int =
    if verdicts.contains("FAIL") then 1 else 0

  private final case class Observed(name: String, rowChecksum: Long, keptChecksum: Long):
    def matched: Boolean = keptChecksum == rowChecksum

  private def observe(rows: Int): Vector[Observed] =
    names.map(name => observeOne(name, rows))

  private def observeOne(name: String, rows: Int): Observed =
    name match
      case "filter-above" =>
        val data = filtered(rows)
        if PhysicalPlanner.lower(data.plan).isEmpty then
          throw new IllegalStateException(s"$name stayed on rows")
        val lowered = TypedActs
          .tryRun(data.plan)
          .getOrElse(throw new IllegalStateException(s"$name did not run columnar"))
        val kept = lowered.iterator.flatMap(_.data.iterator).toSeq
        watched(name, sumOrdered(collect(data)), sumOrdered(kept))
      case "count-above" =>
        val data = counted(rows)
        if PhysicalPlanner.lower(data.plan).isEmpty then
          throw new IllegalStateException(s"$name stayed on rows")
        watched(name, sumCounts(collect(data)), sumCounts(keptCount(rows)))
      case "key-above" =>
        val data = keyed(rows)
        refuse(name, data.plan)
        watched(name, sumOrdered(collect(data)), sumOrdered(keptKey(rows)))
      case "reduce-other" =>
        val data = reduced(rows)
        if PhysicalPlanner.lower(data.plan).isEmpty then
          throw new IllegalStateException(s"$name stayed on rows")
        val lowered = TypedActs
          .tryRun(data.plan)
          .getOrElse(throw new IllegalStateException(s"$name did not run columnar"))
        val kept = lowered.iterator.flatMap(_.data.iterator).toSeq
        watched(name, sumReduced(collect(data)), sumReduced(kept))
      case other =>
        throw new IllegalStateException(s"unknown query $other")

  private def watched(name: String, row: Long, kept: Long): Observed =
    Observed(name, row, kept)

  /** The whole parent does not run columnar. The widening child does lower. */
  private def refuse(name: String, plan: Plan[?]): Unit =
    if PhysicalPlanner.lower(plan).isDefined then throw new IllegalStateException(s"$name lowered")
    if TypedActs.tryRun(plan).isDefined then throw new IllegalStateException(s"$name ran columnar")

  private def keptCount(rows: Int): Seq[(Int, Int)] =
    scheduled(TypedAggregate.count(frozen(rows)))

  private def keptKey(rows: Int): Seq[(Int, Long)] =
    scheduled(Plan.MapOp(frozen(rows), (pair: (Int, Long)) => (pair._1 + 1, pair._2)))

  private def frozen(rows: Int): Plan[(Int, Long)] =
    val parts = decoded(widened(rows).plan).map(part => Partition(part))
    Plan.Source(parts)

  private def decoded[A](plan: Plan[A]): Seq[Vector[A]] =
    val parts = TypedActs
      .tryRun(plan)
      .getOrElse(throw new IllegalStateException("widening child did not decode"))
    parts.map(part => part.data.iterator.toVector)

  private def scheduled[A](plan: Plan[A]): Seq[A] =
    val runtime = ScarletRuntime.get
    val scheduler = new DAGScheduler(runtime.shuffle, runtime.scheduler, runtime.partitioner)
    scheduler.executePartitions(plan).iterator.flatMap(_.data.iterator).toSeq

  private def filtered(rows: Int): Dataset[(Int, Long)] =
    widened(rows).filterValues[Int, Long]((value: Long) => value > 0L)

  private def counted(rows: Int): Dataset[(Int, Int)] =
    widened(rows).countByKey[Int, Long]

  private def keyed(rows: Int): Dataset[(Int, Long)] =
    widened(rows).map((pair: (Int, Long)) => (pair._1 + 1, pair._2))

  private def reduced(rows: Int): Dataset[(Int, Long)] =
    widened(rows).reduceByKey[Int, Long]((left: Long, _: Long) => left)

  private def widened(rows: Int): Dataset[(Int, Long)] =
    val data = intPairs(rows).mapValues[Int, Int, Long]((value: Int) => value.toLong)
    if PhysicalPlanner.lower(data.plan).isEmpty then
      throw new IllegalStateException("widening child did not lower")
    data

  private def collect[A](data: Dataset[A]): Seq[A] =
    val previous = EngineConfig.get
    try
      EngineConfig.set(previous.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      data.collect().toSeq
    finally EngineConfig.set(previous)

  private def intPairs(rows: Int): Dataset[(Int, Int)] =
    val keys = Array.tabulate(rows)(i => i % 1024)
    val values = Array.tabulate(rows)(i => i + 1)
    DatasetPlans.ofIntPairs(keys, values, 2)

  private def sumOrdered(rows: Seq[(Int, Long)]): Long =
    rows.iterator.zipWithIndex.foldLeft(0L) { (acc, item) =>
      acc + item._1._1.toLong * 31L + item._1._2 + item._2.toLong
    }

  private def sumCounts(rows: Seq[(Int, Int)]): Long =
    rows.sortBy(_._1).foldLeft(0L)((acc, row) => acc + row._1.toLong * 31L + row._2.toLong)

  private def sumReduced(rows: Seq[(Int, Long)]): Long =
    rows.sortBy(_._1).foldLeft(0L)((acc, row) => acc + row._1.toLong * 31L + row._2)
