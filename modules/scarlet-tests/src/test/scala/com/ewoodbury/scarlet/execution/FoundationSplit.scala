package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Dataset, TestDatasetSupport}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Checksums for a boundary that decodes its child once.
 *
 * [[check]] throws when the boundary collect or the one-shot decode disagrees with the row
 * collect. [[judge]] returns `GAP` above a ratio of 2 and `OK` otherwise. [[exitCode]] is 1 when
 * any verdict is `FAIL`.
 */
object FoundationSplit:

  private val names: Vector[String] = Vector(
    "to-string",
    "flat-map",
    "element-widen",
    "flat-map-values",
    "sort-by",
    "cogroup",
  )

  /** Checksums at `rows`. Throws when `once` or `boundary` disagrees with `row`. Does not time. */
  def check(rows: Int): Unit =
    observe(rows).foreach { one =>
      if !one.matched then
        throw new IllegalStateException(
          s"${one.name} checksums boundary=${one.boundaryChecksum} row=${one.rowChecksum} " +
            s"once=${one.onceChecksum}",
        )
    }

  /** `OK` at a ratio of 2 or below. Above 2 is `GAP`. */
  def judge(ratio: Double): String =
    if ratio > 2.0 then "GAP" else "OK"

  /** `1` when any verdict is `FAIL`. `GAP` stays `0`. */
  def exitCode(verdicts: Seq[String]): Int =
    if verdicts.contains("FAIL") then 1 else 0

  private final case class Observed(
      name: String,
      boundaryChecksum: Long,
      rowChecksum: Long,
      onceChecksum: Long,
  ):
    def matched: Boolean =
      boundaryChecksum == rowChecksum && onceChecksum == rowChecksum

  private def observe(rows: Int): Vector[Observed] =
    names.map(name => observeOne(name, rows))

  private def observeOne(name: String, rows: Int): Observed =
    name match
      case "to-string" =>
        val child = intPairs(rows)
        val data = child.mapValues[Int, Int, String](value => value.toString)
        watched(
          name,
          sumPairsString(collect(columnar = true, data)),
          sumPairsString(collect(columnar = false, data)),
          sumPairsString(withColumnar(onceToString(child))),
        )
      case "flat-map" =>
        val child = ints(rows).filter(value => value % 2 == 0).map(value => value * 2)
        val data = child.flatMap(value => Seq(value, value + 1))
        watched(
          name,
          sumInts(collect(columnar = true, data)),
          sumInts(collect(columnar = false, data)),
          sumInts(withColumnar(onceFlatMap(child))),
        )
      case "element-widen" =>
        val child = ints(rows)
        val data = child.map(value => value.toLong)
        if PhysicalPlanner.lower(data.plan).isDefined then
          throw new IllegalStateException("element-widen lowered")
        watched(
          name,
          sumLongs(collect(columnar = true, data)),
          sumLongs(collect(columnar = false, data)),
          sumLongs(withColumnar(onceWiden(child))),
        )
      case "flat-map-values" =>
        val child = intPairs(rows)
        val data = child.flatMapValues[Int, Int, Int](value => Seq(value, value + 1))
        watched(
          name,
          sumPairsInt(collect(columnar = true, data)),
          sumPairsInt(collect(columnar = false, data)),
          sumPairsInt(withColumnar(onceFlatMapValues(child))),
        )
      case "sort-by" =>
        val child = ints(rows)
        val key = (value: Int) => value
        val data = child.sortBy(key)
        watched(
          name,
          sumOrderedInts(collect(columnar = true, data)),
          sumOrderedInts(collect(columnar = false, data)),
          sumOrderedInts(withColumnar(onceSorted(child, key))),
        )
      case "cogroup" =>
        val left = intPairs(rows)
        val right = intPairs(rows)
        val data = TestDatasetSupport.cogroup(left, right)
        watched(
          name,
          sumGroups(collect(columnar = true, data)),
          sumGroups(collect(columnar = false, data)),
          sumGroups(withColumnar(onceCogroup(left, right))),
        )
      case other =>
        throw new IllegalStateException(s"unknown query $other")

  private def watched(name: String, boundary: Long, row: Long, once: Long): Observed =
    Observed(name, boundary, row, once)

  private def onceToString(child: Dataset[(Int, Int)]): Seq[(Int, String)] =
    decoded(child.plan).iterator
      .flatMap(part => part.iterator.map { case (key, value) => (key, value.toString) })
      .toSeq

  private def onceFlatMap(child: Dataset[Int]): Seq[Int] =
    decoded(child.plan).iterator
      .flatMap(part => part.iterator.flatMap(value => Seq(value, value + 1)))
      .toSeq

  private def onceWiden(child: Dataset[Int]): Seq[Long] =
    decoded(child.plan).iterator.flatMap(part => part.iterator.map(value => value.toLong)).toSeq

  private def onceFlatMapValues(child: Dataset[(Int, Int)]): Seq[(Int, Int)] =
    decoded(child.plan).iterator.flatMap { part =>
      part.iterator.flatMap { case (key, value) =>
        Seq((key, value), (key, value + 1))
      }
    }.toSeq

  private def onceSorted(child: Dataset[Int], key: Int => Int): Seq[Int] =
    val frozen = decoded(child.plan).map(part => Partition(part))
    scheduled(Plan.SortByOp(Plan.Source(frozen), key, Ordering.Int))

  private def onceCogroup(
      left: Dataset[(Int, Int)],
      right: Dataset[(Int, Int)],
  ): Seq[(Int, (Iterable[Int], Iterable[Int]))] =
    val leftParts = decoded(left.plan).map(part => Partition(part))
    val rightParts = decoded(right.plan).map(part => Partition(part))
    scheduled(Plan.CoGroupOp(Plan.Source(leftParts), Plan.Source(rightParts)))

  private def decoded[A](plan: Plan[A]): Seq[Vector[A]] =
    val parts = TypedActs
      .tryRun(plan)
      .getOrElse(
        throw new IllegalStateException("child did not decode"),
      )
    parts.map(part => part.data.iterator.toVector)

  private def scheduled[A](plan: Plan[A]): Seq[A] =
    val runtime = ScarletRuntime.get
    val scheduler = new DAGScheduler(runtime.shuffle, runtime.scheduler, runtime.partitioner)
    scheduler.executePartitions(plan).iterator.flatMap(_.data.iterator).toSeq

  private def withColumnar[A](body: => A): A =
    val previous = EngineConfig.get
    try
      EngineConfig.set(previous.copy(columnarExecution = true))
      ScarletRuntime.get.shuffle.clear()
      body
    finally EngineConfig.set(previous)

  private def collect[A](columnar: Boolean, data: Dataset[A]): Seq[A] =
    val previous = EngineConfig.get
    try
      EngineConfig.set(previous.copy(columnarExecution = columnar))
      ScarletRuntime.get.shuffle.clear()
      data.collect().toSeq
    finally EngineConfig.set(previous)

  private def intPairs(rows: Int): Dataset[(Int, Int)] =
    val keys = Array.tabulate(rows)(i => i % 1024)
    val values = Array.tabulate(rows)(i => i + 1)
    DatasetPlans.ofIntPairs(keys, values, 2)

  private def ints(rows: Int): Dataset[Int] =
    DatasetPlans.ofInts(Array.tabulate(rows)(i => i + 1), 2)

  private def sumPairsString(rows: Seq[(Int, String)]): Long =
    rows.foldLeft(0L)((acc, row) => acc + row._1.toLong * 31L + row._2.hashCode.toLong)

  private def sumPairsInt(rows: Seq[(Int, Int)]): Long =
    rows.foldLeft(0L)((acc, row) => acc + row._1.toLong * 31L + row._2.toLong)

  private def sumInts(rows: Seq[Int]): Long =
    rows.foldLeft(0L)((acc, value) => acc + value.toLong)

  private def sumLongs(rows: Seq[Long]): Long =
    rows.foldLeft(0L)((acc, value) => acc + value)

  private def sumOrderedInts(rows: Seq[Int]): Long =
    rows.iterator.zipWithIndex.foldLeft(0L)((acc, item) =>
      acc + item._1.toLong * 31L + item._2.toLong,
    )

  private def sumGroups(rows: Seq[(Int, (Iterable[Int], Iterable[Int]))]): Long =
    rows.sortBy(_._1).foldLeft(0L) { (acc, row) =>
      val left = row._2._1.iterator.toVector
      val right = row._2._2.iterator.toVector
      val leftSum = left.foldLeft(0L)((inner, value) => inner + value.toLong)
      val rightSum = right.foldLeft(0L)((inner, value) => inner + value.toLong)
      acc + row._1.toLong * 31L + leftSum * 17L + rightSum + left.length.toLong * 1000003L +
        right.length.toLong
    }
