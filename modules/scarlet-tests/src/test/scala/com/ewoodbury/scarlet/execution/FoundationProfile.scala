package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Checksums and batch counts for six foundation plans.
 *
 * [[check]] throws when a checksum or the batch rule fails. Columnar layout must publish and the
 * row layout must not. [[judge]] returns `FAIL` on a mismatch, `GAP` when a matched query is more
 * than twice the row median, and `OK` for `element-widen` at any ratio.
 */
object FoundationProfile:

  private val names: Vector[String] =
    Vector("widen", "widen-sum", "same-map", "to-string", "flat-map", "element-widen")

  /** Checksums and batch rules at `rows`. Throws when a rule fails. Does not time. */
  def check(rows: Int): Unit =
    val found = observe(rows)
    found.foreach { one =>
      if !one.matched then
        throw new IllegalStateException(
          s"${one.name} columnar=${one.columnarBatches} row=${one.rowBatches} " +
            s"checksums ${one.columnarChecksum} ${one.rowChecksum}",
        )
    }

  /**
   * `FAIL` when the checksums differ or the batch rule fails. `GAP` when a matched query is more
   * than twice the row p50, except `element-widen`, which stays `OK`.
   */
  def judge(name: String, matched: Boolean, ratio: Double): String =
    if !matched then "FAIL"
    else
      name match
        case "element-widen" => "OK"
        case _ if ratio > 2.0 => "GAP"
        case _ => "OK"

  /** `1` when any verdict is `FAIL`. `GAP` stays `0`. */
  def exitCode(verdicts: Seq[String]): Int =
    if verdicts.contains("FAIL") then 1 else 0

  private final case class Observed(
      name: String,
      columnarChecksum: Long,
      rowChecksum: Long,
      columnarBatches: Long,
      rowBatches: Long,
  ):
    def matched: Boolean =
      columnarChecksum == rowChecksum && batchesHold(columnarBatches, rowBatches)

  private def observe(rows: Int): Vector[Observed] =
    names.map(name => observeOne(name, rows))

  private def observeOne(name: String, rows: Int): Observed =
    name match
      case "widen" =>
        val data = widened(rows)
        val (columnarRows, columnarBatches) = collectPairsLong(columnar = true, data)
        val (rowRows, rowBatches) = collectPairsLong(columnar = false, data)
        Observed(
          name,
          sumPairsLong(columnarRows),
          sumPairsLong(rowRows),
          columnarBatches,
          rowBatches,
        )
      case "widen-sum" =>
        val data = widened(rows).reduceByKey[Int, Long]((left, right) => left + right)
        val (columnarRows, columnarBatches) = collectPairsLong(columnar = true, data)
        val (rowRows, rowBatches) = collectPairsLong(columnar = false, data)
        Observed(
          name,
          sumPairsLong(columnarRows),
          sumPairsLong(rowRows),
          columnarBatches,
          rowBatches,
        )
      case "same-map" =>
        val data = intPairs(rows).mapValues[Int, Int, Int](value => value + 1)
        val (columnarRows, columnarBatches) = collectPairsInt(columnar = true, data)
        val (rowRows, rowBatches) = collectPairsInt(columnar = false, data)
        Observed(
          name,
          sumPairsInt(columnarRows),
          sumPairsInt(rowRows),
          columnarBatches,
          rowBatches,
        )
      case "to-string" =>
        val data = intPairs(rows).mapValues[Int, Int, String](value => value.toString)
        val (columnarRows, columnarBatches) = collectPairsString(columnar = true, data)
        val (rowRows, rowBatches) = collectPairsString(columnar = false, data)
        Observed(
          name,
          sumPairsString(columnarRows),
          sumPairsString(rowRows),
          columnarBatches,
          rowBatches,
        )
      case "flat-map" =>
        val data = flatMapped(rows)
        val (columnarRows, columnarBatches) = collectInts(columnar = true, data)
        val (rowRows, rowBatches) = collectInts(columnar = false, data)
        Observed(name, sumInts(columnarRows), sumInts(rowRows), columnarBatches, rowBatches)
      case "element-widen" =>
        val data = ints(rows).map(value => value.toLong)
        if PhysicalPlanner.lower(data.plan).isDefined then
          throw new IllegalStateException("element-widen lowered")
        val (columnarRows, columnarBatches) = collectLongs(columnar = true, data)
        val (rowRows, rowBatches) = collectLongs(columnar = false, data)
        Observed(name, sumLongs(columnarRows), sumLongs(rowRows), columnarBatches, rowBatches)
      case other =>
        throw new IllegalStateException(s"unknown query $other")

  /**
   * Columnar layout publishes. Row layout does not.
   *
   * `element-widen` is included. The map stays unlowered and the scan under [[RowBoundary.map]]
   * publishes. Zero columnar batches would mean that child was dropped.
   */
  private def batchesHold(columnar: Long, row: Long): Boolean =
    columnar > 0L && row == 0L

  private def collectPairsLong(
      columnar: Boolean,
      data: Dataset[(Int, Long)],
  ): (Seq[(Int, Long)], Long) =
    collected(columnar, data)

  private def collectPairsInt(
      columnar: Boolean,
      data: Dataset[(Int, Int)],
  ): (Seq[(Int, Int)], Long) =
    collected(columnar, data)

  private def collectPairsString(
      columnar: Boolean,
      data: Dataset[(Int, String)],
  ): (Seq[(Int, String)], Long) =
    collected(columnar, data)

  private def collectInts(columnar: Boolean, data: Dataset[Int]): (Seq[Int], Long) =
    collected(columnar, data)

  private def collectLongs(columnar: Boolean, data: Dataset[Long]): (Seq[Long], Long) =
    collected(columnar, data)

  private def collected[A](columnar: Boolean, data: Dataset[A]): (Seq[A], Long) =
    val previous = EngineConfig.get
    try
      EngineConfig.set(previous.copy(columnarExecution = columnar))
      ScarletRuntime.get.shuffle.clear()
      ColumnMetrics.withSink(new CountingSink) {
        val rows = data.collect().toSeq
        (rows, ColumnMetrics.batchCount)
      }
    finally EngineConfig.set(previous)

  private def intPairs(rows: Int): Dataset[(Int, Int)] =
    val keys = Array.tabulate(rows)(i => i % 1024)
    val values = Array.tabulate(rows)(i => i + 1)
    DatasetPlans.ofIntPairs(keys, values, 2)

  private def ints(rows: Int): Dataset[Int] =
    DatasetPlans.ofInts(Array.tabulate(rows)(i => i + 1), 2)

  private def widened(rows: Int): Dataset[(Int, Long)] =
    intPairs(rows).mapValues[Int, Int, Long](value => value.toLong)

  private def flatMapped(rows: Int): Dataset[Int] =
    ints(rows)
      .filter(value => value % 2 == 0)
      .map(value => value * 2)
      .flatMap(value => Seq(value, value + 1))

  private def sumPairsLong(rows: Seq[(Int, Long)]): Long =
    rows.foldLeft(0L)((acc, row) => acc + row._1.toLong * 31L + row._2)

  private def sumPairsInt(rows: Seq[(Int, Int)]): Long =
    rows.foldLeft(0L)((acc, row) => acc + row._1.toLong * 31L + row._2.toLong)

  private def sumPairsString(rows: Seq[(Int, String)]): Long =
    rows.foldLeft(0L)((acc, row) => acc + row._1.toLong * 31L + row._2.hashCode.toLong)

  private def sumInts(rows: Seq[Int]): Long =
    rows.foldLeft(0L)((acc, value) => acc + value.toLong)

  private def sumLongs(rows: Seq[Long]): Long =
    rows.foldLeft(0L)((acc, value) => acc + value)
