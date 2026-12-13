package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.Assertions

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnMetrics, CountingSink, SpillStore}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Small helpers that many suites used to copy: dates, batch counts, spill dirs, row-path runs. */
object SuiteFixtures extends Assertions:

  def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")

  def published[A](body: => A): Long =
    ColumnMetrics.withSink(new CountingSink) {
      val _ = body
      ColumnMetrics.batchCount
    }

  def deleteTree(dir: Path): Unit =
    SpillStore.listForTest(dir).foreach { path =>
      val _ = Files.deleteIfExists(path)
    }
    val _ = Files.deleteIfExists(dir)

  def cells(rows: Seq[WideRow]): List[Vector[Cell]] =
    rows.map(_.cells).toList.sortBy(_.toString)

  /** Boxed-key helpers for the Long-pair suites. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def absent: java.lang.Long = null

  def longRef(value: Long): java.lang.Long = java.lang.Long.valueOf(value)

  @SuppressWarnings(
    Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"),
  )
  def pair(key: java.lang.Long, value: java.lang.Long): (Long, Long) =
    Tuple2(key, value).asInstanceOf[(Long, Long)]

  /**
   * A null-keyed string pair for one value. Distinct from [[MixedPairSupport.nullKey]], the
   * nullary fixture that builds an (Int, Int) source collection.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def nullKey(value: Int): (String, Int) = (null: String) -> value

  def columnar[A](collection: DistCollection[A]): Seq[A] =
    val ran = ColumnarPlanner
      .tryRun(collection.plan)
      .getOrElse(fail(s"stayed on the row path: ${collection.plan}"))
    ran.flatMap(_.data).toList

  def row[A](body: => A): A =
    val saved = ScarletConf.get
    try
      ScarletConf.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      ScarletConf.set(saved)
      ScarletRuntime.get.shuffle.clear()

  /** The whole sequence as a one-partition collection. */
  def pairs[T](rows: Seq[T]): DistCollection[T] =
    DistCollection(rows, 1)

  /** The row path for one collection: columnar execution off, shuffle cleared around it. */
  def rowOf[A](collection: DistCollection[A]): List[A] =
    row(collection.collect().toList)

  /** A present key first, then a null key on both partitions. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  def nullKeys: DistCollection[(Int, Int)] =
    def cell(key: Any, value: Int): (Int, Int) =
      Tuple2(key, Int.box(value)).asInstanceOf[(Int, Int)]
    DistCollection(
      Plan.Source(
        Seq(
          Partition(Seq(cell(1, 4), cell(null, 9), cell(1, 5))),
          Partition(Seq(cell(2, 6), cell(null, 8), cell(2, 7))),
        ),
      ),
    )
