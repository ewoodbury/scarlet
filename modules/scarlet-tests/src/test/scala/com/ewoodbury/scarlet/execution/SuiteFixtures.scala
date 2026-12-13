package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.Assertions

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnMetrics, CountingSink, SpillStore}
import com.ewoodbury.scarlet.core.{Cell, DateRule, ScarletConf, WideRow}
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
