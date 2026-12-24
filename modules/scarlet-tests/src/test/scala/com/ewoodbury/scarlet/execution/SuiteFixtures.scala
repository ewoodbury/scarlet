package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.Assertions

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, EngineConfig, Partition, Plan, WideInput}
import com.ewoodbury.scarlet.execution.BatchColumns.{int32, int64}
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

  def cells(rows: Seq[Row]): List[Vector[Cell]] =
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

  /** The optimize-on shape string of a collection lowered to a columnar plan. */
  def shape(data: Dataset[?]): String =
    PhysicalPlanner.lower(data.plan).map(_.shape).getOrElse(fail("expected a columnar plan"))

  /** Whether the pair's element at `ordinal` is a boxed Integer, i.e., present. */
  def present(pair: (Int, Int), ordinal: Int): Boolean =
    pair.productElement(ordinal) match
      case _: java.lang.Integer => true
      case _ => false

  /** One cell of an Int32 column as an Option. */
  def cell(column: Int32Column, row: Int): Option[Int] =
    if (column.isValid(row)) then Some(column.values(row)) else None

  /** A boxed Integer pair as an unboxed (Int, Int). */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def cell(key: java.lang.Integer, value: java.lang.Integer): (Int, Int) =
    Tuple2(key, value).asInstanceOf[(Int, Int)]

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  def intPair(key: java.lang.Integer, value: java.lang.Integer): (Int, Int) =
    Tuple2(key, value).asInstanceOf[(Int, Int)]

  def boxedInt(value: Int): java.lang.Integer = java.lang.Integer.valueOf(value)

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  def longPair(key: java.lang.Long, value: java.lang.Long): (Long, Long) =
    Tuple2(key, value).asInstanceOf[(Long, Long)]

  def boxedLong(value: Long): java.lang.Long = java.lang.Long.valueOf(value)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def noInt: java.lang.Integer = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def noLong: java.lang.Long = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def absentInt: java.lang.Integer = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def absentLong: java.lang.Long = null

  def intRef(value: Int): java.lang.Integer = java.lang.Integer.valueOf(value)

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  def erasedNullValue(key: String): (String, Int) =
    Tuple2[String, Integer](key, null).asInstanceOf[(String, Int)]

  def cellsOf(rows: List[Vector[Cell]]): List[Vector[Cell]] =
    rows.sortBy(_.toString)

  def keysOf(batch: ColumnBatch): Seq[Int] =
    val keys = int32(batch, 0)
    (0 until batch.length).map(row => keys.values(row))

  def utf8(batch: ColumnBatch): DictUtf8Column =
    batch.columns.lift(0) match
      case Some(column: DictUtf8Column) => column
      case other => fail(s"expected Utf8Dict, got $other")

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def isNullKey(key: String): Boolean = key match
    case null => true
    case _ => false

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def isEmptyKey(key: String): Boolean = key match
    case null => false
    case text => text.isEmpty

  def sums(batches: Vector[ColumnBatch]): Map[Int, Option[Long]] =
    batches.flatMap { batch =>
      val keys = int32(batch, 0)
      val values = int64(batch, 1)
      (0 until batch.length).map { row =>
        val value = if (values.isValid(row)) Some(values.values(row)) else None
        keys.values(row) -> value
      }
    }.toMap

  def onlyBatch(batches: Vector[ColumnBatch]): ColumnBatch =
    batches match
      case Vector(batch) => batch
      case other => fail(s"expected one batch, got ${other.length}")

  def tiny(): Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1, 2, 3, 4))), 2)

  def dictionaryOf(rows: Seq[(String, Int)]): Seq[String] =
    BatchCodec.stringIntPairs(rows).columns.toList match
      case (column: DictUtf8Column) :: _ => column.dictionary.toSeq
      case other => fail(s"expected a dictionary, found $other")

  /** The shape string of a lowered collection, or "none" when it stays on the row path. */
  def shapeOrNone(collection: Dataset[?]): String =
    PhysicalPlanner.lower(collection.plan).map(_.shape).getOrElse("none")

  def columnar[A](collection: Dataset[A]): Seq[A] =
    val ran = TypedActs
      .tryRun(collection.plan)
      .getOrElse(fail(s"stayed on the row path: ${collection.plan}"))
    ran.flatMap(_.data).toList

  def row[A](body: => A): A =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()

  /** The whole sequence as a one-partition collection. */
  def pairs[T](rows: Seq[T]): Dataset[T] =
    DatasetPlans.fromIterable(rows, 1)

  /** The row path for one collection: columnar execution off, shuffle cleared around it. */
  def rowOf[A](collection: Dataset[A]): List[A] =
    row(collection.collect().toList)

  /** A present key first, then a null key on both partitions. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  def nullKeys: Dataset[(Int, Int)] =
    def cell(key: Any, value: Int): (Int, Int) =
      Tuple2(key, Int.box(value)).asInstanceOf[(Int, Int)]
    DatasetPlans(
      Plan.Source(
        Seq(
          Partition(Seq(cell(1, 4), cell(null, 9), cell(1, 5))),
          Partition(Seq(cell(2, 6), cell(null, 8), cell(2, 7))),
        ),
      ),
    )
