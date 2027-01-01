package com.ewoodbury.scarlet.javaapi

import java.time.{Instant, LocalDate}
import java.util

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.ScarletUserFailure
import com.ewoodbury.scarlet.javaapi.internal.TableSources

/**
 * Assignment 1324: `TableSources` validations carry typed Scarlet exceptions. Bad host values are
 * [[ScarletUserFailure]]; every message is unchanged. The cases are reached through the public
 * `Table.from` factory and a scan.
 */
final class TestJavaTableSourceErrors1324
    extends AnyFlatSpec
    with org.scalatest.matchers.should.Matchers:

  private def source(
      cols: Columns,
      rows: util.Iterator[Array[Object]],
  ): TableSource =
    new TableSource:
      override def columns(): Columns = cols
      override def read(
          projection: Array[String],
          limit: java.lang.Long,
      ): util.Iterator[Array[Object]] =
        rows

  private def collect(source: TableSource): Unit =
    val engine = ScarletEngine.create()
    try
      val _ = engine.collect(Table.from(source))
    finally engine.close()

  private def userError(action: => Unit, message: String): Unit =
    val thrown = the[ScarletUserFailure] thrownBy action
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe message

  private def ints(name: String): Columns = Columns.builder().int32(name).build()
  private def longs(name: String): Columns = Columns.builder().int64(name).build()
  private def dates(name: String): Columns = Columns.builder().date(name).build()
  private def timestamps(name: String): Columns = Columns.builder().timestamp(name).build()

  private def rowsOf(rs: Array[Array[Object]]): util.Iterator[Array[Object]] =
    java.util.Arrays.asList(rs*).iterator()

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullScanSource(): TableSource =
    new TableSource:
      override def columns(): Columns = ints("k")
      override def read(
          projection: Array[String],
          limit: java.lang.Long,
      ): util.Iterator[Array[Object]] =
        null

  "null scan" should "raise a typed error" in {
    userError(collect(nullScanSource()), "a table scan must not be null")
  }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullRowSource(): TableSource =
    source(ints("k"), rowsOf(Array(null)))

  "scan error" should "close the cursor instead of returning a later row" in {
    val oom = new OutOfMemoryError("scan")
    val seen = new java.util.concurrent.atomic.AtomicInteger(0)
    val rows = new util.Iterator[Array[Object]]:
      override def hasNext: Boolean = seen.get() < 3
      override def next(): Array[Object] =
        val n = seen.incrementAndGet()
        if n == 2 then throw oom
        Array[Object](Integer.valueOf(n))
    val cursor = TableSources.cursor(source(ints("k"), rows))
    val thrown = intercept[OutOfMemoryError] {
      while cursor.hasNext do
        val _ = cursor.next()
    }
    thrown should be theSameInstanceAs (oom)
    cursor.hasNext shouldBe false
  }

  "null row" should "raise a typed error" in {
    userError(collect(nullRowSource()), "a scanned row must not be null")
  }

  "row of the wrong width" should "raise a typed error" in {
    val columns = Columns.builder().int32("k").int32("v").build()
    userError(
      collect(source(columns, rowsOf(Array(Array[Object](Integer.valueOf(1)))))),
      "row 0 has 1 cells, the schema has 2",
    )
  }

  "value that does not fit an integer column" should "raise a typed error" in {
    userError(
      collect(source(ints("k"), rowsOf(Array(Array[Object](java.lang.Long.valueOf(1L)))))),
      "column k is Int32, found java.lang.Long",
    )
  }

  "value that does not fit a long column" should "raise a typed error" in {
    userError(
      collect(source(longs("k"), rowsOf(Array(Array[Object](Integer.valueOf(1)))))),
      "column k is Int64, found java.lang.Integer",
    )
  }

  "date outside the Int32 range" should "raise a typed error" in {
    userError(
      collect(source(dates("d"), rowsOf(Array(Array[Object](LocalDate.of(30000000, 1, 1)))))),
      "column d does not fit a date",
    )
  }

  "timestamp outside the Long range" should "raise a typed error" in {
    userError(
      collect(source(timestamps("t"), rowsOf(Array(Array[Object](Instant.MAX))))),
      "a timestamp does not fit",
    )
  }
