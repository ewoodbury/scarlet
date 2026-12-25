package com.ewoodbury.scarlet.parquet

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.WideBatch
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.parquet.internal.{DateBuffer, Int64Buffer, TimestampBuffer}

/**
 * Parquet buffers hand dense date/timestamp/long columns over without copying, marked all-present,
 * and keep the marker honest when an absent row is present.
 */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply", "org.wartremover.warts.IterableOps"))
class TestBufferDenseMarker extends AnyFlatSpec with Matchers:

  private def marker(column: WideColumn): Boolean = column match
    case c: WideInt32 => c.fullyPresent
    case c: WideInt64 => c.fullyPresent
    case c: WideFloat64 => c.fullyPresent
    case c: WideFloat32 => c.fullyPresent
    case c: WideBool => c.fullyPresent
    case c: WideUtf8 => c.fullyPresent
    case c: WideDate => c.fullyPresent
    case c: WideTimestamp => c.fullyPresent
    case c: WideTime => c.fullyPresent
    case c: WideBinary => c.fullyPresent
    case c: WideUuid => c.fullyPresent

  private def tableOf(input: WideInput): WideColumns =
    WideColumns(Vector(input))

  private def firstMarker(table: WideColumns): Boolean =
    table.columns.headOption.map(marker).getOrElse(fail("no columns"))

  "a dense date buffer" should "mark the column and round-trip" in {
    val buffer = new DateBuffer("dt")
    buffer.add(1)
    buffer.add(2)
    buffer.add(3)
    val table = tableOf(buffer.input)
    firstMarker(table) shouldBe true
    WideBatch.decode(WideBatch.encode(table), table.fields) shouldBe table.rows
    table.rows.map(_.cells.headOption.getOrElse(fail("no cells"))) shouldBe Vector(
      com.ewoodbury.scarlet.core.Cell.Date(1),
      com.ewoodbury.scarlet.core.Cell.Date(2),
      com.ewoodbury.scarlet.core.Cell.Date(3),
    )
  }

  "a dense timestamp buffer" should "mark the column and round-trip" in {
    val buffer = new TimestampBuffer("ts", millis = false)
    buffer.add(10L)
    buffer.add(20L)
    val table = tableOf(buffer.input)
    firstMarker(table) shouldBe true
    WideBatch.decode(WideBatch.encode(table), table.fields) shouldBe table.rows
  }

  "a nullable date buffer" should "not mark the column" in {
    val buffer = new DateBuffer("dt")
    buffer.add(1)
    buffer.addAbsent()
    buffer.add(3)
    val table = tableOf(buffer.input)
    firstMarker(table) shouldBe false
    WideBatch.decode(WideBatch.encode(table), table.fields) shouldBe table.rows
    table.rows
      .lift(1)
      .map(_.cells.headOption)
      .flatten
      .getOrElse(fail("no row")) shouldBe com.ewoodbury.scarlet.core.Cell.Null
  }

  "a dense long buffer" should "mark the column" in {
    val buffer = new Int64Buffer("l")
    buffer.add(10L)
    buffer.add(20L)
    firstMarker(tableOf(buffer.input)) shouldBe true
    firstMarker(tableOf(buffer.select(Array(0, 1), 2))) shouldBe true
  }

  "a nullable long buffer select" should "not mark when a selected row is absent" in {
    val buffer = new Int64Buffer("l")
    buffer.add(10L)
    buffer.addAbsent()
    buffer.add(30L)
    firstMarker(tableOf(buffer.select(Array(0, 2), 2))) shouldBe true
    firstMarker(tableOf(buffer.select(Array(0, 1), 2))) shouldBe false
  }
