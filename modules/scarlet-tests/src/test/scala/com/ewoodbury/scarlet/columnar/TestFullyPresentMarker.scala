package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.WideBatch
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{BinaryBytes, Cell}

/**
 * The all-present marker on every wide column kind, and its survival through encode, slice, and
 * rename.
 */
class TestFullyPresentMarker extends AnyFlatSpec with Matchers:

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

  private def denseTable(): WideColumns =
    WideColumns(
      Vector(
        WideInput.ints("i", Array(1, 2, 3)),
        WideInput.longs("l", Array(10L, 20L, 30L)),
        WideInput.doubles("d", Array(1.5, 2.5, 3.5)),
        WideInput.floats("f", Array(1.0f, 2.0f, 3.0f)),
        WideInput.bools("b", Array(true, false, true)),
        WideInput.strings("s", Array("a", "b", "c")),
        WideInput.decimals("dec", 10, 2, Array(100L, 200L, 300L)),
        WideInput.dates("dt", Array(1, 2, 3)),
        WideInput.timestamps("ts", Array(10L, 20L, 30L)),
        WideInput.times("tm", Array(1L, 2L, 3L)),
        WideInput.binaries(
          "bin",
          Array(BinaryBytes(Array[Byte](1)), BinaryBytes(Array[Byte](2)), BinaryBytes.empty),
        ),
        WideInput.uuids("u", Array(1L, 2L, 3L), Array(4L, 5L, 6L)),
      ),
    )

  "dense columns of every kind" should "carry the marker and round-trip through encode" in {
    val table = denseTable()
    table.columns.foreach(column => marker(column) shouldBe true)
    WideBatch.decode(WideBatch.encode(table), table.fields) shouldBe table.rows
  }

  it should "keep the marker through a slice that drops nothing present" in {
    val sliced = denseTable().slice(1, 3)
    sliced.columns.foreach(column => marker(column) shouldBe true)
    WideBatch.decode(WideBatch.encode(sliced), sliced.fields) shouldBe sliced.rows
  }

  it should "keep the marker through a rename" in {
    val renamed = denseTable().project(Vector((0, "renamed"), (9, "when")))
    renamed.columns.foreach(column => marker(column) shouldBe true)
    WideBatch.decode(WideBatch.encode(renamed), renamed.fields) shouldBe renamed.rows
  }

  "nullable columns" should "not carry the marker and round-trip" in {
    val present = Array(true, false, true)
    val table = WideColumns(
      Vector(
        WideInput.nullableLongs("l", Array(10L, 20L, 30L), present),
        WideInput.nullableDates("dt", Array(1, 2, 3), present),
        WideInput.nullableTimestamps("ts", Array(10L, 20L, 30L), present),
        WideInput.nullableStrings("s", Array("a", "b", "c"), present),
        WideInput.nullableUuids("u", Array(1L, 2L, 3L), Array(4L, 5L, 6L), present),
      ),
    )
    table.columns.foreach(column => marker(column) shouldBe false)
    WideBatch.decode(WideBatch.encode(table), table.fields) shouldBe table.rows
    table.rows.lift(1).map(_.cells).foreach(_.foreach(_ shouldBe Cell.Null))
  }

  it should "drop the marker when a slice selects a null row" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableLongs("l", Array(10L, 20L, 30L), Array(true, false, true)),
      ),
    )
    marker(table.slice(0, 1).columns.headOption.getOrElse(fail("no columns"))) shouldBe true
    marker(table.slice(0, 2).columns.headOption.getOrElse(fail("no columns"))) shouldBe false
    WideBatch.decode(WideBatch.encode(table.slice(0, 2)), table.slice(0, 2).fields) shouldBe
      table.slice(0, 2).rows
  }

  "all-null columns" should "not carry the marker and round-trip" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableInts("i", Array(0, 0), Array(false, false)),
        WideInput.nullableStrings("s", Array("", ""), Array(false, false)),
        WideInput.nullableDates("dt", Array(0, 0), Array(false, false)),
      ),
    )
    table.columns.foreach(column => marker(column) shouldBe false)
    WideBatch.decode(WideBatch.encode(table), table.fields) shouldBe table.rows
  }
