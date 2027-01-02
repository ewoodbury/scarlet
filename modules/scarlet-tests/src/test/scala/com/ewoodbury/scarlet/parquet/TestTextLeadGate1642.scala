package com.ewoodbury.scarlet.parquet

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{TextLeadGate, Texts, WideInput}
import com.ewoodbury.scarlet.parquet.internal.*

/**
 * A top-n lead gate drops a plain value that cannot win, keeps an equal lead, and leaves every
 * other column alone. A dictionary page is not gated. A descending date drops a worse day whether
 * it arrives before or after the day that fills the heap.
 */
class TestTextLeadGate1642 extends AnyFlatSpec with Matchers:

  private def cells(input: WideInput): Vector[Cell] =
    val column = input.toColumn
    Vector.tabulate(column.length)(column.cell)

  "a plain text lead" should "drop a worse row, keep a tie, and ignore another column" in {
    val lead = new Utf8Buffer("c")
    val other = new Utf8Buffer("note")
    TextLeadGate.using(new TextLeadGate.Spec("c", 2, descending = false)) {
      lead.add("aaaaaaa-1")
      lead.add("aaaaaaa-2")
      lead.add("zzzzzzz-3")
      lead.add("aaaaaaa-4")
      other.add("n1")
      other.add("n2")
      other.add("n3")
      other.add("n4")
      cells(lead.input) shouldBe Vector(
        Cell.Utf8("aaaaaaa-1"),
        Cell.Utf8("aaaaaaa-2"),
        Cell.Null,
        Cell.Utf8("aaaaaaa-4"),
      )
      cells(other.input) shouldBe Vector(
        Cell.Utf8("n1"),
        Cell.Utf8("n2"),
        Cell.Utf8("n3"),
        Cell.Utf8("n4"),
      )
      val kept = LeadRows.emit(Vector(lead, other)).getOrElse(fail("the batch was dropped"))
      cells(kept.headOption.getOrElse(fail("no lead column"))) shouldBe Vector(
        Cell.Utf8("aaaaaaa-1"),
        Cell.Utf8("aaaaaaa-2"),
        Cell.Utf8("aaaaaaa-4"),
      )
      cells(kept.lift(1).getOrElse(fail("no note column"))) shouldBe Vector(
        Cell.Utf8("n1"),
        Cell.Utf8("n2"),
        Cell.Utf8("n4"),
      )
    }
  }

  it should "keep a dictionary row whose lead is worse" in {
    val lead = new Utf8Buffer("c")
    TextLeadGate.using(new TextLeadGate.Spec("c", 1, descending = false)) {
      lead.add("aaaaaaa-best")
      lead.addIndexedStrings(Texts.of(Array("zzzzzzz-dict")), Array(0), 1, "page")
      cells(lead.input) shouldBe Vector(Cell.Utf8("aaaaaaa-best"), Cell.Utf8("zzzzzzz-dict"))
    }
  }

  "a descending date lead" should "drop a later worse day from the batch" in {
    val day = new DateBuffer("day")
    val id = new Int32Buffer("id")
    TextLeadGate.using(new TextLeadGate.Spec("day", 1, descending = true)) {
      day.add(18000)
      day.add(17000)
      id.add(4)
      id.add(9)
      val kept = LeadRows.emit(Vector(day, id)).getOrElse(fail("the batch was dropped"))
      kept.map(_.toColumn.length) shouldBe Vector(1, 1)
      kept.headOption.getOrElse(fail("no day column")).toColumn.cell(0) shouldBe Cell.Date(18000)
      kept.lift(1).getOrElse(fail("no id column")).toColumn.cell(0) shouldBe Cell.Int32(4)
    }
  }

  it should "drop an earlier day once a better one has filled the heap" in {
    val day = new DateBuffer("day")
    val id = new Int32Buffer("id")
    TextLeadGate.using(new TextLeadGate.Spec("day", 1, descending = true)) {
      day.add(17000)
      day.add(18000)
      id.add(4)
      id.add(9)
      val kept = LeadRows.emit(Vector(day, id)).getOrElse(fail("the batch was dropped"))
      kept.map(_.toColumn.length) shouldBe Vector(1, 1)
      kept.headOption.getOrElse(fail("no day column")).toColumn.cell(0) shouldBe Cell.Date(18000)
      kept.lift(1).getOrElse(fail("no id column")).toColumn.cell(0) shouldBe Cell.Int32(9)
    }
  }
