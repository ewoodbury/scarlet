package com.ewoodbury.scarlet.columnar.internal

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.core.internal.{MemoryScope, WideColumns, WideInput}
import com.ewoodbury.scarlet.support.CountingMemory

/** The dictionary of a text column is reserved while it is made, and is then the caller's. */
class TestDictionaryBytes extends AnyFlatSpec with Matchers:

  // More texts than the table has room for at first.
  private val rows = 100000
  private val texts = Array.tabulate(rows)(row => s"text $row")

  private def encode(memory: CountingMemory): ColumnBatch =
    // A table of its own each time, because a table keeps its encoded form.
    val table = WideColumns(Vector(WideInput.ownedStrings("v", texts)))
    MemoryScope.using(Some(memory))(WideBatch.encode(table))

  "a dictionary" should "be reserved while it is made" in {
    val memory = new CountingMemory
    encode(memory).length shouldBe rows
    // At least a code, a reference, a hash and a slot for each row.
    memory.most should be > rows * 16L
    memory.used shouldBe 0L
  }

  it should "be refused at any point, with nothing left reserved" in {
    val whole = new CountingMemory
    val _ = encode(whole)
    (1 to 9).foreach { tenths =>
      val memory = new CountingMemory(whole.most * tenths / 10L)
      val _ = the[MemoryLimitExceededException] thrownBy encode(memory)
      memory.used shouldBe 0L
    }
  }
