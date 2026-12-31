package com.ewoodbury.scarlet.columnar.internal

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.Reservation
import com.ewoodbury.scarlet.support.CountingMemory

/** The filter that a join makes for a scan is reserved, and so is what it takes to make it. */
class TestJoinFilterBytes extends AnyFlatSpec with Matchers:

  private def longs(rows: Int, step: Long): Seq[ColumnBatch] =
    val column =
      Int64Column.of(Array.tabulate(rows)(_ * step), Validity.allValid(rows), rows)
    Seq(new ColumnBatch(Vector(column.logicalType), Vector(column), rows))

  private def ints(rows: Int): ColumnBatch =
    val column = Int32Column.of(Array.tabulate(rows)(identity), Validity.allValid(rows), rows)
    val columns = Vector(column, column)
    new ColumnBatch(columns.map(_.logicalType), columns, rows)

  // Two sizes: few enough for the hashed filter, and so many that only an exact one fits.
  Vector((20000, 0L), (300000, 1200000L)).foreach { (rows, probed) =>
    s"a filter of $rows keys" should "keep its own bytes reserved, and no others" in {
      val memory = new CountingMemory
      val held = new Reservation(Some(memory))
      val filter = RuntimeFilter
        .build(longs(rows, 1L), 0, ColumnKind.Int64, probed, held)
        .getOrElse(fail("expected a filter"))
      memory.used shouldBe filter.scanBloom.bytes
      memory.used should be > 0L
      memory.most should be >= memory.used
      held.close()
      memory.used shouldBe 0L
    }

    it should "not be made, and hold nothing, when it does not fit" in {
      val memory = new CountingMemory(30000L)
      val held = new Reservation(Some(memory))
      held.add(1000L)
      RuntimeFilter.build(longs(rows, 1L), 0, ColumnKind.Int64, probed, held) shouldBe empty
      memory.used shouldBe 1000L
      held.close()
      memory.used shouldBe 0L
    }
  }

  "a filter with too many keys" should "give back what it took to find out" in {
    val memory = new CountingMemory
    val held = new Reservation(Some(memory))
    RuntimeFilter.build(longs(250000, 1L << 30), 0, ColumnKind.Int64, 0L, held) shouldBe empty
    memory.most should be > 0L
    memory.used shouldBe 0L
  }

  "an index over two int keys" should "count the keys that it widens while it is made" in {
    val memory = new CountingMemory
    val held = new Reservation(Some(memory))
    val rows = 50000
    val _ = JoinIndex.of(ints(rows), 0, ColumnKind.Int32, Vector((1, 1)), held)
    // The packed keys stay with their table, and the two widened copies do not.
    memory.used should be > rows * 8L
    memory.most should be >= rows * 24L
    held.close()
    memory.used shouldBe 0L
  }
