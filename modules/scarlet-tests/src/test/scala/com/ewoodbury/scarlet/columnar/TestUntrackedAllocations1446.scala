package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, HeapArrays, MemoryScope, Reservation}
import com.ewoodbury.scarlet.execution.MemoryAccount

/**
 * Assignment 1446: concat, dictionary slot growth, and narrow scratch reserve against the running
 * query before they allocate, and give the bytes back on success and on the memory error.
 */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
final class TestUntrackedAllocations1446 extends AnyFlatSpec with Matchers:

  private val rows = 32

  private def account(limit: Long): MemoryAccount =
    new MemoryAccount(() => 0L, () => false, () => Some(limit))

  private def run[A](limit: Long)(body: => A): A =
    val memory = account(limit)
    val result = MemoryScope.using(Some(memory))(body)
    memory.usedBytes shouldBe 0L
    result

  private def refuse(limit: Long)(body: => Unit): MemoryLimitExceededException =
    val memory = account(limit)
    val thrown =
      intercept[MemoryLimitExceededException](MemoryScope.using(Some(memory))(body))
    memory.usedBytes shouldBe 0L
    thrown.limitBytes shouldBe limit
    thrown.observedBytes should be > limit
    thrown

  private def longs(start: Int): ColumnBatch =
    val values = Array.tabulate(rows)(i => (start + i).toLong)
    val column = Int64Column.of(values, Validity.allValid(rows), rows)
    new ColumnBatch(Vector(LogicalType.Int64), Vector(column), rows)

  private def concatCharge: Long =
    val total = rows * 2
    HeapArrays.bytes(total, 8) + HeapArrays.bytes((total + 63) >>> 6, 8)

  "concat" should "copy both sides and release the reservation" in {
    val (left, right) = (longs(0), longs(rows))
    val merged = run(concatCharge)(ColumnBatches.concat(Vector(left, right)))
    merged.length shouldBe rows * 2
    merged.columns.headOption match
      case Some(column: Int64Column) =>
        column.values.take(merged.length).toVector shouldBe (0L until (rows * 2).toLong).toVector
      case other => fail(s"expected one long column, found $other")
  }

  it should "refuse a limit below the result arrays" in {
    val (left, right) = (longs(0), longs(rows))
    val _ = refuse(concatCharge - 1L)(ColumnBatches.concat(Vector(left, right)))
  }

  it should "count the elements of its own rows for a list that shares a larger array" in {
    val count = 100000
    val numbers = Int64Column.of(Array.tabulate(count)(_.toLong), Validity.allValid(count), count)
    def part(from: Int): ColumnBatch =
      val offsets = Array.tabulate(rows + 1)(row => from + row * 2)
      val kind: ColumnKind.List = new ColumnKind.List(ColumnKind.Int64)
      val column =
        NestedColumn.repeated(kind, offsets, Vector(numbers), Validity.allValid(rows), rows)
      new ColumnBatch(Vector(column.logicalType), Vector(column), rows)
    val (total, elements) = (rows * 2, rows * 4)
    val charge = HeapArrays.bytes(total + 1, 4) + HeapArrays.bytes((total + 63) >>> 6, 8) +
      HeapArrays.bytes(elements, 8) + HeapArrays.bytes((elements + 63) >>> 6, 8)
    val merged = run(charge)(ColumnBatches.concat(Vector(part(0), part(50000))))
    merged.length shouldBe total
    val _ = refuse(charge - 1L)(ColumnBatches.concat(Vector(part(0), part(50000))))
  }

  it should "pass one batch through when nothing is allocated" in {
    val one = longs(0)
    run(1L)(ColumnBatches.concat(Vector(one))) should be theSameInstanceAs one
  }

  it should "stay uncounted outside a query" in {
    val merged = ColumnBatches.concat(Vector(longs(0), longs(rows)))
    merged.length shouldBe rows * 2
  }

  "the build side of a join" should "be counted at most twice while its columns are copied" in {
    val (width, payload) = (1 << 14, rows << 14)
    val fields = Vector(ColumnField("k", ColumnKind.Int64), ColumnField("b", ColumnKind.Binary))
    val right = Vector(longs(0), longs(rows)).map { keys =>
      val bytes = BinaryColumn.of(
        Array.tabulate(rows + 1)(_ * width),
        new Array[Byte](payload),
        Validity.allValid(rows),
        rows,
      )
      val columns = keys.columns :+ bytes
      new ColumnBatch(columns.map(_.logicalType), columns, rows)
    }
    // The parts and one copy, with room for the index of 64 keys. A third copy does not fit.
    run(payload * 2L * 2L + 65536L) {
      val held = new Reservation(MemoryScope.current)
      try
        val _ =
          JoinProbe.of(right, fields, fields, 0, 0, Vector.empty, Vector(0), Vector(1), held)
      finally held.close()
    }
  }

  "dictionary slots" should "grow within the growth and release it" in {
    val growth = HeapArrays.bytes(32, 4) - HeapArrays.bytes(16, 4)
    val words = run(growth) {
      val table = Words.empty
      (0 until 9).foreach(i => table.intern(s"k$i") shouldBe i)
      table
    }
    words.count shouldBe 9
  }

  it should "refuse a limit below the slot growth" in {
    val growth = HeapArrays.bytes(32, 4) - HeapArrays.bytes(16, 4)
    val _ = refuse(growth - 1L) {
      val table = Words.empty
      (0 until 9).foreach(i => table.intern(s"k$i"))
    }
  }

  it should "not grow, or charge, the first eight strings" in {
    run(1L) {
      val table = Words.empty
      (0 until 8).foreach(i => table.intern(s"k$i") shouldBe i)
      table.count shouldBe 8
    }
  }

  "narrow scratch" should "compute the sum and release the scratch" in {
    val width = NarrowPipeline.ChunkRows
    val charge = HeapArrays.bytes(width, 4)
    val sums = run(charge)(added(width + 1))
    sums.length shouldBe width + 1
    sums.values(0) shouldBe 1
    sums.values(width) shouldBe width * 2 + 1
  }

  it should "refuse a limit below the scratch array" in {
    val width = NarrowPipeline.ChunkRows
    val _ = refuse(HeapArrays.bytes(width, 4) - 1L) {
      val _ = added(width + 1)
    }
  }

  /** `a + b` over `count` rows. The plan does not repeat, so scratch is one chunk array. */
  private def added(count: Int): Int32Column =
    val keys = Int32Column.of(Array.tabulate(count)(identity), Validity.allValid(count), count)
    val values =
      Int32Column.of(Array.tabulate(count)(_ + 1), Validity.allValid(count), count)
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(keys, values),
      count,
    )
    val fields = Vector(ColumnField("a", ColumnKind.Int32), ColumnField("b", ColumnKind.Int32))
    val (_, out) =
      NarrowPipeline.run(fields, batch, Vector(Step.Compute(ColumnExpr.Add(0, 1), "s")))
    out.columns.length shouldBe 3
    ColumnKernel.columnAt(out, 2) match
      case sums: Int32Column => sums
      case other => fail(s"expected the sum column, found $other")
