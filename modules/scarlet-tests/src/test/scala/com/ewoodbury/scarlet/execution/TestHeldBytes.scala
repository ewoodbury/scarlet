package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.MemoryLimitExceededException

/** Batches are charged what their arrays take, and an array that is shared is charged once. */
class TestHeldBytes extends AnyFlatSpec with Matchers:

  private val rows = 1000
  // 8000 bytes of values and a header, and 16 validity words and a header.
  private val longBytes = 8016L + 144L

  private def longs(): ColumnBatch = batch(
    Int64Column.of(new Array[Long](rows), Validity.allValid(rows), rows),
  )

  private def batch(columns: Column*): ColumnBatch =
    new ColumnBatch(columns.map(_.logicalType).toVector, columns.toVector, rows)

  private def account(limit: Option[Long]): MemoryAccount =
    new MemoryAccount(() => 0L, () => false, () => limit)

  "a batch" should "take the bytes of its arrays" in {
    HeldBytes.of(Iterator(longs())) shouldBe longBytes
    HeldBytes.of(Iterator(longs(), longs())) shouldBe 2 * longBytes
  }

  it should "count a shared array once" in {
    val one = longs()
    HeldBytes.of(Iterator(one, one)) shouldBe longBytes
    val column = Int64Column.of(new Array[Long](rows), Validity.allValid(rows), rows)
    HeldBytes.of(Iterator(batch(column, column))) shouldBe longBytes
  }

  it should "count the text it holds" in {
    val short = batch(DictUtf8Column(Vector.fill(rows)("x")))
    val long = batch(DictUtf8Column(Vector.tabulate(rows)(i => s"$i" + "y" * 1000)))
    HeldBytes.of(Iterator(short)) should be < 8000L
    HeldBytes.of(Iterator(long)) should (be > 1000000L and be < 1200000L)
  }

  "an account" should "reserve what is held, once, until the last holder lets go" in {
    val memory = account(None)
    val (a, b) = (longs(), longs())
    memory.holding(Iterator(a)) {
      memory.usedBytes shouldBe longBytes
      memory.holding(Iterator(a, b))(memory.usedBytes shouldBe 2 * longBytes)
      memory.usedBytes shouldBe longBytes
    }
    memory.usedBytes shouldBe 0L
    memory.highWaterBytes shouldBe 2 * longBytes
  }

  it should "keep nothing after a refusal or a failure" in {
    val memory = account(Some(longBytes))
    val (a, b) = (longs(), longs())
    intercept[MemoryLimitExceededException](memory.holding(Iterator(a, b))(()))
    memory.usedBytes shouldBe 0L
    intercept[IllegalStateException] {
      memory.holding[Unit](Iterator(a))(throw new IllegalStateException("stop"))
    }
    memory.usedBytes shouldBe 0L
    memory.holding(Iterator(b))(memory.usedBytes shouldBe longBytes)
  }

  it should "stay right when many threads hold the same batches" in {
    val memory = account(None)
    val batches = Vector.fill(8)(longs())
    val threads = batches.map { own =>
      new Thread(() =>
        (0 until 250).foreach { _ =>
          batches.foreach(other => memory.holding(Iterator(own, other))(()))
        },
      )
    }
    threads.foreach(_.start())
    threads.foreach(_.join())
    memory.usedBytes shouldBe 0L
    memory.highWaterBytes should be <= 8 * longBytes
  }
