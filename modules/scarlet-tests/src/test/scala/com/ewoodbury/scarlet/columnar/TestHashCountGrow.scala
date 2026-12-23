package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * `HashCount.Table.grow` doubles the int-key table only on the supplied-keys path. Scan kernels
 * pre-size the table per batch and refuse a full one, while [[HashCount.partialKeys]] supplies
 * keys against a row estimate the real keys can exceed. The current tests never reach the load
 * limit. Coverage-gap survey, 2026-12-12.
 */
final class TestHashCountGrow extends AnyFlatSpec with Matchers:

  private def counts(batch: ColumnBatch): Map[Int, Int] =
    BatchCodec.decodeIntPairs(batch).toMap

  "HashCount.partialKeys" should "grow the table past the load limit and keep every count" in {
    HashCount.resetReuseForTest()
    HashCount.resetPeakForTest()
    // An estimate of 4 rows borrows the 16-slot minimum table: load limit 8. Forty-one distinct
    // keys, each supplied twice, force grows at 8, 16, and 32 occupied, to a 128-slot table.
    val distinct: Vector[Int] =
      Vector(Int.MinValue, -1, 0, 1, Int.MaxValue) ++ (2 until 38).map(index => index * 31)
    distinct.length shouldBe 41
    val supplied = distinct.iterator.flatMap(key => Iterator(key, key)).toVector
    val counted = HashCount.partialKeys(4)(add => supplied.foreach(add))

    counts(counted) shouldBe distinct.map(_ -> 2).toMap
    HashCount.peakSlotsForTest shouldBe 128
  }

  it should "merge duplicates of a pre-grow key into the surviving slot after a rehash" in {
    HashCount.resetReuseForTest()
    val counted = HashCount.partialKeys(4) { add =>
      add(Int.MinValue)
      (0 until 20).foreach(add)
      add(Int.MinValue)
      add(Int.MaxValue)
      add(Int.MaxValue)
    }
    val result = counts(counted)

    result.size shouldBe 22
    result(Int.MinValue) shouldBe 2
    result(Int.MaxValue) shouldBe 2
    (0 until 20).foreach(key => result(key) shouldBe 1)
  }

  it should "publish an empty batch for a zero estimate" in {
    val counted = HashCount.partialKeys(0)(_ => ())

    counted.length shouldBe 0
  }

  it should "refuse a negative row estimate" in {
    an[IllegalArgumentException] should be thrownBy HashCount.partialKeys(-1)(_ => ())
  }
