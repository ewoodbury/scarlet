package com.ewoodbury.scarlet.columnar

import java.math.{BigDecimal, BigInteger}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** The average of a decimal is the closest double to the exact quotient, whichever way it is made. */
final class TestDecimalMean extends AnyFlatSpec with Matchers:

  private def check(scale: Int, sums: Vector[BigInteger], counts: Vector[Long]): Unit =
    val rows = sums.size
    // Each seventh sum and each fifth count is missing.
    val sumLive = Array.tabulate(rows)(_ % 7 != 3)
    val countLive = Array.tabulate(rows)(_ % 5 != 4)
    val wide = sums.exists(_.bitLength > 59)
    val left =
      if wide then
        DecimalColumn.wide(
          38,
          scale,
          sums.map(_.shiftRight(64).longValue).toArray,
          sums.map(_.longValue).toArray,
          Validity.packed(sumLive),
          rows,
        )
      else DecimalColumn.of(18, scale, sums.map(_.longValue).toArray, Validity.packed(sumLive), rows)
    val right = Int64Column.of(counts.toArray, Validity.packed(countLive), rows)
    DecimalMean.column(left, right, rows) match
      case found: Float64Column =>
        sums.zip(counts).zipWithIndex.foreach { case ((sum, count), row) =>
          val live = sumLive(row) && countLive(row)
          found.isValid(row) shouldBe live
          if live then
            val expected = DecimalMean.quotient(new BigDecimal(sum, scale), BigDecimal.valueOf(count))
            withClue(s"$sum / 10^$scale / $count: ") {
              java.lang.Double.doubleToRawLongBits(found.values(row)) shouldBe
                java.lang.Double.doubleToRawLongBits(expected)
            }
        }
      case other => fail(s"unexpected ${other.logicalType}")

  private val edge = BigInteger.ONE.shiftLeft(53)
  private val near = Vector(-1, 0, 1).map(by => edge.add(BigInteger.valueOf(by.toLong)))

  "the average of a decimal" should "be the exact quotient rounded once" in {
    val random = new scala.util.Random(7)
    Vector(0, 1, 2, 4, 9, 15, 16, 18).foreach { scale =>
      val sums = Vector.fill(4000) {
        val some = BigInteger.valueOf(random.nextLong() >> (random.nextInt(58) + 5))
        if random.nextBoolean() then some else some.negate
      }
      check(scale, sums, Vector.fill(4000)(1L + (random.nextLong() >>> (random.nextInt(50) + 13))))
    }
  }

  it should "be exact on both sides of what a double holds" in {
    val sums = (near ++ near.map(_.negate) ++ Vector(0, 1, -1, 5).map(v => BigInteger.valueOf(v.toLong)))
    val counts = Vector(1L, 3L, 7L, (1L << 53) / 100, (1L << 53) / 100 + 1, (1L << 53) + 1)
    Vector(0, 2, 15, 16).foreach { scale =>
      val pairs = for sum <- sums; count <- counts yield (sum, count)
      check(scale, pairs.map(_._1), pairs.map(_._2))
    }
  }

  it should "be right for sums of more than 18 digits" in {
    val random = new scala.util.Random(8)
    val sums = Vector.tabulate(2000) { row =>
      val some = new BigInteger(1 + random.nextInt(120), random.self)
      if row % 2 == 0 then some else some.negate
    }
    check(2, sums, Vector.fill(2000)(1L + random.nextInt(1000000)))
  }

  it should "refuse a count of zero" in {
    val sums = DecimalColumn.of(18, 2, Array(1L), Validity.allValid(1), 1)
    an[IllegalArgumentException] should be thrownBy
      DecimalMean.column(sums, Int64Column.of(Array(0L), Validity.allValid(1), 1), 1)
  }
