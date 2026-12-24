package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * `JoinSlots.sumNullable` is the nullable arm of the join-pair value sum:
 * [[JoinSlots.foldValuePair]] takes it only when a build value, a probe key, or a probe value
 * carries a null. The current join-sum tests keep every value present, so the arm never runs.
 * Coverage-gap survey, 2026-12-12.
 */
final class TestJoinSumNulls extends AnyFlatSpec with Matchers:

  private def side(rows: Seq[(Option[Int], Option[Int])]): HashJoin.JoinSide =
    val keys = Int32Column.fromNullable(rows.map(_._1))
    val values = Int32Column.fromNullable(rows.map(_._2))
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(keys, values),
      rows.length,
    )
    HashJoin.JoinSide(batch, key = 0, value = 1)

  "sumValuePair" should "drop null values and miss null probe keys" in {
    val build = side(Seq((Some(1), Some(10)), (Some(1), None), (Some(2), Some(20))))
    val probe = side(Seq((Some(1), Some(5)), (Some(1), None), (Some(3), Some(7)), (None, Some(9))))

    // Probe (1,5): chain {10, null} folds to 10*31 + 5*1. The null partner, the null probe
    // value, and the two misses add nothing.
    HashJoin.sumValuePair(build, probe) shouldBe 315L
  }

  it should "contribute nothing when every build value in a chain is null" in {
    HashJoin.sumValuePair(side(Seq((Some(1), None))), side(Seq((Some(1), Some(5))))) shouldBe 0L
  }

  it should "return zero for an empty probe side and an empty build side" in {
    val build = side(Seq((Some(1), Some(10))))

    HashJoin.sumValuePair(build, side(Seq.empty)) shouldBe 0L
    HashJoin.sumValuePair(side(Seq.empty), build) shouldBe 0L
  }

  it should "fold as long and keep Int extremes" in {
    val max = Int.MaxValue
    HashJoin.sumValuePair(
      side(Seq((Some(max), Some(max)))),
      side(Seq((Some(max), Some(max)))),
    ) shouldBe
      max.toLong * 31L + max.toLong
    // The MaxValue case is what pins the long fold: 2147483647 * 32 overflows an Int. The
    // negative case only pins the sign: (-5) * 31 + 7 = -148.
    HashJoin.sumValuePair(
      side(Seq((Some(-1), Some(-5)))),
      side(Seq((Some(-1), Some(7)))),
    ) shouldBe -148L
  }

  it should "fold a dense build chain when only the probe side carries nulls" in {
    val build = side(Seq((Some(1), Some(10)), (Some(1), Some(11)), (Some(2), Some(20))))
    val probe =
      side(Seq((Some(1), Some(5)), (Some(1), None), (None, Some(9)), (Some(2), Some(7))))

    // Every build value is present, so the nullable arm takes its dense-chain loop. (1,5):
    // 21*31 + 5*2 = 661; the null probe value and the null probe key add nothing; (2,7):
    // 20*31 + 7 = 627.
    HashJoin.sumValuePair(build, probe) shouldBe 1288L
  }

  it should "keep the dense fold unchanged when no null is present" in {
    val build = side(Seq((Some(1), Some(10)), (Some(1), Some(11)), (Some(2), Some(20))))
    val probe =
      side(Seq((Some(1), Some(5)), (Some(1), Some(6)), (Some(2), Some(7)), (Some(3), Some(1))))

    // (1,5): 21*31 + 5*2 = 661; (1,6): 21*31 + 6*2 = 663; (2,7): 20*31 + 7 = 627; (3,1): miss.
    HashJoin.sumValuePair(build, probe) shouldBe 1951L
  }

  it should "match the row model on a mixed null batch" in {
    // Deterministic mixed batch: sixteen build keys, one value in five null, probe keys and
    // values null on a schedule. The row model adds build*31+probe per match with both values
    // present; a null probe key never matches.
    val buildRows: Seq[(Option[Int], Option[Int])] = (0 until 64).map { row =>
      (Some(row % 16), if (row % 5 == 0) None else Some((row * 37) % 1000 - 500))
    }
    val probeRows: Seq[(Option[Int], Option[Int])] = (0 until 48).map { row =>
      (
        if (row % 11 == 0) None else Some(row % 20),
        if (row % 7 == 0) None else Some(row * 13),
      )
    }

    val chains = buildRows
      .groupBy(_._1.get)
      .map { case (key, rows) =>
        key -> (rows.flatMap(_._2).map(_.toLong).sum, rows.count(_._2.isDefined))
      }
    val expected = probeRows.foldLeft(0L) { (total, row) =>
      (row._1, row._2) match
        case (Some(key), Some(value)) =>
          chains.get(key) match
            case Some((sum, count)) => total + sum * 31L + value.toLong * count
            case None => total
        case _ => total
    }

    HashJoin.sumValuePair(side(buildRows), side(probeRows)) shouldBe expected
  }
