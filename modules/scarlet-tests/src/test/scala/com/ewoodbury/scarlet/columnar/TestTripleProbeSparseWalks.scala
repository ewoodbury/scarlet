package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * The sparse walks of [[TripleProbeSum]] run when any live build value, probe key, or probe value
 * carries a null. The coverage-gap survey (2026-12-12) found neither ever ran: every existing
 * triple-probe test keeps all three sides present. These pin the null semantics: a null probe key
 * is not a hit, a null component on a hit declines through [[TripleToIntLong.rejectNull]], and
 * [[TripleProbeSum.countKept]] either drops a null hit or declines it, per `dropNull`.
 */
final class TestTripleProbeSparseWalks extends AnyFlatSpec with Matchers:

  private def side(rows: Seq[(Option[Int], Option[Int])]): HashJoin.JoinSide =
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.fromNullable(rows.map(_._1)),
        Int32Column.fromNullable(rows.map(_._2)),
      ),
      rows.length,
    )
    HashJoin.JoinSide(batch, key = 0, value = 1)

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private val probeSum: TripleToIntLong.TripleMap =
    (key: Int, left: Int, right: Int) => (key, left.toLong + right.toLong)

  private def sumsOf(batch: ColumnBatch): Map[Int, Long] =
    (batch.columns.lift(0), batch.columns.lift(1)) match
      case (Some(keys: Int32Column), Some(sums: Int64Column)) =>
        (0 until batch.length).map(row => keys.values(row) -> sums.values(row)).toMap
      case other => fail(s"sum published $other")

  private def countsOf(batch: ColumnBatch): Map[Int, Int] =
    BatchCodec.decodeIntPairs(batch).toMap

  "TripleProbeSum.sum" should "skip a null probe key and sum the present hits" in {
    // The key-0 build row is the witness: a null key read as present stores 0, and the hit
    // would change the sum.
    val build =
      side(
        Seq((Some(1), Some(10)), (Some(1), Some(20)), (Some(2), Some(30)), (Some(0), Some(100))),
      )
    val probe = side(Seq((None, Some(5)), (Some(1), Some(5)), (Some(3), Some(7))))

    sumsOf(TripleProbeSum.sum(build, probe, probeSum)) shouldBe Map(1 -> 40L)
  }

  it should "match the dense walk when the null row contributes nothing" in {
    val build = side(Seq((Some(1), Some(10)), (Some(2), Some(30)), (Some(0), Some(100))))
    val dense = side(Seq((Some(1), Some(5))))
    val sparse = side(Seq((None, Some(5)), (Some(1), Some(5))))

    sumsOf(TripleProbeSum.sum(build, dense, probeSum)) shouldBe
      sumsOf(TripleProbeSum.sum(build, sparse, probeSum))
    sumsOf(TripleProbeSum.sum(build, sparse, probeSum)) shouldBe Map(1 -> 15L)
  }

  it should "decline a null build value on a hit" in {
    val build = side(Seq((Some(1), None)))
    val probe = side(Seq((Some(1), Some(5))))

    val thrown = intercept[ColumnarFallback] { TripleProbeSum.sum(build, probe, probeSum) }
    thrown.getMessage should include("null component")
  }

  it should "decline a null probe value on a hit" in {
    val build = side(Seq((Some(1), Some(10))))
    val probe = side(Seq((Some(1), None)))

    val thrown = intercept[ColumnarFallback] { TripleProbeSum.sum(build, probe, probeSum) }
    thrown.getMessage should include("null component")
  }

  "TripleProbeSum.countKept" should "drop a null hit without calling keep when dropNull is set" in {
    // The key-0 build row witnesses the null probe key: read as present, it would count.
    val build =
      side(Seq((Some(1), Some(10)), (Some(1), None), (Some(2), Some(20)), (Some(0), Some(100))))
    val probe =
      side(Seq((None, Some(5)), (Some(1), Some(5)), (Some(1), None), (Some(2), Some(5))))
    val keeps = Array[Int](0)
    val keep: PairKernel.IntTriplePredicate = (_, _, _) =>
      keeps(0) += 1
      true

    countsOf(TripleProbeSum.countKept(build, probe, probeSum, keep, dropNull = true)) shouldBe
      Map(1 -> 1, 2 -> 1)
    keeps(0) shouldBe 2
  }

  it should "decline a null hit when dropNull is not set" in {
    val build = side(Seq((Some(1), Some(10)), (Some(1), None)))
    val probe = side(Seq((Some(1), Some(5))))
    val keep: PairKernel.IntTriplePredicate = (_, _, _) => true

    val thrown = intercept[ColumnarFallback] {
      TripleProbeSum.countKept(build, probe, probeSum, keep, dropNull = false)
    }
    thrown.getMessage should include("null component")
  }

  it should "count a present hit when dropNull is not set and another row is null" in {
    val build = side(Seq((Some(1), Some(10)), (Some(2), Some(20)), (Some(0), Some(100))))
    val probe = side(Seq((None, Some(5)), (Some(1), Some(5))))
    val keep: PairKernel.IntTriplePredicate = (_, _, _) => true

    // The sparse walk came from the null probe key. The hit itself carries no null, so
    // dropNull = false keeps it.
    countsOf(TripleProbeSum.countKept(build, probe, probeSum, keep, dropNull = false)) shouldBe
      Map(1 -> 1)
  }
