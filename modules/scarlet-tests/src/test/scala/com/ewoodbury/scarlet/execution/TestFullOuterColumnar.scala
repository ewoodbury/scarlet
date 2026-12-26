package com.ewoodbury.scarlet.execution

import java.nio.file.Path

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Plan, TypedJoin}
import com.ewoodbury.scarlet.execution.schema.KernelChoice
import com.ewoodbury.scarlet.runtime.ScarletRuntime

import SortMergeOuterFixture.*

/**
 * Full outer join against the row-path `fullOuterJoin`. The row executor ignores the strategy hint
 * and always shuffle-hashes, so turning columnar execution off is the oracle. The probe is the
 * left input. Both values are optional.
 */
class TestFullOuterColumnar extends OuterColumnarSuite("full outer"):

  "broadcast full outer join" should "match the row path" in {
    val cases = Seq(
      "matches" -> (
        Seq(Seq(1 -> 10), Seq(2 -> 20)),
        Seq(Seq(1 -> 100, 2 -> 200)),
      ),
      "left-only rows" -> (
        Seq(Seq(1 -> 10, 3 -> 30), Seq(4 -> 40)),
        Seq(Seq(1 -> 100)),
      ),
      "right-only rows" -> (
        Seq(Seq(1 -> 10), Seq(2 -> 20)),
        Seq(Seq(1 -> 100, 4 -> 40, 5 -> 50)),
      ),
      "duplicate keys" -> (
        Seq(Seq(1 -> 10, 1 -> 11), Seq(2 -> 20)),
        Seq(Seq(1 -> 100, 1 -> 101), Seq(2 -> 200, 2 -> 201)),
      ),
      "null key on the left only" -> (
        Seq(Seq(pair(Some(0), Some(5))), Seq(pair(None, Some(7)))),
        Seq(Seq(0 -> 50, 1 -> 100)),
      ),
      "null key on the right only" -> (
        Seq(Seq(0 -> 5), Seq(1 -> 10)),
        Seq(Seq(pair(Some(0), Some(50)), pair(None, Some(99)))),
      ),
      // A present pair is first so the source is classified as int pairs. A leading null key
      // does not witness a pair, and that plan stays on the row path.
      "null key on both sides" -> (
        Seq(Seq(pair(Some(1), Some(10)), pair(None, Some(4))), Seq(pair(None, Some(5)))),
        Seq(Seq(pair(Some(1), Some(100)), pair(None, Some(8))), Seq(pair(None, Some(9)))),
      ),
      // Keys 0 and 1 are bits of one validity word. Four probe batches and four threads OR
      // those bits after the probes join.
      "matches in one validity word" -> (
        Seq(Seq(0 -> 10), Seq(1 -> 11), Seq(0 -> 12), Seq(3 -> 30)),
        Seq(Seq(0 -> 100, 1 -> 101, 8 -> 80)),
      ),
    )
    cases.foreach { case (label, (leftParts, rightParts)) =>
      val rows = matchesRow(label, Some(Plan.JoinStrategy.Broadcast), leftParts, rightParts)
      if (label.contains("null key on the left")) then
        rows.exists(_._3.contains(7)) shouldBe false
        rows.exists { row =>
          row._1.contains(0) && row._2.contains(5) && row._3.contains(50)
        } shouldBe true
        rows.count(row => row._1.isEmpty && row._2.contains(7) && row._3.isEmpty) shouldBe 1
      if (label.contains("null key on the right")) then
        rows.exists { row =>
          row._1.contains(0) && row._2.contains(5) && row._3.contains(99)
        } shouldBe false
        rows.count(row => row._1.isEmpty && row._2.isEmpty && row._3.contains(99)) shouldBe 1
      if (label.contains("both sides")) then
        rows.count(row => row._1.isEmpty && row._2.isDefined && row._3.isEmpty) shouldBe 2
        rows.count(row => row._1.isEmpty && row._2.isEmpty && row._3.isDefined) shouldBe 2
        rows.count(row => row._1.contains(1) && row._2.isDefined && row._3.isDefined) shouldBe 1
      if (label.contains("validity word")) then
        copies(rows, (Some(0), None, Some(100))) shouldBe 0
        copies(rows, (Some(1), None, Some(101))) shouldBe 0
        copies(rows, (Some(8), None, Some(80))) shouldBe 1
    }
  }

  it should "emit every build row when the probe is empty" in {
    val build = source(
      Seq(
        Seq(pair(Some(1), Some(100)), pair(None, Some(7))),
        Seq(pair(Some(4), Some(40))),
      ),
    )
    val probe = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 2).plan
    val plan = TypedJoin.fullOuter(probe, build, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)))
    val columnar = canonical(collect(plan, columnar = true))
    columnar should contain theSameElementsAs Seq(
      (Some(1), None, Some(100)),
      (None, None, Some(7)),
      (Some(4), None, Some(40)),
    )
    columnar should contain theSameElementsAs canonical(collect(plan, columnar = false))

    val emptyBuild = TypedJoin.fullOuter(
      source(Seq(Seq(pair(Some(1), Some(10))), Seq(pair(None, Some(3))))),
      DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 2).plan,
      TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)),
    )
    val bothEmpty = TypedJoin.fullOuter(
      DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 2).plan,
      DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 3).plan,
      TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)),
    )
    canonical(collect(emptyBuild, columnar = true)) should contain theSameElementsAs Seq(
      (Some(1), Some(10), None),
      (None, Some(3), None),
    )
    canonical(collect(emptyBuild, columnar = true)) should contain theSameElementsAs canonical(
      collect(emptyBuild, columnar = false),
    )
    canonical(collect(bothEmpty, columnar = true)) shouldBe empty
    canonical(collect(bothEmpty, columnar = false)) shouldBe empty
  }

  it should "follow the left input's partition count" in {
    val left = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 5).plan
    val right = DatasetPlans.ofIntPairs(Array(1), Array(10), 2).plan
    val plan = TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)))
    PhysicalPlanner.partitioning(plan).map(_.distribution) shouldBe Some(Distribution.Unknown(5))
  }

  it should "record an absence bit on either value" in {
    val probe = com.ewoodbury.scarlet.columnar.NullableCodec.nullableIntPairs(
      Seq((Some(1), Some(10)), (Some(2), Some(11)), (None, Some(7))),
    )
    val build = com.ewoodbury.scarlet.columnar.NullableCodec.nullableIntPairs(
      Seq((Some(1), Some(100)), (Some(4), Some(40)), (None, Some(99))),
    )
    val parts = ColumnPipeline.broadcastFullOuterJoin(
      Vector(probe),
      Vector(build),
      parallelism = 1,
      EngineConfig.get.broadcastBuildBudgetBytes,
    )
    val rows = parts.flatMap(validityRows)
    rows.find(_.key.contains(1)).getOrElse(fail("missing matched row")) shouldBe ValidityRow(
      Some(1),
      leftValid = true,
      rightValid = true,
      leftAbsent = false,
      rightAbsent = false,
    )
    rows.find(_.key.contains(2)).getOrElse(fail("missing left-only row")) shouldBe ValidityRow(
      Some(2),
      leftValid = true,
      rightValid = false,
      leftAbsent = false,
      rightAbsent = true,
    )
    rows.find(_.key.contains(4)).getOrElse(fail("missing right-only row")) shouldBe ValidityRow(
      Some(4),
      leftValid = false,
      rightValid = true,
      leftAbsent = true,
      rightAbsent = false,
    )
    rows
      .find(row => row.key.isEmpty && row.leftValid)
      .getOrElse(
        fail("missing null probe key"),
      ) shouldBe ValidityRow(
      None,
      leftValid = true,
      rightValid = false,
      leftAbsent = false,
      rightAbsent = true,
    )
    rows
      .find(row => row.key.isEmpty && !row.leftValid)
      .getOrElse(
        fail("missing null build key"),
      ) shouldBe ValidityRow(
      None,
      leftValid = false,
      rightValid = true,
      leftAbsent = true,
      rightAbsent = false,
    )
    rows.exists(row => !row.leftValid && !row.rightValid) shouldBe false
    assertBothOptional(parts)
  }

  it should "emit every build row from an empty probe vector" in {
    val build = com.ewoodbury.scarlet.columnar.NullableCodec.nullableIntPairs(
      Seq((Some(1), Some(100)), (None, Some(7)), (Some(4), Some(40))),
    )
    val parts = ColumnPipeline.broadcastFullOuterJoin(
      Vector.empty,
      Vector(build),
      parallelism = 4,
      EngineConfig.get.broadcastBuildBudgetBytes,
    )
    val rows = parts.flatMap(validityRows)
    rows should contain theSameElementsAs Seq(
      ValidityRow(
        Some(1),
        leftValid = false,
        rightValid = true,
        leftAbsent = true,
        rightAbsent = false,
      ),
      ValidityRow(
        Some(4),
        leftValid = false,
        rightValid = true,
        leftAbsent = true,
        rightAbsent = false,
      ),
      ValidityRow(
        None,
        leftValid = false,
        rightValid = true,
        leftAbsent = true,
        rightAbsent = false,
      ),
    )
    parts.flatMap(batch => canonical(BatchCodec.decodeOuter(batch, AbsentSide.Both))) should
      contain theSameElementsAs Seq(
        (Some(1), None, Some(100)),
        (Some(4), None, Some(40)),
        (None, None, Some(7)),
      )
  }

  it should "keep both bits when two threads match different rows of one word" in {
    val probe = Vector(
      BatchCodec.intPairs(Seq((0, 10))),
      BatchCodec.intPairs(Seq((1, 11))),
      BatchCodec.intPairs(Seq((0, 12))),
      BatchCodec.intPairs(Seq((3, 30))),
    )
    val build = Vector(BatchCodec.intPairs(Seq((0, 100), (1, 101), (8, 80))))
    val parts = ColumnPipeline.broadcastFullOuterJoin(
      probe,
      build,
      parallelism = 4,
      EngineConfig.get.broadcastBuildBudgetBytes,
    )
    val decoded = parts.flatMap(batch => canonical(BatchCodec.decodeOuter(batch, AbsentSide.Both)))
    decoded should contain theSameElementsAs Seq(
      (Some(0), Some(10), Some(100)),
      (Some(1), Some(11), Some(101)),
      (Some(0), Some(12), Some(100)),
      (Some(3), Some(30), None),
      (Some(8), None, Some(80)),
    )
    copies(decoded, (Some(0), None, Some(100))) shouldBe 0
    copies(decoded, (Some(1), None, Some(101))) shouldBe 0
  }

  it should "keep a null value columnar and match the row path" in {
    // A null value is matched. Key 3 and key 4 have no partner at all.
    val nullProbe = TypedJoin.fullOuter(
      source(Seq(Seq(pair(Some(2), Some(20)), pair(Some(1), None), 3 -> 30))),
      source(Seq(Seq(1 -> 100, 2 -> 200))),
      TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)),
    )
    val nullBuild = TypedJoin.fullOuter(
      source(Seq(Seq(1 -> 10, 2 -> 20))),
      source(Seq(Seq(pair(Some(2), Some(200)), pair(Some(1), None), 4 -> 40))),
      TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)),
    )
    Seq(nullProbe, nullBuild).foreach { plan =>
      EngineConfig.set(runningConf)
      PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some("BroadcastFullOuter(Scan, Scan)")
      TypedActs.tryRun(plan).isDefined shouldBe true
      agree(collect(plan, columnar = true), collect(plan, columnar = false))
    }
  }

  "shuffle-hash full outer join" should "match the row path across four partitions" in {
    val cases = Seq(
      "matches" -> (
        Seq(Seq(1 -> 10), Seq(2 -> 20), Seq(3 -> 30), Seq(4 -> 40)),
        Seq(Seq(1 -> 100), Seq(2 -> 200), Seq.empty[(Int, Int)], Seq(4 -> 400)),
      ),
      "left-only rows" -> (
        Seq(Seq(1 -> 10), Seq(3 -> 30), Seq(4 -> 40), Seq(6 -> 60)),
        Seq(Seq(1 -> 100), Seq.empty[(Int, Int)], Seq.empty[(Int, Int)], Seq.empty[(Int, Int)]),
      ),
      "right-only rows" -> (
        Seq(Seq(1 -> 10), Seq.empty[(Int, Int)], Seq.empty[(Int, Int)], Seq.empty[(Int, Int)]),
        Seq(Seq(1 -> 100), Seq(2 -> 20), Seq(5 -> 50), Seq(4 -> 40)),
      ),
      "duplicate keys" -> (
        Seq(Seq(1 -> 10, 1 -> 11), Seq.empty[(Int, Int)], Seq(2 -> 20), Seq(2 -> 21)),
        Seq(Seq(1 -> 100, 1 -> 101), Seq(2 -> 200), Seq.empty[(Int, Int)], Seq(1 -> 102)),
      ),
      "null key on the left only" -> (
        Seq(
          Seq(pair(Some(0), Some(5))),
          Seq(pair(None, Some(7))),
          Seq.empty[(Int, Int)],
          Seq(pair(Some(2), Some(20))),
        ),
        Seq(Seq(0 -> 50), Seq(1 -> 100), Seq.empty[(Int, Int)], Seq(2 -> 200)),
      ),
      "null key on the right only" -> (
        Seq(Seq(0 -> 5), Seq(1 -> 10), Seq.empty[(Int, Int)], Seq(2 -> 20)),
        Seq(
          Seq(pair(Some(0), Some(50))),
          Seq(pair(None, Some(99))),
          Seq.empty[(Int, Int)],
          Seq(pair(Some(3), Some(30))),
        ),
      ),
      "null key on both sides" -> (
        Seq(
          Seq(pair(Some(1), Some(10)), pair(None, Some(4))),
          Seq(pair(None, Some(5))),
          Seq.empty[(Int, Int)],
          Seq.empty[(Int, Int)],
        ),
        Seq(
          Seq(pair(Some(1), Some(100)), pair(None, Some(8))),
          Seq.empty[(Int, Int)],
          Seq.empty[(Int, Int)],
          Seq(pair(None, Some(9))),
        ),
      ),
    )
    val hints = Seq(
      "shuffle-hash" -> Some(Plan.JoinStrategy.ShuffleHash),
      "absent hint" -> Option.empty[Plan.JoinStrategy],
    )
    hints.foreach { case (hint, strategy) =>
      cases.foreach { case (label, (leftParts, rightParts)) =>
        withClue(s"$hint: ") {
          leftParts.length should be >= 4
          rightParts.length should be >= 4
          val rows = matchesRow(label, strategy, leftParts, rightParts)
          if (label.contains("null key on the left")) then
            rows.count(row => row._1.isEmpty && row._2.contains(7) && row._3.isEmpty) shouldBe 1
            rows.exists(_._3.contains(7)) shouldBe false
          if (label.contains("null key on the right")) then
            rows.count(row => row._1.isEmpty && row._2.isEmpty && row._3.contains(99)) shouldBe 1
            rows.exists { row =>
              row._1.contains(0) && row._2.contains(5) && row._3.contains(99)
            } shouldBe false
          if (label.contains("both sides")) then
            rows.count(row => row._1.isEmpty && row._2.isDefined && row._3.isEmpty) shouldBe 2
            rows.count(row => row._1.isEmpty && row._2.isEmpty && row._3.isDefined) shouldBe 2
        }
      }
    }
  }

  it should "meet a key that starts in different source partitions" in {
    // Key 4 hashes to partition 0, the same bucket as key 0, but the two inputs start in
    // different source partitions. Key 0 is partition 0's first build row and matches. Key 1
    // is partition 1's first build row and does not. A bitmap shared across partitions would
    // emit key 0 again or drop key 1.
    val leftParts = Seq(
      Seq(4 -> 40),
      Seq.empty[(Int, Int)],
      Seq.empty[(Int, Int)],
      Seq(0 -> 10),
    )
    val rightParts = Seq(
      Seq(1 -> 200),
      Seq(0 -> 100),
      Seq(4 -> 400, 4 -> 401),
      Seq(5 -> 500),
    )
    val expected = Seq(
      (Some(4), Some(40), Some(400)),
      (Some(4), Some(40), Some(401)),
      (Some(0), Some(10), Some(100)),
      (Some(1), None, Some(200)),
      (Some(5), None, Some(500)),
    )
    val hints = Seq(
      "shuffle-hash" -> Some(Plan.JoinStrategy.ShuffleHash),
      "absent hint" -> Option.empty[Plan.JoinStrategy],
    )
    hints.foreach { case (hint, strategy) =>
      withClue(s"$hint: ") {
        val plan =
          TypedJoin.fullOuter(source(leftParts), source(rightParts), TypedJoin.hint(strategy))
        PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(
          "HashFullOuter(Exchange(Scan), Exchange(Scan))",
        )
        val rows = canonical(collect(plan, columnar = true))
        rows should contain theSameElementsAs expected
        rows should contain theSameElementsAs canonical(collect(plan, columnar = false))
        copies(rows, (Some(0), None, Some(100))) shouldBe 0
        copies(rows, (Some(4), None, Some(400))) shouldBe 0
        copies(rows, (Some(4), None, Some(401))) shouldBe 0
        copies(rows, (Some(1), None, Some(200))) shouldBe 1
        val (parts, absent) = published(plan)
        absent shouldBe AbsentSide.Both
        parts.length should be >= 4
        val located = parts.zipWithIndex.flatMap { (batch, part) =>
          validityRows(batch).map(row => (part, row))
        }
        def home(key: Int): Seq[Int] =
          located.filter(_._2.key.contains(key)).map(_._1).distinct
        home(4) shouldBe Seq(Math.floorMod(4, 4))
        home(0) shouldBe Seq(Math.floorMod(0, 4))
        home(1) shouldBe Seq(Math.floorMod(1, 4))
        home(5) shouldBe Seq(Math.floorMod(5, 4))
        located.find(_._2.key.contains(0)).map(_._2.leftValid) shouldBe Some(true)
        located.find(_._2.key.contains(0)).map(_._2.leftAbsent) shouldBe Some(false)
        located.find(_._2.key.contains(1)).map(_._2.leftValid) shouldBe Some(false)
        located.find(_._2.key.contains(1)).map(_._2.leftAbsent) shouldBe Some(true)
        located.find(_._2.key.contains(1)).map(_._2.rightValid) shouldBe Some(true)
        located.find(_._2.key.contains(1)).map(_._2.rightAbsent) shouldBe Some(false)
      }
    }
  }

  it should "emit every build row when a shuffled probe is empty" in {
    val probe = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 4).plan
    val build = source(
      Seq(
        Seq(pair(Some(1), Some(100))),
        Seq(pair(None, Some(7))),
        Seq(pair(Some(4), Some(40))),
        Seq(pair(Some(5), Some(50))),
      ),
    )
    val hints = Seq(Some(Plan.JoinStrategy.ShuffleHash), Option.empty[Plan.JoinStrategy])
    hints.foreach { strategy =>
      val plan = TypedJoin.fullOuter(probe, build, TypedJoin.hint(strategy))
      val rows = canonical(collect(plan, columnar = true))
      rows should contain theSameElementsAs Seq(
        (Some(1), None, Some(100)),
        (None, None, Some(7)),
        (Some(4), None, Some(40)),
        (Some(5), None, Some(50)),
      )
      rows should contain theSameElementsAs canonical(collect(plan, columnar = false))
    }
    val emptyBuild = TypedJoin.fullOuter(
      source(
        Seq(
          Seq(pair(Some(1), Some(10))),
          Seq(pair(None, Some(3))),
          Seq.empty[(Int, Int)],
          Seq.empty[(Int, Int)],
        ),
      ),
      DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 4).plan,
      TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash)),
    )
    val bothEmpty = TypedJoin.fullOuter(
      DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 4).plan,
      DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 4).plan,
      TypedJoin.hint(None),
    )
    canonical(collect(emptyBuild, columnar = true)) should contain theSameElementsAs Seq(
      (Some(1), Some(10), None),
      (None, Some(3), None),
    )
    canonical(collect(bothEmpty, columnar = true)) shouldBe empty
    canonical(collect(bothEmpty, columnar = false)) shouldBe empty
  }

  it should "keep a shuffled null value columnar and match the row path" in {
    // A null value is matched. Key 3 and key 4 have no partner at all.
    val nullProbe = TypedJoin.fullOuter(
      source(
        Seq(
          Seq(pair(Some(2), Some(20))),
          Seq(pair(Some(1), None), 3 -> 30),
          Seq.empty[(Int, Int)],
          Seq.empty[(Int, Int)],
        ),
      ),
      source(Seq(Seq(1 -> 100), Seq(2 -> 200), Seq.empty[(Int, Int)], Seq.empty[(Int, Int)])),
      TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash)),
    )
    val nullBuild = TypedJoin.fullOuter(
      source(Seq(Seq(1 -> 10), Seq(2 -> 20), Seq.empty[(Int, Int)], Seq.empty[(Int, Int)])),
      source(
        Seq(
          Seq(pair(Some(2), Some(200))),
          Seq(pair(Some(1), None), 4 -> 40),
          Seq.empty[(Int, Int)],
          Seq.empty[(Int, Int)],
        ),
      ),
      TypedJoin.hint(None),
    )
    Seq(nullProbe, nullBuild).foreach { plan =>
      EngineConfig.set(runningConf)
      PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(
        "HashFullOuter(Exchange(Scan), Exchange(Scan))",
      )
      TypedActs.tryRun(plan).isDefined shouldBe true
      agree(collect(plan, columnar = true), collect(plan, columnar = false))
    }
  }

  it should "copy a null value and mark a missing partner absent" in {
    val probe = com.ewoodbury.scarlet.columnar.NullableCodec
      .nullableIntPairs(Seq((Some(1), None), (Some(3), Some(30))))
    val build = com.ewoodbury.scarlet.columnar.NullableCodec
      .nullableIntPairs(Seq((Some(1), Some(100)), (Some(4), Some(40))))
    val present = BatchCodec.intPairs(Seq((1, 10), (3, 30)))
    val nullBuild = com.ewoodbury.scarlet.columnar.NullableCodec
      .nullableIntPairs(Seq((Some(1), None), (Some(4), Some(40))))
    val budget = EngineConfig.get.broadcastBuildBudgetBytes
    val broadcast = ColumnPipeline.broadcastFullOuterJoin(
      Vector(probe),
      Vector(build),
      parallelism = 1,
      budget,
    )
    broadcast.flatMap(validityRows) should contain theSameElementsAs Seq(
      ValidityRow(
        Some(1),
        leftValid = false,
        rightValid = true,
        leftAbsent = false,
        rightAbsent = false,
      ),
      ValidityRow(
        Some(3),
        leftValid = true,
        rightValid = false,
        leftAbsent = false,
        rightAbsent = true,
      ),
      ValidityRow(
        Some(4),
        leftValid = false,
        rightValid = true,
        leftAbsent = true,
        rightAbsent = false,
      ),
    )
    val hashed = ColumnPipeline.hashFullOuterJoin(
      Vector(present),
      Vector(nullBuild),
      numPartitions = 1,
      parallelism = 1,
      batchSize = 8,
      budget,
    )
    hashed.flatMap(validityRows) should contain theSameElementsAs Seq(
      ValidityRow(
        Some(1),
        leftValid = true,
        rightValid = false,
        leftAbsent = false,
        rightAbsent = false,
      ),
      ValidityRow(
        Some(3),
        leftValid = true,
        rightValid = false,
        leftAbsent = false,
        rightAbsent = true,
      ),
      ValidityRow(
        Some(4),
        leftValid = false,
        rightValid = true,
        leftAbsent = true,
        rightAbsent = false,
      ),
    )
  }

  it should "charge the build table and not the matched-row bitmap" in {
    val probe = Vector(BatchCodec.intPairs(Seq((1, 10))))
    // Three present keys enter the table. The null key is carried beside it.
    val build = Vector(
      com.ewoodbury.scarlet.columnar.NullableCodec.nullableIntPairs(
        Seq((Some(1), Some(100)), (Some(2), Some(200)), (Some(3), Some(300)), (None, Some(9))),
      ),
    )
    val estimate = HashJoin.retainedBuildBytes(3)
    val refused = intercept[IllegalStateException] {
      ColumnPipeline.broadcastFullOuterJoin(
        probe,
        build,
        parallelism = 4,
        buildBudgetBytes = estimate - 1,
      )
    }
    refused.getMessage should include("above the budget")
    val fitted = ColumnPipeline.broadcastFullOuterJoin(
      probe,
      build,
      parallelism = 4,
      buildBudgetBytes = estimate,
    )
    fitted.flatMap(batch => canonical(BatchCodec.decodeOuter(batch, AbsentSide.Both))) should
      contain theSameElementsAs Seq(
        (Some(1), Some(10), Some(100)),
        (Some(2), None, Some(200)),
        (Some(3), None, Some(300)),
        (None, None, Some(9)),
      )
  }

  it should "lower sort-merge and match the row path" in {
    val left = DatasetPlans.fromIterable(Seq(1 -> 10), 2).plan
    val right = DatasetPlans.fromIterable(Seq(1 -> 20, 2 -> 30), 1).plan
    val sortMerge =
      TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    PhysicalPlanner.lower(sortMerge).map(_.shape) shouldBe Some(
      "SortMergeFullOuter(Exchange(Scan), Exchange(Scan))",
    )
    sameRows(collect(sortMerge, columnar = true), collect(sortMerge, columnar = false))
    EngineConfig.set(runningConf)
    PhysicalPlanner.lower(
      TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast))),
    ) match
      case Some(PhysicalOp.TypedJoin(_, _, KernelChoice.BroadcastFullOuter, None, _)) => succeed
      case other => fail(s"broadcast full outer did not lower: $other")
    val shuffleShape = "HashFullOuter(Exchange(Scan), Exchange(Scan))"
    PhysicalPlanner.lower(
      TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash))),
    ) match
      case Some(
            PhysicalOp.TypedJoin(
              PhysicalOp.Exchange(_),
              PhysicalOp.Exchange(_),
              KernelChoice.HashFullOuter,
              None,
              _,
            ),
          ) =>
        succeed
      case other => fail(s"shuffle full outer did not exchange both sides: $other")
    PhysicalPlanner
      .lower(TypedJoin.fullOuter(left, right, TypedJoin.hint(None)))
      .map(_.shape) shouldBe Some(shuffleShape)
  }

  "shuffle-hash full outer join" should "keep a null value on either input and match the row path" in {
    // Key 1 matches with a null left value. Key 2 matches with a null right value.
    // Key 3 has no partner. Key 4 is only on the right.
    /* A present pair comes first, so the source still witnesses int pairs. The null value is
     * later. */
    val left = source(Seq(Seq(2 -> 20, pair(Some(1), None), 3 -> 30)))
    val right = source(Seq(Seq(1 -> 100, pair(Some(2), None), 4 -> 40)))
    val plan =
      TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash)))
    EngineConfig.set(shuffledConf)
    PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(
      "HashFullOuter(Exchange(Scan), Exchange(Scan))",
    )
    TypedActs.tryRun(plan).isDefined shouldBe true
    val columnar = collect(plan, columnar = true)
    agree(columnar, collect(plan, columnar = false))
    containsInt(columnar, 30) shouldBe true
    containsInt(columnar, 40) shouldBe true
  }

  "sort-merge full outer join" should "match the row path in memory and over spilled runs" in {
    val plan = TypedJoin.fullOuter(
      source(Seq(sortMergeLeftRows)),
      source(Seq(sortMergeRightRows)),
      TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)),
    )
    val budget = SortMergeRuns.retainedBytes(2) + SortMergeRuns.retainedBytes(1)
    SortMergeRuns.retainedBytes(4) + SortMergeRuns.retainedBytes(3) should be > budget

    EngineConfig.set(runningConf)
    SortMergeRuns.resetForTest()
    val lowered =
      PhysicalPlanner.lower(plan).getOrElse(fail("sort-merge full outer did not lower"))
    lowered.kind shouldBe PhysicalOp.Kind.Triples
    lowered.shape shouldBe "SortMergeFullOuter(Exchange(Scan), Exchange(Scan))"
    val memory = canonical(collect(plan, columnar = true))
    val row = canonical(collect(plan, columnar = false))
    memory should contain theSameElementsAs row
    assertFullShape(memory)
    EngineConfig.set(runningConf)
    val fromBits = assertOuterBits(plan, AbsentSide.Both, memory)
    assertFullShape(fromBits)
    SortMergeRuns.filesWrittenForTest shouldBe 0L

    val spilled = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(plan))
      assertOuterBits(plan, AbsentSide.Both, rows)
      /* 96/32 covers two executions (collectCurrent and assertOuterBits's interpret). 20/8 and 2/0
       * are single executions. */
      SortMergeOuterFixture.assertSpill(dir, 96L, 32L)
      rows
    }
    spilled should contain theSameElementsAs memory
  }

  it should "keep every null-key row, including a repeated null key" in {
    val left = source(
      Seq(
        Seq(
          pair(Some(0), Some(10)),
          pair(None, Some(4)),
          pair(None, Some(4)),
          pair(None, Some(5)),
        ),
      ),
    )
    val right = source(
      Seq(
        Seq(
          pair(Some(4), Some(20)),
          pair(None, Some(8)),
          pair(None, Some(8)),
        ),
      ),
    )
    val plan = TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    val budget = SortMergeRuns.retainedBytes(1)
    SortMergeRuns.retainedBytes(1) + SortMergeRuns.retainedBytes(1) should be > budget
    EngineConfig.set(runningConf)
    val rows = canonical(collect(plan, columnar = true))
    rows should contain theSameElementsAs canonical(collect(plan, columnar = false))
    copies(rows, (None, Some(4), None)) shouldBe 2
    copies(rows, (None, Some(5), None)) shouldBe 1
    copies(rows, (None, None, Some(8))) shouldBe 2
    copies(rows, (Some(0), Some(10), None)) shouldBe 1
    copies(rows, (Some(4), None, Some(20))) shouldBe 1
    val spilled = withSpill(budget) { dir =>
      val collected = canonical(collectCurrent(plan))
      SortMergeOuterFixture.assertSpill(dir, 2L, 0L)
      collected
    }
    spilled should contain theSameElementsAs rows
  }

  it should "emit every row of the other side when one side is empty" in {
    val noRows = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 4).plan
    val left = source(Seq(spreadKeys(100, 7)))
    val right = source(Seq(spreadKeys(500, 9)))
    val budget = SortMergeRuns.retainedBytes(1)
    SortMergeRuns.retainedBytes(3) should be > budget
    val emptyLeft =
      TypedJoin.fullOuter(noRows, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    val emptyRight =
      TypedJoin.fullOuter(left, noRows, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    val both =
      TypedJoin.fullOuter(noRows, noRows, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))

    EngineConfig.set(runningConf)
    val keptRight = canonical(collect(emptyLeft, columnar = true))
    keptRight should contain theSameElementsAs canonical(collect(emptyLeft, columnar = false))
    keptRight.count(_._1.isEmpty) shouldBe 1
    keptRight.forall(_._2.isEmpty) shouldBe true
    val keptLeft = canonical(collect(emptyRight, columnar = true))
    keptLeft should contain theSameElementsAs canonical(collect(emptyRight, columnar = false))
    keptLeft.count(_._1.isEmpty) shouldBe 1
    keptLeft.forall(_._3.isEmpty) shouldBe true
    canonical(collect(both, columnar = true)).isEmpty shouldBe true

    val spilledRight = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(emptyLeft))
      assertOuterBits(emptyLeft, AbsentSide.Both, rows)
      /* 40/16 covers two executions (collectCurrent and assertOuterBits's interpret). 20/8 and 2/0
       * are single executions. */
      SortMergeOuterFixture.assertSpill(dir, 40L, 16L)
      rows
    }
    spilledRight should contain theSameElementsAs keptRight

    val spilledLeft = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(emptyRight))
      assertOuterBits(emptyRight, AbsentSide.Both, rows)
      /* 40/16 covers two executions (collectCurrent and assertOuterBits's interpret). 20/8 and 2/0
       * are single executions. */
      SortMergeOuterFixture.assertSpill(dir, 40L, 16L)
      rows
    }
    spilledLeft should contain theSameElementsAs keptLeft

    val spilledBoth = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(both))
      SortMergeRuns.filesWrittenForTest shouldBe 0L
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      assertOuterBits(both, AbsentSide.Both, Seq.empty)
      rows
    }
    spilledBoth.isEmpty shouldBe true
  }

  it should "keep a null value columnar and match the row path" in {
    // Key 1 matches with a null left value. Key 2 matches with a null right value.
    // Key 3 and key 4 have no partner.
    /* A present pair comes first, so the source still witnesses int pairs. The null value is
     * later. */
    val left = source(Seq(Seq(2 -> 20, pair(Some(1), None), 3 -> 30)))
    val right = source(Seq(Seq(1 -> 100, pair(Some(2), None), 4 -> 40)))
    val plan = TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(
      "SortMergeFullOuter(Exchange(Scan), Exchange(Scan))",
    )
    TypedActs.tryRun(plan).isDefined shouldBe true
    agree(collect(plan, columnar = true), collect(plan, columnar = false))
    val probe = com.ewoodbury.scarlet.columnar.NullableCodec.nullableIntPairs(
      Seq((Some(1), None), (Some(2), Some(20)), (Some(3), Some(30))),
    )
    val build = com.ewoodbury.scarlet.columnar.NullableCodec.nullableIntPairs(
      Seq((Some(1), Some(100)), (Some(2), None), (Some(4), Some(40))),
    )
    val joined = ColumnPipeline.sortMergeFullOuterJoin(
      Vector(probe),
      Vector(build),
      numPartitions = 1,
      parallelism = 1,
      batchSize = 8,
    )
    joined.flatMap(validityRows) should contain theSameElementsAs Seq(
      ValidityRow(
        Some(1),
        leftValid = false,
        rightValid = true,
        leftAbsent = false,
        rightAbsent = false,
      ),
      ValidityRow(
        Some(2),
        leftValid = true,
        rightValid = false,
        leftAbsent = false,
        rightAbsent = false,
      ),
      ValidityRow(
        Some(3),
        leftValid = true,
        rightValid = false,
        leftAbsent = false,
        rightAbsent = true,
      ),
      ValidityRow(
        Some(4),
        leftValid = false,
        rightValid = true,
        leftAbsent = true,
        rightAbsent = false,
      ),
    )
    SortMerge.fullOuter(probe, build).length shouldBe 4
  }

  "left and right outer joins" should "keep the batch and visit counts from before full outer" in {
    val left = source(
      Seq(Seq(1 -> 10, 2 -> 20), Seq(3 -> 30), Seq(4 -> 40), Seq(6 -> 60)),
    )
    val right = source(
      Seq(Seq(1 -> 100), Seq(2 -> 200, 5 -> 50), Seq.empty[(Int, Int)], Seq(4 -> 400)),
    )
    val plans = Seq(
      "left-broadcast" -> TypedJoin
        .leftOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast))),
      "left-shuffle" -> TypedJoin
        .leftOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash))),
      "left-absent" -> TypedJoin.leftOuter(left, right, TypedJoin.hint(None)),
      "right-broadcast" -> TypedJoin
        .rightOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast))),
      "right-shuffle" -> TypedJoin
        .rightOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash))),
      "right-absent" -> TypedJoin.rightOuter(left, right, TypedJoin.hint(None)),
    )
    // Shuffle variants publish 8 exchange parts, one morsel visit each; broadcast does not
    // publish through the exchange.
    val expected = Map(
      "left-broadcast" -> ((12L, 4L)),
      "left-shuffle" -> ((51L, 20L)),
      "left-absent" -> ((51L, 20L)),
      "right-broadcast" -> ((16L, 4L)),
      "right-shuffle" -> ((55L, 20L)),
      "right-absent" -> ((55L, 20L)),
    )
    plans.foreach { case (label, plan) =>
      withClue(s"$label: ") {
        val sink = new CountingSink
        ColumnMetrics.withSink(sink) {
          EngineConfig.set(runningConf)
          ScarletRuntime.get.shuffle.clear()
          val _ = DatasetPlans(plan).collect()
        }
        val (batches, visits) = expected(label)
        sink.batchCount shouldBe batches
        sink.visitCount shouldBe visits
      }
    }
  }

  /** How many times `row` occurs. Avoids `==`, which WartRemover rejects. */
  private def copies(
      rows: Seq[(Option[Int], Option[Int], Option[Int])],
      row: (Option[Int], Option[Int], Option[Int]),
  ): Int =
    rows.count { case (key, left, right) =>
      sameCell(key, row._1) && sameCell(left, row._2) && sameCell(right, row._3)
    }

  private def sameCell(left: Option[Int], right: Option[Int]): Boolean =
    (left, right) match
      case (Some(leftValue), Some(rightValue)) => Ordering[Int].equiv(leftValue, rightValue)
      case (None, None) => true
      case _ => false

  /**
   * Both value columns decode as `Option`. A clear key bit stays null. This is the only place the
   * suite builds that null key.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Product",
    ),
  )
  private def assertBothOptional(parts: Vector[ColumnBatch]): org.scalatest.Assertion =
    val decoded = parts.flatMap(batch => BatchCodec.decodeOuter(batch, AbsentSide.Both))
    val missingKey: Any = null
    decoded should contain theSameElementsAs Seq(
      (1, (Some(10), Some(100))),
      (2, (Some(11), None)),
      (missingKey, (Some(7), None)),
      (4, (None, Some(40))),
      (missingKey, (None, Some(99))),
    )
    decoded.headOption.getOrElse(fail("missing decoded row")) match
      case (_, (_: Option[?], _: Option[?])) => succeed
      case other => fail(s"full outer decode shape: $other")

  override protected def runningConf: EngineConfig =
    originalConf.copy(
      columnarExecution = true,
      defaultPartitions = 4,
      threadPoolSize = 4,
    )

  override protected def spillConf: EngineConfig = runningConf

  private def matchesRow(
      label: String,
      strategy: Option[Plan.JoinStrategy],
      leftParts: Seq[Seq[(Int, Int)]],
      rightParts: Seq[Seq[(Int, Int)]],
  ): Seq[(Option[Int], Option[Int], Option[Int])] =
    withClue(s"$label: ") {
      EngineConfig.set(runningConf)
      val plan =
        TypedJoin.fullOuter(source(leftParts), source(rightParts), TypedJoin.hint(strategy))
      val shape = strategy match
        case Some(Plan.JoinStrategy.Broadcast) => "BroadcastFullOuter(Scan, Scan)"
        case Some(Plan.JoinStrategy.ShuffleHash) | None =>
          "HashFullOuter(Exchange(Scan), Exchange(Scan))"
        case Some(Plan.JoinStrategy.SortMerge) =>
          "SortMergeFullOuter(Exchange(Scan), Exchange(Scan))"
      PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(shape)
      val columnar = canonical(collect(plan, columnar = true))
      columnar should contain theSameElementsAs canonical(collect(plan, columnar = false))
      columnar
    }

  private def published(plan: Plan[?]): (Vector[ColumnBatch], AbsentSide) =
    EngineConfig.set(runningConf)
    val op = PhysicalPlanner.lower(plan).getOrElse(fail("full outer did not lower"))
    RunColumns.interpret(op) match
      case Executor.Columns.Outer(parts, absent) => (parts, absent)
      case other => fail(s"expected an outer batch, got $other")

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def sameRows(actual: Seq[Any], expected: Seq[Any]): org.scalatest.Assertion =
    actual should contain theSameElementsAs expected

  private def assertFullShape(rows: Seq[(Option[Int], Option[Int], Option[Int])]): Unit =
    rows.count(row => row._1.isEmpty && row._2.contains(7) && row._3.isEmpty) shouldBe 1
    rows.count(row => row._1.isEmpty && row._2.isEmpty && row._3.contains(9)) shouldBe 1
    rows.filter(_._1.contains(8)) should contain theSameElementsAs Seq(
      (Some(8), Some(400), None),
    )
    rows.filter(_._1.contains(12)) should contain theSameElementsAs Seq(
      (Some(12), None, Some(700)),
    )
    rows.filter(_._1.contains(0)) should contain theSameElementsAs Seq(
      (Some(0), Some(100), Some(500)),
      (Some(0), Some(200), Some(500)),
    )
    rows.count(_._1.contains(1)) shouldBe 2
