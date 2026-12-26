package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Dataset, TestDatasetSupport}
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

class TestJoins extends AnyFlatSpec with Matchers {

  private val toDataset: [T] => (seq: Seq[T]) => Dataset[T] =
    [T] => (seq: Seq[T]) => DatasetPlans(Plan.Source(Seq(Partition(seq))))

  it should "read the explicit left/right join inputs, not unrelated prior shuffles" in {
    // This test is for a specific bug where joins were using recent shuffles as inputs,
    // rather than the explicit left/right inputs.

    // Arrange
    ScarletRuntime.get.shuffle.clear()

    val left = toDataset(Seq("a" -> 1))
    val right = toDataset(Seq("a" -> 2))

    // Create an unrelated branch that performs a shuffle before the join executes
    val unrelatedShuffled: Dataset[(String, (Int, Int))] =
      toDataset(Seq("u" -> 999)).groupByKey
        .map { case (k, vs) => (k, (vs.headOption.getOrElse(0), -1)) }

    // Build a plan where the unrelated branch is on the left of a union, so its shuffle stages
    // are constructed and (by current build order) scheduled prior to the join stage.
    val combined: Dataset[(String, (Int, Int))] =
      unrelatedShuffled.union(left.join(right))

    // Act
    val allResults = combined.collect().toSeq

    // Assert: The join result for key "a" should be present. With the current heuristic that
    // scans prior shuffles, the join may incorrectly read the unrelated shuffle as one side and
    // thus drop the "a" result, making this assertion fail.
    val joinOnly = allResults.filter(_._1 === "a")
    joinOnly shouldBe Seq("a" -> (1, 2))
  }

  it should "perform inner join as cartesian product for matching keys" in {
    // Arrange
    ScarletRuntime.get.shuffle.clear()

    val left = toDataset(Seq("a" -> 1, "a" -> 3, "b" -> 7))
    val right = toDataset(Seq("a" -> 2, "a" -> 4, "c" -> 9))

    // Act
    val results = left.join(right).collect().toSeq

    // Assert
    val expectedForA = Seq(
      "a" -> (1, 2),
      "a" -> (1, 4),
      "a" -> (3, 2),
      "a" -> (3, 4),
    )

    val forA = results.filter(_._1 === "a")
    forA should contain theSameElementsAs expectedForA

    // Only keys present in both sides should appear (inner join semantics)
    results.map(_._1).toSet shouldBe Set("a")
  }

  it should "handle multi-key joins with cartesian product per key" in {
    // Arrange
    ScarletRuntime.get.shuffle.clear()

    val left = toDataset(Seq("a" -> 1, "a" -> 3, "b" -> 5))
    val right = toDataset(Seq("a" -> 2, "a" -> 4, "b" -> 6, "b" -> 7))

    // Act
    val results = left.join(right).collect().toSeq

    // Assert per key
    val expectedA = Seq(
      "a" -> (1, 2),
      "a" -> (1, 4),
      "a" -> (3, 2),
      "a" -> (3, 4),
    )
    val expectedB = Seq(
      "b" -> (5, 6),
      "b" -> (5, 7),
    )

    val forA = results.filter(_._1 === "a")
    val forB = results.filter(_._1 === "b")

    forA should contain theSameElementsAs expectedA
    forB should contain theSameElementsAs expectedB

    // Only keys present in both sides should appear
    results.map(_._1).toSet shouldBe Set("a", "b")
  }

  it should "return empty results when either side is empty" in {
    // Arrange
    ScarletRuntime.get.shuffle.clear()

    val nonEmpty = toDataset(Seq("x" -> 1, "y" -> 2))
    val emptyDC = toDataset(Seq.empty[(String, Int)])

    // Act + Assert
    nonEmpty.join(emptyDC).collect().toSeq shouldBe empty
    emptyDC.join(nonEmpty).collect().toSeq shouldBe empty
  }

  it should "drop a null key before grouping" in {
    val rows = Seq(nullKey(1), "a" -> 2, nullKey(4), "a" -> 5)
    val onlyNull = Seq(nullKey(1), nullKey(2))

    ScarletRuntime.get.shuffle.clear()
    val grouped = toDataset(rows).groupByKey.collect().toSeq
    grouped.map(_._1) should contain theSameElementsAs Seq("a")
    grouped.flatMap(_._2) should contain theSameElementsAs Seq(2, 5)
    toDataset(onlyNull).groupByKey.collect() shouldBe empty

    ScarletRuntime.get.shuffle.clear()
    val reduced = toDataset(rows).reduceByKey[String, Int](_ + _).collect().toSeq
    reduced should contain theSameElementsAs Seq("a" -> 7)
    toDataset(onlyNull).reduceByKey[String, Int](_ + _).collect() shouldBe empty

    ScarletRuntime.get.shuffle.clear()
    val bypassed = toDataset(rows)
      .partitionBy[String, Int](EngineConfig.get.defaultPartitions)
      .groupByKey
      .collect()
      .toSeq
    bypassed.map(_._1) should contain theSameElementsAs Seq("a")
    bypassed.flatMap(_._2) should contain theSameElementsAs Seq(2, 5)

    ScarletRuntime.get.shuffle.clear()
    val cogrouped = TestDatasetSupport
      .cogroup(
        toDataset(Seq(nullKey(1), "a" -> 2)),
        toDataset(Seq(nullKey(9), "b" -> 3, "a" -> 4)),
      )
      .collect()
      .toSeq
    cogrouped.map(_._1) should contain theSameElementsAs Seq("a", "b")
    val byKey = cogrouped.map { case (key, (left, right)) =>
      key -> (left.toSeq, right.toSeq)
    }.toMap
    byKey("a") shouldBe (Seq(2), Seq(4))
    byKey("b") shouldBe (Seq.empty[Int], Seq(3))
  }

  it should "drop null keys from every inner join strategy" in {
    val cases = Seq(
      (
        "null key on the left",
        Seq(nullKey(1), "a" -> 2),
        Seq("a" -> 3, "b" -> 8),
        Seq("a" -> (2, 3)),
      ),
      (
        "null key on the right",
        Seq("a" -> 2, "b" -> 1),
        Seq(nullKey(9), "a" -> 3),
        Seq("a" -> (2, 3)),
      ),
      (
        "null keys on both sides",
        Seq(nullKey(1), "a" -> 2, nullKey(4)),
        Seq(nullKey(9), nullKey(8), "a" -> 3),
        Seq("a" -> (2, 3)),
      ),
      (
        "only null keys",
        Seq(nullKey(1), nullKey(4)),
        Seq(nullKey(9)),
        Seq.empty[(String, (Int, Int))],
      ),
    )
    val strategies: Seq[
      (
          String,
          (Dataset[(String, Int)], Dataset[(String, Int)]) => Dataset[
            (String, (Int, Int)),
          ],
      ),
    ] = Seq(
      ("join", (left, right) => left.join(right)),
      ("shuffle-hash", (left, right) => left.shuffleHashJoin(right)),
      ("broadcast", (left, right) => left.broadcastJoin(right)),
      ("sort-merge", (left, right) => left.sortMergeJoin(right)),
    )

    strategies.foreach { case (strategy, join) =>
      cases.foreach { case (name, leftRows, rightRows, expected) =>
        ScarletRuntime.get.shuffle.clear()
        val actual = join(toDataset(leftRows), toDataset(rightRows)).collect().toSeq
        withClue(s"$strategy / $name") {
          actual should contain theSameElementsAs expected
        }
      }
    }
  }

  it should "match a scalar left, right, or full outer join reference" in {
    val cases: Seq[(String, Seq[(String, Int)], Seq[(String, Int)])] = Seq(
      (
        "matches and unmatched rows",
        Seq("a" -> 1, "b" -> 7, "a" -> 3),
        Seq("a" -> 2, "a" -> 4, "c" -> 9),
      ),
      (
        "duplicate keys",
        Seq("a" -> 1, "a" -> 3, "b" -> 5),
        Seq("a" -> 2, "a" -> 4, "b" -> 6, "b" -> 7),
      ),
      (
        "null key on the left",
        Seq(nullKey(1), "a" -> 2, nullKey(4)),
        Seq("a" -> 3, "b" -> 8),
      ),
      (
        "null key on the right",
        Seq("a" -> 1, "b" -> 2),
        Seq(nullKey(9), "a" -> 3),
      ),
      (
        "null keys on both sides",
        Seq(nullKey(1), "a" -> 2, nullKey(4)),
        Seq(nullKey(9), nullKey(8), "a" -> 3),
      ),
      (
        "empty right side",
        Seq("x" -> 1, "y" -> 2, "x" -> 1),
        Seq.empty[(String, Int)],
      ),
      (
        "empty left side",
        Seq.empty[(String, Int)],
        Seq("x" -> 1, "y" -> 2),
      ),
      (
        "both sides empty",
        Seq.empty[(String, Int)],
        Seq.empty[(String, Int)],
      ),
    )

    cases.foreach { case (name, leftRows, rightRows) =>
      val left = toDataset(leftRows)
      val right = toDataset(rightRows)
      withClue(s"left / $name") {
        ScarletRuntime.get.shuffle.clear()
        left
          .leftOuterJoin(right)
          .collect()
          .toSeq should contain theSameElementsAs referenceLeftOuter(
          leftRows,
          rightRows,
        )
      }
      withClue(s"right / $name") {
        ScarletRuntime.get.shuffle.clear()
        left
          .rightOuterJoin(right)
          .collect()
          .toSeq should contain theSameElementsAs referenceRightOuter(
          leftRows,
          rightRows,
        )
      }
      withClue(s"full / $name") {
        ScarletRuntime.get.shuffle.clear()
        left
          .fullOuterJoin(right)
          .collect()
          .toSeq should contain theSameElementsAs referenceFullOuter(
          leftRows,
          rightRows,
        )
      }
    }
  }

  it should "plan a wide left, right, or full outer join of string pairs" in {
    val cases = Seq(
      (
        "left",
        Seq("a" -> 1),
        Seq("a" -> 2, "b" -> 3),
        (l: Dataset[(String, Int)], r: Dataset[(String, Int)]) =>
          (l.leftOuterJoin(r).plan: Plan[?]),
        "StringHashLeftOuter(Exchange(Scan), Exchange(Scan))",
        WideOpKind.LeftOuterJoin,
      ),
      (
        "right",
        Seq("a" -> 1, "b" -> 4),
        Seq("a" -> 2),
        (l: Dataset[(String, Int)], r: Dataset[(String, Int)]) =>
          (l.rightOuterJoin(r).plan: Plan[?]),
        "StringHashRightOuter(Exchange(Scan), Exchange(Scan))",
        WideOpKind.RightOuterJoin,
      ),
      (
        "full",
        Seq("a" -> 1, "c" -> 4),
        Seq("a" -> 2, "b" -> 3),
        (l: Dataset[(String, Int)], r: Dataset[(String, Int)]) =>
          (l.fullOuterJoin(r).plan: Plan[?]),
        "StringHashFullOuter(Exchange(Scan), Exchange(Scan))",
        WideOpKind.FullOuterJoin,
      ),
    )

    cases.foreach { case (name, leftRows, rightRows, join, shape, kind) =>
      ScarletRuntime.get.shuffle.clear()
      val plan = join(toDataset(leftRows), toDataset(rightRows))
      withClue(name) {
        strategyHint(plan).shouldBeEmpty
        outerKinds(plan) shouldBe Set(kind)
        val saved = EngineConfig.get
        try {
          EngineConfig.set(saved.copy(columnarExecution = true))
          PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(shape)
        } finally EngineConfig.set(saved)
      }
    }
  }

  it should "keep null keys unmatched when an outer strategy hint is set" in {
    val leftRows = Seq(nullKey(1), "a" -> 2, nullKey(4))
    val rightRows = Seq(nullKey(9), nullKey(8), "a" -> 3)
    val hints = Seq(
      None,
      Some(Plan.JoinStrategy.Broadcast),
      Some(Plan.JoinStrategy.SortMerge),
      Some(Plan.JoinStrategy.ShuffleHash),
    )
    @SuppressWarnings(Array("org.wartremover.warts.Any"))
    val sides = Seq(
      (
        "left",
        (l: Plan[(String, Int)], r: Plan[(String, Int)], hint: Option[Plan.JoinStrategy]) =>
          TypedJoin.leftOuter(l, r, TypedJoin.hint(hint)),
        WideOpKind.LeftOuterJoin,
        Seq[Any](leftNull(1), "a" -> (2, Some(3)), leftNull(4)),
      ),
      (
        "right",
        (l: Plan[(String, Int)], r: Plan[(String, Int)], hint: Option[Plan.JoinStrategy]) =>
          TypedJoin.rightOuter(l, r, TypedJoin.hint(hint)),
        WideOpKind.RightOuterJoin,
        Seq[Any](rightNull(9), rightNull(8), "a" -> (Some(2), 3)),
      ),
      (
        "full",
        (l: Plan[(String, Int)], r: Plan[(String, Int)], hint: Option[Plan.JoinStrategy]) =>
          TypedJoin.fullOuter(l, r, TypedJoin.hint(hint)),
        WideOpKind.FullOuterJoin,
        Seq[Any](
          fullNullLeft(1),
          "a" -> (Some(2), Some(3)),
          fullNullLeft(4),
          fullNullRight(9),
          fullNullRight(8),
        ),
      ),
    )

    sides.foreach { case (name, ctor, kind, expected) =>
      hints.foreach { hint =>
        ScarletRuntime.get.shuffle.clear()
        val plan = ctor(
          Plan.Source(Seq(Partition(leftRows))),
          Plan.Source(Seq(Partition(rightRows))),
          hint,
        )
        withClue(s"$name / $hint") {
          outerKinds(plan) shouldBe Set(kind)
          DatasetPlans(plan).collect().toSeq should contain theSameElementsAs expected
        }
      }
    }
  }

  private def strategyHint(plan: Plan[?]): Option[Plan.JoinStrategy] = plan match {
    case Plan.RelOp(Rel.Join(_, _, _, _, _, _, place, hint), _, _)
        if place == JoinPlace.Left || place == JoinPlace.Right || place == JoinPlace.Full =>
      TypedJoin.strategy(hint)
    case _ => fail(s"Expected an outer join op, got $plan")
  }

  private def outerKinds(plan: Plan[?]): Set[WideOpKind] =
    StageBuilder
      .buildStageGraph(plan)
      .stages
      .values
      .flatMap(_.wideOp)
      .collect {
        case op: LeftOuterJoinWideOp => op.meta.kind
        case op: RightOuterJoinWideOp => op.meta.kind
        case op: FullOuterJoinWideOp => op.meta.kind
      }
      .toSet

  it should "join two typed int sorts" in {
    val left = DatasetPlans.ofIntPairs(Array(2, 1), Array(20, 10), 2).sortByIntKey
    val right = DatasetPlans.ofIntPairs(Array(1, 3), Array(11, 30), 2).sortByIntKey
    val joined = left.join(right)
    joined.plan match
      case Plan.RelOp(
            Rel.Join(_, _, _, _, _, _, JoinPlace.Inner, _),
            Vector(
              Plan.RelOp(Rel.Sort(_, _, Some(SortKind.IntKey)), _, _),
              Plan.RelOp(Rel.Sort(_, _, Some(SortKind.IntKey)), _, _),
            ),
            _,
          ) =>
        ()
      case other => fail(s"expected a join over two typed sorts, got $other")
    joined.collect().toVector.sortBy(_._1) shouldBe Vector((1, (10, 11)))
  }

  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private def nullKey(value: Int): (String, Int) = (null: String) -> value

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def leftNull(value: Int): (String, (Int, Option[Int])) =
    ((null: String), (value, None))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def rightNull(value: Int): (String, (Option[Int], Int)) =
    ((null: String), (None, value))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def fullNullLeft(value: Int): (String, (Option[Int], Option[Int])) =
    ((null: String), (Some(value), None))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def fullNullRight(value: Int): (String, (Option[Int], Option[Int])) =
    ((null: String), (None, Some(value)))

  /**
   * Scalar left outer join. A null key does not match, and each unmatched left row is kept once.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private def referenceLeftOuter(
      left: Seq[(String, Int)],
      right: Seq[(String, Int)],
  ): Seq[(String, (Int, Option[Int]))] =
    left.flatMap { case (key, leftValue) =>
      val matches =
        if (key == null) Seq.empty[Int]
        else right.collect { case (rightKey, rightValue) if rightKey == key => rightValue }
      if (matches.isEmpty) Seq((key, (leftValue, None)))
      else matches.map(rightValue => (key, (leftValue, Some(rightValue))))
    }

  /**
   * Scalar right outer join. A null key does not match, and each unmatched right row is kept once.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private def referenceRightOuter(
      left: Seq[(String, Int)],
      right: Seq[(String, Int)],
  ): Seq[(String, (Option[Int], Int))] =
    right.flatMap { case (key, rightValue) =>
      val matches =
        if (key == null) Seq.empty[Int]
        else left.collect { case (leftKey, leftValue) if leftKey == key => leftValue }
      if (matches.isEmpty) Seq((key, (None, rightValue)))
      else matches.map(leftValue => (key, (Some(leftValue), rightValue)))
    }

  /**
   * Scalar full outer join. A null key does not match. Each unmatched row from either side is kept
   * once, including a null key, and a key on both sides emits the full cartesian product.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private def referenceFullOuter(
      left: Seq[(String, Int)],
      right: Seq[(String, Int)],
  ): Seq[(String, (Option[Int], Option[Int]))] = {
    val leftNonNull = left.filter { case (key, _) => key != null }
    val rightNonNull = right.filter { case (key, _) => key != null }
    val matched = for {
      (leftKey, leftValue) <- leftNonNull
      (rightKey, rightValue) <- rightNonNull
      if leftKey == rightKey
    } yield (leftKey, (Some(leftValue), Some(rightValue)))
    val leftUnmatched = left.collect {
      case (key, value) if key == null || !rightNonNull.exists(_._1 == key) =>
        (key, (Some(value), None))
    }
    val rightUnmatched = right.collect {
      case (key, value) if key == null || !leftNonNull.exists(_._1 == key) =>
        (key, (None, Some(value)))
    }
    matched ++ leftUnmatched ++ rightUnmatched
  }
}
