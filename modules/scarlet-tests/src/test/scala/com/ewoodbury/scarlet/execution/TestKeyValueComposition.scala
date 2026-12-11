package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Typed `keys` and `values` on top of another typed plan.
 *
 * The picked project is one [[com.ewoodbury.scarlet.core.Rel.Project]] of
 * [[com.ewoodbury.scarlet.core.Rel.ElemScan]] with the child plan as its source, so these cases
 * check that the composition collects the same rows with columnar execution on and off. A keys
 * over a typed sort and a keys over a typed group are both here.
 */
/** A null string key is covered; the wart is intentional in this test. */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
class TestKeyValueComposition extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val saved = ScarletConf.get

  override def beforeEach(): Unit =
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(saved)
    ()

  private def pairs: DistCollection[(Int, Int)] =
    DistCollection.ofIntPairs(Array(3, 1, 2, 1), Array(30, 10, 20, 11), 2)

  private def other: DistCollection[(Int, Int)] =
    DistCollection.ofIntPairs(Array(1, 2, 9), Array(100, 200, 900), 2)

  private def bothOn[S, A](
      source: DistCollection[S],
  )(body: DistCollection[S] => DistCollection[A]): List[A] =
    ScarletConf.set(saved.copy(columnarExecution = true))
    val columnar = body(source).collect().toList
    ScarletConf.set(saved.copy(columnarExecution = false))
    val rows = body(source).collect().toList
    rows shouldBe columnar
    columnar

  private def bothWays[A](body: DistCollection[(Int, Int)] => DistCollection[A]): List[A] =
    bothOn(pairs)(body)

  "keys and values" should "collect on a plain pair source" in {
    bothWays(_.keys) shouldBe List(3, 1, 2, 1)
    bothWays(_.values) shouldBe List(30, 10, 20, 11)
  }

  it should "collect keys over a typed sort" in {
    bothWays(_.sortByIntKey.keys) shouldBe List(1, 1, 2, 3)
    // Key 1 repeats across partitions, so the values under that tie are not ordered.
    bothWays(_.sortByIntKey.values).sorted shouldBe List(10, 11, 20, 30)
  }

  it should "store one picked project over its child plan" in {
    pairs.keys.plan match
      case Plan.RelOp(Rel.Project(Rel.ElemScan(_), spec, Some(ColumnPick.Key)), Vector(source)) =>
        spec shouldBe empty
        source.isInstanceOf[Plan.Source[?]] shouldBe true
      case other => fail(s"expected a picked key project, found $other")
  }

  it should "keep a picked project unchanged under Optimize" in {
    val picked = Rel.Project(Rel.ElemScan(), Vector.empty, Some(ColumnPick.Key))
    Optimize.simplify(picked) shouldBe picked
    val withSpec = Rel.Project(Rel.ElemScan(), Vector(Expr.Col(0) -> "k"), Some(ColumnPick.Key))
    Optimize.simplify(withSpec) shouldBe withSpec
  }

  it should "collect keys over a typed group" in {
    bothWays(_.groupByKey.keys).sorted shouldBe List(1, 2, 3)
    bothWays(_.groupByKey.values.map(_.size)).sorted shouldBe List(1, 1, 2)
  }

  it should "agree on empty, distinct, set, and join compositions" in {
    val empty = DistCollection.ofIntPairs(Array.empty[Int], Array.empty[Int], 2)
    bothOn(empty)(_.keys) shouldBe List.empty[Int]
    bothOn(empty)(_.values) shouldBe List.empty[Int]
    bothWays(_.keys.distinct()).sorted shouldBe List(1, 2, 3)
    bothWays(_.values.distinct()).sorted shouldBe List(10, 11, 20, 30)
    bothOn(pairs)(data => data.keys.union(data.values)).sorted shouldBe
      List(1, 1, 2, 3, 10, 11, 20, 30)
    bothOn(pairs)(data => data.keys.intersect(other.keys)).sorted shouldBe List(1, 2)
    bothOn(pairs)(data => data.keys.except(other.keys)).sorted shouldBe List(3)
    bothOn(pairs)(data => data.join(other).keys).sorted shouldBe List(1, 1, 2)
    bothOn(pairs)(data => data.leftOuterJoin(other).keys).sorted shouldBe List(1, 1, 2, 3)
  }

  it should "agree on a string key with a null" in {
    val strings = DistCollection(Seq(("a", 1), (null: String, 2), ("a", 3), ("b", 4)), 2)
    bothOn(strings)(data => data.keys.map(key => Option(key).getOrElse("NULL"))).sorted shouldBe
      List("NULL", "a", "a", "b")
  }
