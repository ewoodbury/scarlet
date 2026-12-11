package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.ScarletConf
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Typed `keys` and `values` on top of another typed plan.
 *
 * The picked project is one [[com.ewoodbury.scarlet.core.Rel.Project]] of
 * [[com.ewoodbury.scarlet.core.Rel.ElemScan]] with the child plan as its source, so these cases
 * check that the composition collects the same rows with columnar execution on and off. A keys
 * over a typed sort and a keys over a typed group are both here.
 */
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

  private def bothWays[A](body: DistCollection[(Int, Int)] => DistCollection[A]): List[A] =
    ScarletConf.set(saved.copy(columnarExecution = true))
    val columnar = body(pairs).collect().toList
    ScarletConf.set(saved.copy(columnarExecution = false))
    val rows = body(pairs).collect().toList
    rows shouldBe columnar
    columnar

  "keys and values" should "collect on a plain pair source" in {
    bothWays(_.keys) shouldBe List(3, 1, 2, 1)
    bothWays(_.values) shouldBe List(30, 10, 20, 11)
  }

  it should "collect keys over a typed sort" in {
    bothWays(_.sortByIntKey.keys) shouldBe List(1, 1, 2, 3)
    bothWays(_.sortByIntKey.values) shouldBe List(10, 11, 20, 30)
  }

  it should "collect keys over a typed group" in {
    bothWays(_.groupByKey.keys).sorted shouldBe List(1, 2, 3)
    bothWays(_.groupByKey.values.map(_.size)).sorted shouldBe List(1, 1, 2)
  }
