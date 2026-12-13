package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*

/**
 * [[ColumnUse.ordinals]] reads scan demand from the physical tree alone.
 *
 * The sets are the encode pins. `keys` of `groupByKey` lowers through the count witness and still
 * encodes the key column only. `keys` of `countByKey` encodes both columns.
 */
class TestColumnUseOp extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get

  private val intPairs: Plan[(Int, Int)] = Plan.Source(
    Seq(Partition(Seq((1, 10), (2, 20)))),
    Plan.SourceDescriptor.Pairs,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ScarletConf.set(originalConf.copy(columnarExecution = true))

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    ()

  private def demand(plan: Plan[_]): (String, Set[Int]) =
    val op = ColumnarPlanner.lower(plan).getOrElse(fail(s"stayed on rows: $plan"))
    (op.shape, ColumnUse.ordinals(op))

  "keys of groupByKey" should "encode the key column only" in {
    demand(TypedKeyValue.keys(TypedAggregate.group(intPairs))) shouldBe
      ("Key(CountByKey(Exchange(Scan)))", Set(0))
  }

  "keys of countByKey" should "encode both columns" in {
    demand(TypedKeyValue.keys(TypedAggregate.count(intPairs)))._2 shouldBe Set(0, 1)
  }

  "groupByKey, reduceByKey and a join" should "encode both columns" in {
    demand(TypedAggregate.group(intPairs))._2 shouldBe Set(0, 1)
    demand(TypedAggregate.reduce(intPairs, (left: Int, right: Int) => left + right))._2 shouldBe
      Set(0, 1)
    demand(TypedJoin.inner(intPairs, intPairs, TypedJoin.hint(None)))._2 shouldBe Set(0, 1)
  }

  "keys and values of a scan" should "encode one column" in {
    demand(TypedKeyValue.keys(intPairs))._2 shouldBe Set(0)
    demand(TypedKeyValue.values(intPairs))._2 shouldBe Set(1)
  }
