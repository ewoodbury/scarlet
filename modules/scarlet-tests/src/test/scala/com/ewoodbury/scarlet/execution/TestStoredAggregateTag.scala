package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.AggKind
import com.ewoodbury.scarlet.execution.schema.KernelChoice

/**
 * The stored tag is the ledger label.
 *
 * A hash aggregate whose child schema is `[Int32, Int64]` and whose stored tag is
 * [[PhysicalOp.HashAggregateTag.IntHash]] describes as [[KernelChoice.IntHashAggregate]].
 * [[KindTable.isIntLongAggregate]] stays true. Naming the aggregate from that schema test would
 * report [[KernelChoice.IntLongProjectSum]]. [[PhysicalOp.shape]] ignores the tag.
 */
class TestStoredAggregateTag extends AnyFlatSpec with Matchers:

  private val add: (Int, Int) => Int = _ + _

  private def intLongChild: PhysicalOp =
    PhysicalOp.Exchange(
      PhysicalOp.Project(PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty), (row: Int) => row),
    )

  "a stored IntHash tag" should "describe as IntHashAggregate on an int-long child" in {
    val aggregate =
      PhysicalOp.Agg(
        intLongChild,
        AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntHash),
        AggKind.ReduceByKey(add),
      )
    KindTable.isIntLongAggregate(aggregate) shouldBe true
    PlanInfo.tag(aggregate) shouldBe KernelChoice.IntHashAggregate
    aggregate.shape shouldBe "HashAggregate(Exchange(Project(Scan)))"
    KindTable.countArm(aggregate) shouldBe KindTable.CountArm.IntLong
  }

  "a stored IntLongSum tag" should "describe as IntLongProjectSum on the same child" in {
    val aggregate =
      PhysicalOp.Agg(
        intLongChild,
        AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntLongSum),
        AggKind.ReduceByKey(add),
      )
    KindTable.isIntLongAggregate(aggregate) shouldBe true
    PlanInfo.tag(aggregate) shouldBe KernelChoice.IntLongProjectSum
    aggregate.shape shouldBe "HashAggregate(Exchange(Project(Scan)))"
  }
