package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection

/** A wide plan reads as Rel and rebuilds to that same Rel. */
class TestPlanOf extends AnyFlatSpec with Matchers:

  private val greater = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0))

  "a filter, project, and limit" should "round-trip" in {
    val planned =
      source.filterColumn(0, greater).projectColumns(Vector(0 -> "n")).limitColumns(1, 0)
    roundTrip(planned.plan)
  }

  "a join and a sort" should "round-trip" in {
    val planned = source.joinColumns(source, 0, 0).sortColumn(0, descending = false)
    roundTrip(planned.plan)
  }

  "a group" should "round-trip" in {
    roundTrip(source.groupColumns(0, 1).plan)
  }

  "a left join" should "round-trip" in {
    roundTrip(source.leftJoinColumns(source, 0, 0).plan)
  }

  private def roundTrip(plan: Plan[WideRow]): Unit =
    val rel = RelOf.fromWide(plan).getOrElse(fail("did not read"))
    val rebuilt = PlanOf.fromRel(rel, PlanOf.sources(plan))
    RelOf.fromWide(rebuilt) shouldBe Some(rel)

  private def source: DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.ints("n", Array(1, 0, 2))), 1)
