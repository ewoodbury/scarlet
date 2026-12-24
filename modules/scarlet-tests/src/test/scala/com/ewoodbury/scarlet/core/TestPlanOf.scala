package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.{ColumnCompare, ColumnLiteral, CompareOp, Plan, RelOf}

/** A wide plan is the Rel it stores. */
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

  private def roundTrip(plan: Plan[Row]): Unit =
    plan match
      case Plan.RelOp(rel, _) => RelOf.fromWide(plan) shouldBe Some(rel)
      case other => fail(s"expected Rel, found $other")

  private def source: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("n", Array(1, 0, 2))), 1)
