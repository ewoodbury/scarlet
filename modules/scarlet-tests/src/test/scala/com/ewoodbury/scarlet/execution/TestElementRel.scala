package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Expr, Partition, Plan, Rel, Schema}

/**
 * An element chain in [[Rel]] lowers as the chain it names, and agrees with the plan it replaces.
 */
class TestElementRel extends AnyFlatSpec with Matchers:

  private val ints: Plan[Int] =
    Plan.Source(Seq(Partition(Seq(1, 2, 3, 4))), Plan.SourceDescriptor.Ints)

  private val wide: Plan[com.ewoodbury.scarlet.core.Row] =
    Plan.Source(Seq(Partition(Seq.empty)), Plan.SourceDescriptor.Columns)

  private val even: Int => Boolean = (value: Int) => value % 2 == 0

  private val plusOne: Int => Int = (value: Int) => value + 1

  private def opaque(fn: AnyRef): (Expr, String) =
    (Expr.Opaque(fn, Vector(Expr.Col(0)), ColumnKind.Int32, "Int => Int"), "v")

  private def physical(rel: Rel, source: Plan[?] = ints): Option[PhysicalOp] =
    val (op, rest) = PhysicalPlanner.physical(rel, Vector(source))
    rest shouldBe empty
    op

  private def run(rel: Rel): Seq[Int] =
    val op = physical(rel).getOrElse(fail("no element chain"))
    RunAction
      .runLowered[Int](Plan.RelOp(rel, Vector(ints)), op, QueryContext.compatibility)
      .getOrElse(fail("the element chain was not lowered"))
      .flatMap(_.data.iterator)

  private def planRun(logical: Plan[Int], built: Plan[Int]): Seq[Int] =
    RunAction
      .runLowered[Int](logical, PhysicalPlanner.lower(built).get, QueryContext.compatibility)
      .getOrElse(fail("the plan was not lowered"))
      .flatMap(_.data.iterator)

  "an element scan" should "lower to the element kind of its source" in {
    physical(Rel.ElemScan()).map(_.kind) shouldBe Some(PhysicalOp.Kind.Ints)
  }

  "a closure filter" should "agree with the plan filter it replaces" in {
    val rel = Rel.FilterOpaque(Rel.ElemScan(), even)
    val built = Plan.FilterOp(ints, even)
    val got = run(rel)
    got shouldBe planRun(built, built)
    got shouldBe Seq(2, 4)
  }

  "a closure project" should "agree with the plan map it replaces" in {
    val rel = Rel.Project(Rel.ElemScan(), Vector(opaque(plusOne)))
    val got = run(rel)
    got shouldBe planRun(ints, Plan.MapOp(ints, plusOne))
    got shouldBe Seq(2, 3, 4, 5)
  }

  "a filter under a project" should "run as one element chain" in {
    val rel = Rel.Project(Rel.FilterOpaque(Rel.ElemScan(), even), Vector(opaque(plusOne)))
    run(rel) shouldBe Seq(3, 5)
  }

  "a wide scan" should "not read an element source" in {
    physical(Rel.Scan(Schema.empty)).isEmpty shouldBe true
  }

  "an element scan" should "not read a wide source" in {
    physical(Rel.ElemScan(), wide).isEmpty shouldBe true
  }

  "an element project" should "refuse a spec that is not the element itself" in {
    val spec =
      Vector((Expr.Opaque(plusOne, Vector(Expr.Col(1)), ColumnKind.Int32, "Int => Int"), "v"))
    physical(Rel.Project(Rel.ElemScan(), spec)).isEmpty shouldBe true
  }
