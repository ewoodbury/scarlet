package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{ColumnKind, Expr, Partition, Plan, Rel, Schema}

/**
 * An element chain carried in [[Rel]] lowers as the element chain it names.
 *
 * [[Rel.ElemScan]] states the kind, so a source that has no schema can still enter the stage.
 * [[Rel.FilterOpaque]] is a closure, not a column compare, and [[Rel.Project]] with one
 * [[Expr.Opaque]] over [[Expr.Col]] `0` is one element step over the element itself. Every arm
 * here agrees with the plan path it replaces: `Plan.FilterOp`, `Plan.MapOp`, and the two stacked.
 *
 * A wide [[Rel.Scan]] never reads an element source, and an element scan never reads a wide one.
 * The two nodes are separate for exactly that reason: an empty schema cannot say which is meant.
 */
class TestElementRel extends AnyFlatSpec with Matchers:

  private val ints: Plan[Int] = Plan.Source(
    Seq(Partition(Seq(1, 2, 3, 4))),
    Plan.SourceDescriptor.Ints,
  )

  private val wide: Plan[com.ewoodbury.scarlet.core.WideRow] =
    Plan.Source(Seq(Partition(Seq.empty)), Plan.SourceDescriptor.Columns)

  private val even: Int => Boolean = (value: Int) => value % 2 == 0

  private val plusOne: Int => Int = (value: Int) => value + 1

  private def opaque(fn: AnyRef, name: String): (Expr, String) =
    (Expr.Opaque(fn, Vector(Expr.Col(0)), ColumnKind.Int32, "Int => Int"), name)

  private def lowered(rel: Rel): Option[PhysicalOp] =
    val (op, rest) = RelStage.physical(rel, Vector(ints))
    rest shouldBe empty
    op

  private def values(rel: Rel, op: PhysicalOp): Seq[Int] =
    ColumnarPlanner
      .runLowered[Int](Plan.RelOp(rel, Vector(ints)), op, QueryContext.compatibility)
      .getOrElse(fail("the element chain was not lowered"))
      .flatMap(_.data.iterator)

  "an element scan" should "lower to the element kind of its source" in {
    val op = lowered(Rel.ElemScan())
    op.map(_.kind) shouldBe Some(PhysicalOp.Kind.Ints)
  }

  "a closure filter" should "agree with the plan filter it replaces" in {
    val rel = Rel.FilterOpaque(Rel.ElemScan(), even)
    val viaRel = values(rel, lowered(rel).getOrElse(fail("no element filter")))
    val viaPlan = ColumnarPlanner
      .runLowered[Int](
        Plan.FilterOp(ints, even),
        ColumnarPlanner.lower(Plan.FilterOp(ints, even)).get,
        QueryContext.compatibility,
      )
      .getOrElse(fail("the plan filter was not lowered"))
      .flatMap(_.data.iterator)
    viaRel shouldBe viaPlan
    viaRel shouldBe Seq(2, 4)
  }

  "a closure project" should "agree with the plan map it replaces" in {
    val rel = Rel.Project(Rel.ElemScan(), Vector(opaque(plusOne, "v")))
    val viaRel = values(rel, lowered(rel).getOrElse(fail("no element project")))
    val viaPlan = ColumnarPlanner
      .runLowered[Int](
        ints,
        ColumnarPlanner.lower(Plan.MapOp(ints, plusOne)).get,
        QueryContext.compatibility,
      )
      .getOrElse(fail("the plan map was not lowered"))
      .flatMap(_.data.iterator)
    viaRel shouldBe viaPlan
    viaRel shouldBe Seq(2, 3, 4, 5)
  }

  "a filter under a project" should "run as one element chain" in {
    val rel = Rel.Project(Rel.FilterOpaque(Rel.ElemScan(), even), Vector(opaque(plusOne, "v")))
    values(rel, lowered(rel).getOrElse(fail("no element chain"))) shouldBe Seq(3, 5)
  }

  "a wide scan" should "not read an element source" in {
    RelStage.physical(Rel.Scan(Schema.empty), Vector(ints))._1.isEmpty shouldBe true
  }

  "an element scan" should "not read a wide source" in {
    RelStage.physical(Rel.ElemScan(), Vector(wide))._1.isEmpty shouldBe true
  }

  "an element project" should "refuse a spec that is not the element itself" in {
    val spec =
      Vector((Expr.Opaque(plusOne, Vector(Expr.Col(1)), ColumnKind.Int32, "Int => Int"), "v"))
    RelStage.physical(Rel.Project(Rel.ElemScan(), spec), Vector(ints))._1.isEmpty shouldBe true
  }
