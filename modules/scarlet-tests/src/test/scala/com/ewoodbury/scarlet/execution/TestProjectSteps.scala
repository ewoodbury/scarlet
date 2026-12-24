package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, Expr}

/** Narrow steps of a project tree. */
class TestProjectSteps extends AnyFlatSpec with Matchers:

  private val fields =
    Vector(ColumnField("n", ColumnKind.Int32), ColumnField("$t0", ColumnKind.Int32))
  private val sum = Expr.Call(ColumnExpr.Add(0, 1), Vector(Expr.Col(0), Expr.Col(1)))
  private val kept = Vector(Expr.Col(0) -> "n", Expr.Col(1) -> "$t0")

  "an appended compute" should "refuse an empty name instead of throwing" in {
    Executor.projectSteps(fields, kept :+ (sum -> "")) shouldBe
      Option.empty[(Vector[Executor.Step], Vector[ColumnField])]
  }

  "a temporary" should "not reuse an input column's name" in {
    val nested = Expr.Call(ColumnExpr.Mul(0, 1), Vector(sum, Expr.Col(0)))
    val steps = Executor.projectSteps(fields, Vector(nested -> "m")).map(_._1)
    steps.toVector.flatten.collect { case Executor.Step.Compute(_, name) =>
      name
    } should not contain "$t0"
  }
