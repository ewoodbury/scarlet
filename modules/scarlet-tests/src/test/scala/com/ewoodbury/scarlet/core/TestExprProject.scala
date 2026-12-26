package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{ColumnExpr, Expr}

/** Edges of project trees: empty names, and temporaries that meet a column named like one. */
class TestExprProject extends AnyFlatSpec with Matchers:

  private val field = ColumnField("n", ColumnKind.Int32)
  private val fields = Vector(field, ColumnField("$t0", ColumnKind.Int32))
  private val sum = Expr.Call(ColumnExpr.Add(0, 1), Vector(Expr.Col(0), Expr.Col(1)))

  "project fields" should "refuse an empty computed name instead of throwing" in {
    Expr.fields(fields, Vector(sum -> "")) shouldBe Option.empty[Vector[ColumnField]]
  }

  it should "keep a column under its own name as the same field" in {
    Expr
      .fields(fields, Vector(Expr.Col(0) -> "n"))
      .flatMap(_.headOption)
      .exists(_ eq field) shouldBe true
  }

  "flatten" should "compute a shared subtree once" in {
    val twice = Expr.Call(ColumnExpr.Mul(0, 1), Vector(sum, sum))
    Expr.flatten(Vector(sum, twice), 2)._1.size shouldBe 2
  }

  "kind" should "agree through a shared memo on nested trees" in {
    val nested = Expr.Call(ColumnExpr.Mul(0, 1), Vector(sum, sum))
    val memo = new com.ewoodbury.scarlet.core.internal.ExprKindMemo
    Expr.kind(nested, fields, memo) shouldBe Some(ColumnKind.Int32)
    Expr.kind(sum, fields, memo) shouldBe Some(ColumnKind.Int32)
    Expr.kind(
      Expr.Call(ColumnExpr.Add(0, 1), Vector(Expr.Col(0), Expr.Col(9))),
      fields,
      memo,
    ) shouldBe Option.empty[ColumnKind]
  }
