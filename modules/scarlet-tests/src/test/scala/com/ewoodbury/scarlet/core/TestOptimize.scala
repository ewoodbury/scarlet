package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Filter moves under a project. An unread inner column is dropped. */
class TestOptimize extends AnyFlatSpec with Matchers:

  private val scan = Rel.Scan(
    Schema(Vector(ColumnField("n", ColumnKind.Int32), ColumnField("m", ColumnKind.Int32))),
  )
  private val greater = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0))

  "a filter of a project" should "filter the source column" in {
    val project = Rel.Project(scan, Vector(0 -> "n", 1 -> "m"))
    val filtered = Rel.Filter(project, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Project(
      Rel.Filter(scan, column = 0, greater),
      Vector(0 -> "n", 1 -> "m"),
    )
  }

  "a nested project" should "drop the unread inner column" in {
    val inner = Rel.Project(scan, Vector(0 -> "n", 1 -> "m"))
    val outer = Rel.Project(inner, Vector(0 -> "n"))
    Optimize.simplify(outer) shouldBe Rel.Project(
      Rel.Project(scan, Vector(0 -> "n")),
      Vector(0 -> "n"),
    )
  }
