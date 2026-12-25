package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/** A reordered multi-way inner join returns the written columns and rows. */
class TestJoinChain extends AnyFlatSpec with Matchers:

  private def ints(row: Row): Vector[Int] = row.cells.collect { case Cell.Int32(value) => value }

  "a three-way inner join" should "keep the written output after a post-filter reorder" in {
    val a = DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2, 3)), WideInput.ints("m", Array(10, 20, 30))),
      1,
    )
    val b = DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2)), WideInput.ints("p", Array(100, 200))),
      1,
    )
    val c = DatasetPlans.ofColumns(
      Vector(WideInput.ints("p", Array(100, 200, 999)), WideInput.ints("q", Array(1000, 2000, 9999))),
      1,
    )
    // A join B on n, then C on B's p column (index 2 of the joined output).
    val joined = a.joinColumns(b, 0, 0).joinColumns(c, 2, 0)
    val rows = joined.collect().toVector.sortBy(row => ints(row).headOption)
    rows.map(ints) shouldBe Vector(
      Vector(1, 10, 100, 1000),
      Vector(2, 20, 200, 2000),
    )
    rows.headOption.flatMap(_.fields.headOption.map(_.name)) shouldBe Some("n")
  }
