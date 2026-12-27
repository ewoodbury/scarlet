package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** A join chain flattened through a column-only project keeps the written rows and schema. */
class TestJoinChainProject extends AnyFlatSpec with Matchers with ConfLifecycle:

  private def ints(row: Row): Vector[Int] = row.cells.collect { case Cell.Int32(value) => value }

  private def leaves(): (Dataset[Row], Dataset[Row], Dataset[Row], Dataset[Row]) =
    (
      DatasetPlans.ofColumns(
        Vector(WideInput.ints("n", Array(1, 2, 3)), WideInput.ints("m", Array(10, 20, 30))),
        1,
      ),
      DatasetPlans.ofColumns(
        Vector(WideInput.ints("n", Array(1, 2)), WideInput.ints("p", Array(100, 200))),
        1,
      ),
      DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("p", Array(100, 200, 999)),
          WideInput.ints("q", Array(1000, 2000, 9999)),
        ),
        1,
      ),
      DatasetPlans.ofColumns(
        Vector(WideInput.ints("q", Array(1000, 2000)), WideInput.ints("r", Array(7, 8))),
        1,
      ),
    )

  "a four-way join" should "keep the written output through a column-only project" in {
    val (a, b, c, d) = leaves()
    // A join B on n gives (n, m, p); the project drops m, then C joins on p and D on q.
    val joined =
      a.joinColumns(b, 0, 0)
        .projectColumns(Vector(0 -> "n", 2 -> "p"))
        .joinColumns(c, 1, 0)
        .joinColumns(d, 2, 0)
    val rows = joined.collect().toVector.sortBy(row => ints(row).headOption)
    rows.map(ints) shouldBe Vector(
      Vector(1, 100, 1000, 7),
      Vector(2, 200, 2000, 8),
    )
    rows.headOption.map(_.fields.map(_.name)) shouldBe Some(Vector("n", "p", "q", "r"))
  }

  it should "compose a reordering project between joins" in {
    val (a, b, c, d) = leaves()
    // The project swaps p before n; C joins on p at index 0, D on q at index 2.
    val joined =
      a.joinColumns(b, 0, 0)
        .projectColumns(Vector(2 -> "p", 0 -> "n"))
        .joinColumns(c, 0, 0)
        .joinColumns(d, 2, 0)
    val rows = joined.collect().toVector.sortBy(row => ints(row).headOption)
    rows.map(ints) shouldBe Vector(
      Vector(100, 1, 1000, 7),
      Vector(200, 2, 2000, 8),
    )
    rows.headOption.map(_.fields.map(_.name)) shouldBe Some(Vector("p", "n", "q", "r"))
  }

  it should "keep a computed project as a leaf and still return the written rows" in {
    val (a, b, c, _) = leaves()
    // A computed column (n + m) between the joins: the project stays a leaf.
    val joined =
      a.joinColumns(b, 0, 0)
        .compute(ColumnExpr.Add(0, 1), "nm")
        .joinColumns(c, 2, 0)
    val rows = joined.collect().toVector.sortBy(row => ints(row).headOption)
    rows.map(ints) shouldBe Vector(
      Vector(1, 10, 100, 11, 1000),
      Vector(2, 20, 200, 22, 2000),
    )
    rows.headOption.map(_.fields.map(_.name)) shouldBe Some(Vector("n", "m", "p", "nm", "q"))
  }

  /** With the optimizer off, the filter stays above the join instead of moving below it. */
  private def withAndWithoutOptimizer(joined: => Dataset[Row]): Unit =
    Vector(true, false).foreach { optimize =>
      EngineConfig.set(originalConf.copy(optimize = optimize))
      withClue(s"optimize $optimize: ") {
        joined.collect().toVector.map(ints) shouldBe Vector(Vector(2, 200, 2000, 8))
      }
    }

  private val overFifteen = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(15))

  it should "apply a filter under a project to the column the filter names" in {
    val (a, b, c, d) = leaves()
    // The filter reads m at ordinal 1. After the project, ordinal 1 is p.
    withAndWithoutOptimizer(
      a.joinColumns(b, 0, 0)
        .filterColumn(1, overFifteen)
        .projectColumns(Vector(0 -> "n", 2 -> "p"))
        .joinColumns(c, 1, 0)
        .joinColumns(d, 2, 0),
    )
  }

  it should "apply a filter between two projects to the inner project's column" in {
    val (a, b, c, d) = leaves()
    // The first project gives (p, m, n), the filter reads m at 1, the second project gives (n, p).
    withAndWithoutOptimizer(
      a.joinColumns(b, 0, 0)
        .projectColumns(Vector(2 -> "p", 1 -> "m", 0 -> "n"))
        .filterColumn(1, overFifteen)
        .projectColumns(Vector(2 -> "n", 0 -> "p"))
        .joinColumns(c, 1, 0)
        .joinColumns(d, 2, 0),
    )
  }
