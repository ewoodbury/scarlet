package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.Executor.{Piece, Tree}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A compacted join emits only the columns its consumer reads. Pieces above that join, including a
 * project that still names an ordinal past the compact width, are rewritten to the compact
 * positions. Rows match the row path.
 */
class TestCompactJoinOutput extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "a join consumer" should "read only the columns it projects" in {
    val (rows, _) = samePaths(
      "select a, b from lefts join rights on lefts.id = rights.id order by a, b",
      tables,
    )
    rows shouldBe List(
      Vector(Cell.Int32(10), Cell.Int32(7)),
      Vector(Cell.Int32(10), Cell.Int32(7)),
      Vector(Cell.Int32(20), Cell.Int32(8)),
    )
  }

  it should "keep a renamed project" in {
    val sql =
      """select a as balance, b as qty from lefts join rights on lefts.id = rights.id
        |order by balance, qty""".stripMargin
    val (rows, _) = samePaths(sql, tables)
    rows shouldBe List(
      Vector(Cell.Int32(10), Cell.Int32(7)),
      Vector(Cell.Int32(10), Cell.Int32(7)),
      Vector(Cell.Int32(20), Cell.Int32(8)),
    )
    names(sql) shouldBe Vector("balance", "qty")
  }

  it should "return every join output column" in {
    val (rows, _) = samePaths(
      """select lefts.id, a, b, extra, v from lefts join rights on lefts.id = rights.id
        |order by lefts.id, v""".stripMargin,
      tables,
    )
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(7), Cell.Int32(100), Cell.Int32(4)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(7), Cell.Int32(100), Cell.Int32(5)),
      Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(8), Cell.Int32(200), Cell.Int32(6)),
    )
  }

  "a project past the compact width" should "read the surviving column" in {
    val join = Tree.Join(scan, scan, 0, 0, true, false, None)
    val wide = project((0, "a"), (1, "b"), (2, "c"), (3, "past"))
    val past = project((3, "past"))
    val annotated = JoinLiveness.annotate(Tree.Chain(join, Vector(wide, past)))
    annotated match
      case Tree.Chain(Tree.Join(_, _, _, _, _, _, keep, _), pieces) =>
        keep shouldBe Some(Set(3))
        projectSources(pieces) shouldBe Vector(Vector(0), Vector(0))
      case _ => fail("expected a chain over a join")
  }

  it should "drop unread project outputs when the kept prefix is dense" in {
    val join = Tree.Join(scan, scan, 0, 0, true, false, None)
    val wide = project((0, "a"), (1, "b"), (2, "c"), (3, "past"))
    val kept = project((0, "a"), (1, "b"))
    val annotated = JoinLiveness.annotate(Tree.Chain(join, Vector(wide, kept)))
    annotated match
      case Tree.Chain(Tree.Join(_, _, _, _, _, _, keep, _), pieces) =>
        keep shouldBe Some(Set(0, 1))
        projectSources(pieces) shouldBe Vector(Vector(0, 1), Vector(0, 1))
      case _ => fail("expected a chain over a join")
  }

  it should "leave a join with no consumer pieces at full width" in {
    val join = Tree.Join(scan, scan, 0, 0, true, false, None)
    JoinLiveness.annotate(Tree.Chain(join, Vector.empty)) match
      case Tree.Chain(Tree.Join(_, _, _, _, _, _, keep, _), _) =>
        keep shouldBe Option.empty[Set[Int]]
      case _ => fail("expected a chain over a join")
  }

  "equalities above a join" should "be keys of it, also past a project" in {
    val names = Option((Vector("a", "b", "c"), Vector("d", "e", "f")))
    val join =
      Tree.Join(scan, scan, 0, 0, true, false, None, Executor.JoinSides(names, Vector.empty))
    // a, b, c, e, f: the right key is not in the output. One condition holds both equalities.
    val steps = Vector(
      Step.Compute(ColumnExpr.Compare(CompareOp.Eq, 1, 3), "x"),
      Step.Compute(ColumnExpr.Compare(CompareOp.Eq, 4, 2), "y"),
      Step.Compute(ColumnExpr.And(5, 6), "both"),
      Step.Project(Vector((4, "f"), (7, "both"), (0, "a"))),
      Step.Filter(1, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))),
    )
    def others(kept: Vector[Step]) =
      JoinLiveness.annotate(Tree.Chain(join, Vector(Piece.Narrow(kept)))) match
        case Tree.Chain(found: Tree.Join, _) => found.sides.others
        case _ => fail("expected a chain over a join")
    others(steps) shouldBe Vector((1, 1), (2, 2))
    others(steps.dropRight(1)) shouldBe empty
    val isFalse = ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(false))
    others(steps.dropRight(1) :+ Step.Filter(1, isFalse)) shouldBe empty
  }

  private def project(spec: (Int, String)*): Piece =
    Piece.Narrow(Vector(Step.Project(spec.toVector)))

  private def projectSources(pieces: Vector[Piece]): Vector[Vector[Int]] =
    pieces.map {
      case Piece.Narrow(Vector(Step.Project(spec))) => spec.map(_._1)
      case _ => fail("expected a project")
    }

  private def names(sql: String): Vector[String] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) =>
        result.collect().toList.lift(0) match
          case Some(row) => row.fields.map(_.name)
          case None => fail("expected a row")
      case QueryResult.Value(_, _) => fail("expected rows")

  private def scan: Tree = Tree.Scan(PhysicalOp.Scan(PhysicalOp.Kind.Ints, Seq.empty))

  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "lefts" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.ints("a", Array(10, 20, 30)),
          WideInput.ints("b", Array(7, 8, 9)),
          WideInput.ints("extra", Array(100, 200, 300)),
        ),
        1,
      ),
      "rights" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1, 2)),
          WideInput.ints("v", Array(4, 5, 6)),
        ),
        1,
      ),
    )
