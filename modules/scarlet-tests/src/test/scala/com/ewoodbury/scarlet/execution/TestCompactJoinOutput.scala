package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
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

  "a join below another" should "give up columns when two that stay have one name" in {
    val names = Option((Vector("id", "day", "x"), Vector("id", "day", "y")))
    val lower =
      Tree.Join(scan, scan, 0, 0, true, false, None, Executor.JoinSides(names, Vector.empty))
    // id, day, x, day, y and a flag: both days are read.
    val flagged = Tree.Chain(
      lower,
      Vector(
        Piece.Narrow(Vector(Step.Compute(ColumnExpr.Compare(CompareOp.Lt, 1, 3), "flag"))),
      ),
    )
    val above = Option((Vector("id", "day", "x", "day", "y", "flag"), Vector("id", "z")))
    val upper =
      Tree.Join(flagged, scan, 0, 0, true, true, None, Executor.JoinSides(above, Vector.empty))
    JoinLiveness.annotate(Tree.Chain(upper, Vector(project((1, "a"), (3, "b"))))) match
      case Tree.Chain(Tree.Join(Tree.Chain(below: Tree.Join, _), _, _, _, _, _, _, sides), _) =>
        below.keep shouldBe Some(Set(0, 1, 3))
        sides.names.map(_._1) shouldBe Some(Vector("id", "day", "day#2"))
      case _ => fail("expected a pruned join below a join")
  }

  it should "give up columns when a project reads one of them twice" in {
    val join = Tree.Join(scan, scan, 0, 0, true, false, None)
    val twice = project((1, "a"), (1, "b"), (2, "c"))
    JoinLiveness.annotate(Tree.Chain(join, Vector(twice, project((0, "a"), (1, "b"))))) match
      case Tree.Chain(Tree.Join(_, _, _, _, _, _, keep, _), pieces) =>
        keep shouldBe Some(Set(1))
        projectSources(pieces) shouldBe Vector(Vector(0, 0), Vector(0, 1))
      case _ => fail("expected a chain over a join")
  }

  it should "give the rows of two copies of a table and a left join" in {
    Vector(
      """select l.a, m.a, r.v from lefts l join lefts m on l.id = m.id left join rights r
        |on r.id = m.id where l.b + 1 > m.b order by 1, 2, 3""".stripMargin,
      """select l.a, m.a, count(r.v) from lefts l join lefts m on l.id = m.id and l.a <= m.a
        |left join rights r on r.id = m.id and r.v > 4 group by l.a, m.a order by 1, 2""".stripMargin,
      """select m.id, l.id, m.b, l.b from lefts l join rights r on l.id = r.id
        |join lefts m on m.id = r.id left join rights q on q.v = r.v order by 1, 2, 3""".stripMargin,
    ).foreach(sql => withClue(s"$sql: ")(samePaths(sql, tables)))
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

  "a window" should "get only the columns that it or a later step reads" in {
    val calls = Vector(WindowCall(WindowFn.Lag(1, 1, None), "before"))
    val window = Tree.Window(
      wideScan,
      Vector(3),
      Vector(SortKey(2, descending = false)),
      calls,
      WindowFrame.rangeToCurrent,
    )
    // id, a, b, extra, before: the steps read a and before.
    JoinLiveness.annotate(Tree.Chain(window, Vector(project((4, "before"), (1, "a"))))) match
      case Tree.Chain(Tree.Window(input, partitions, keys, moved, _), pieces) =>
        input match
          case Tree.Chain(_, below) => projectSources(below) shouldBe Vector(Vector(1, 2, 3))
          case _ => fail("expected a project below the window")
        partitions shouldBe Vector(2)
        keys.map(_.ordinal) shouldBe Vector(1)
        moved.map(_.fn) shouldBe Vector(WindowFn.Lag(0, 1, None))
        projectSources(pieces) shouldBe Vector(Vector(3, 0))
      case _ => fail("expected a chain over a window")
  }

  it should "get every column when all are read" in {
    val window = Tree.Window(
      wideScan,
      Vector(0),
      Vector(SortKey(1, descending = false)),
      Vector(WindowCall(WindowFn.RowNumber, "r")),
      WindowFrame.rangeToCurrent,
    )
    val all = project((0, "id"), (1, "a"), (2, "b"), (3, "extra"), (4, "r"))
    JoinLiveness.annotate(Tree.Chain(window, Vector(all))) match
      case Tree.Chain(Tree.Window(Tree.Scan(_), _, _, _, _), pieces) =>
        projectSources(pieces) shouldBe Vector(Vector(0, 1, 2, 3, 4))
      case _ => fail("expected the window to read the scan")
  }

  it should "give the same rows whichever columns are read" in {
    Vector(
      """select n + 0 as m from (select count(*) as n from
        |(select id, row_number() over (order by a) as r from lefts) t) u""".stripMargin,
      """select n + 0 as m from (select count(*) as n from
        |(select count(*) over () as r from lefts) t where r = 3) u""".stripMargin,
      "select r from (select b, rank() over (partition by extra order by a) as r from lefts) t",
      "select extra, s from (select *, sum(b) over (order by id) as s from lefts) t order by s",
      """select b, d from (select b, extra, a - lag(a) over (order by id) as d from lefts) t
        |where d > 0 order by extra desc""".stripMargin,
      "select b from (select a, b, extra from lefts order by extra desc) t limit 2",
      """select id, s + r as x from (select id, sum(a) over (order by b) as s,
        |row_number() over (partition by extra order by id) as r from lefts) t""".stripMargin,
    ).foreach(sql => withClue(s"$sql: ")(samePaths(sql, tables)))
  }

  "a sort" should "get only the columns that it or a later step reads" in {
    val pieces = Vector(Piece.Sort(Vector(SortKey(3, descending = false))), project((1, "a")))
    JoinLiveness.annotate(Tree.Chain(wideScan, pieces)) match
      case Tree.Chain(_, Vector(first, Piece.Sort(keys), last)) =>
        projectSources(Vector(first, last)) shouldBe Vector(Vector(1, 3), Vector(0))
        keys.map(_.ordinal) shouldBe Vector(1)
      case _ => fail("expected a project, a sort and a project")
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

  private def wideScan: Tree =
    val plan = tables.get("lefts").map(_.plan).getOrElse(fail("no table"))
    PhysicalPlanner.lower(plan).flatMap(Executor.compiled).getOrElse(fail("no tree"))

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
