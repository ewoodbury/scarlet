package com.ewoodbury.scarlet.core

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.BatchFold
import com.ewoodbury.scarlet.core.internal.*

/**
 * Filter moves under a project, a join side, an aggregate key, or a compute when the predicate is
 * not the new column. A limit moves under a project or a compute. A filter moves under a sort or
 * to both arms of a union. An unread inner column is dropped.
 */
class TestOptimize extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    BatchFold.bind()
    ()

  private val scan = Rel.Scan(
    Schema(Vector(ColumnField("n", ColumnKind.Int32), ColumnField("m", ColumnKind.Int32))),
  )
  private val right = Rel.Scan(
    Schema(Vector(ColumnField("n", ColumnKind.Int32), ColumnField("p", ColumnKind.Int32))),
  )

  /** The canonical form of an expected plan: simplify is idempotent, so equal plans meet here. */
  private def canon(rel: Rel): Rel = Optimize.simplify(rel)

  private def proj(input: Rel, spec: Vector[(Int, String)]): Rel =
    Rel.Project(input, spec.map((o, name) => Expr.Col(o) -> name))
  private def comp(input: Rel, expr: ColumnExpr, name: String): Rel =
    Optimize.appended(input, Vector(Expr.of(expr) -> name)).getOrElse(fail("unknown fields"))
  private val greater = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0))
  private val eqNull = ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32(0))
  private val atLeastTwo = ColumnCompare(CompareOp.Ge, ColumnLiteral.Int64(2L))

  "a filter of a project" should "filter the source column" in {
    val project = proj(scan, Vector(0 -> "n", 1 -> "m"))
    val filtered = Rel.Filter(project, column = 0, greater)
    Optimize.simplify(filtered) shouldBe canon(
      proj(
        Rel.Filter(scan, column = 0, greater),
        Vector(0 -> "n", 1 -> "m"),
      ),
    )
  }

  "a filter of a reordered project" should "filter the remapped source column" in {
    val project = proj(scan, Vector(1 -> "m", 0 -> "n"))
    val filtered = Rel.Filter(project, column = 0, greater)
    Optimize.simplify(filtered) shouldBe proj(
      Rel.Filter(scan, column = 1, greater),
      Vector(1 -> "m", 0 -> "n"),
    )
  }

  "a nested project" should "drop the unread inner column" in {
    val inner = proj(scan, Vector(0 -> "n", 1 -> "m"))
    val outer = proj(inner, Vector(0 -> "n"))
    Optimize.simplify(outer) shouldBe canon(
      proj(
        proj(scan, Vector(0 -> "n")),
        Vector(0 -> "n"),
      ),
    )
  }

  "a project of a filtered project" should "drop the unread inner column" in {
    val inner = proj(scan, Vector(0 -> "n", 1 -> "m"))
    val filtered = Rel.Filter(inner, column = 0, greater)
    val outer = proj(filtered, Vector(0 -> "n"))
    Optimize.simplify(outer) shouldBe canon(
      proj(
        proj(Rel.Filter(scan, column = 0, greater), Vector(0 -> "n")),
        Vector(0 -> "n"),
      ),
    )
  }

  "a reordered nested project" should "keep only the unread-dropped inner column" in {
    val inner = proj(scan, Vector(0 -> "n", 1 -> "m"))
    val outer = proj(inner, Vector(1 -> "m"))
    Optimize.simplify(outer) shouldBe canon(
      proj(
        proj(scan, Vector(1 -> "m")),
        Vector(0 -> "m"),
      ),
    )
  }

  "a computed or filter over an inner join" should "push a necessary filter to the right side" in {
    val left = Rel.Scan(
      Schema(
        Vector(
          ColumnField("k", ColumnKind.Int32),
          ColumnField("qty", ColumnKind.Decimal(15, 2)),
          ColumnField("ship", ColumnKind.Utf8),
        ),
      ),
    )
    val rightSide = Rel.Scan(
      Schema(
        Vector(
          ColumnField("k", ColumnKind.Int32),
          ColumnField("brand", ColumnKind.Utf8),
        ),
      ),
    )
    val join = Rel.Join(
      left,
      rightSide,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = false,
    )
    val brandLit12 = Expr.lit(ColumnLiteral.Utf8("Brand#12"))
    val brandLit23 = Expr.lit(ColumnLiteral.Utf8("Brand#23"))
    val arm12 = Expr.Call(
      ColumnExpr.And(0, 1),
      Vector(
        Expr.Call(ColumnExpr.Compare(CompareOp.Eq, 0, 1), Vector(Expr.Col(3), brandLit12)),
        Expr.Call(
          ColumnExpr.Compare(CompareOp.Gt, 0, 1),
          Vector(Expr.Col(1), Expr.lit(ColumnLiteral.Int32(0))),
        ),
      ),
    )
    val arm23 = Expr.Call(
      ColumnExpr.And(0, 1),
      Vector(
        Expr.Call(ColumnExpr.Compare(CompareOp.Eq, 0, 1), Vector(Expr.Col(3), brandLit23)),
        Expr.Call(
          ColumnExpr.Compare(CompareOp.Gt, 0, 1),
          Vector(Expr.Col(1), Expr.lit(ColumnLiteral.Int32(0))),
        ),
      ),
    )
    val cond = Expr.Call(ColumnExpr.Or(0, 1), Vector(arm12, arm23))
    val computed = Optimize
      .appended(join, Vector(cond -> "flag"))
      .getOrElse(fail("unknown fields"))
    val filtered = Rel.Filter(
      computed,
      column = 4,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
    )
    val out = Optimize.simplify(filtered)
    def rightFiltered(rel: Rel): Boolean = rel match
      case Rel.Filter(_, _, _) => true
      case Rel.Project(input, _, _) => rightFiltered(input)
      case Rel.Join(_, rightRel, _, _, _, _, _, _) => rightFiltered(rightRel)
      case _ => false
    out match
      case Rel.Filter(Rel.Project(Rel.Join(_, rightRel, _, _, _, _, _, _), _, _), _, _) =>
        rightFiltered(rightRel) shouldBe true
      case other => fail(s"expected the filter above the join, got $other")
  }

  "a group over a left join" should "prune an unread right payload column" in {
    val join = Rel.Join(
      scan,
      right,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = true,
    )
    val grouped = Rel.Aggregate(join, Vector(0), Vector(Measure.Sum(1)))
    val out = Optimize.simplify(grouped)
    out match
      case Rel.Aggregate(Rel.Join(_, rightSide, _, _, _, true, _, _), _, _, _) =>
        WideFields.knownRel(rightSide).map(_.size) shouldBe Some(1)
      case Rel.Aggregate(
            Rel.Project(Rel.Join(_, rightSide, _, _, _, true, _, _), _, _),
            _,
            _,
            _,
          ) =>
        WideFields.knownRel(rightSide).map(_.size) shouldBe Some(1)
      case other => fail(s"expected a pruned left-join group, got $other")
  }

  "a filter of a join" should "filter both sides on their key" in {
    val join = Rel.Join(
      scan,
      right,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = false,
    )
    val filtered = Rel.Filter(join, column = 0, eqNull)
    Optimize.simplify(filtered) shouldBe Rel.Join(
      Rel.Filter(scan, column = 0, eqNull),
      Rel.Filter(right, column = 0, eqNull),
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = false,
    )
  }

  "a filter of a join" should "filter the remapped right source column" in {
    val join = Rel.Join(
      scan,
      right,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = false,
    )
    val filtered = Rel.Filter(join, column = 2, greater)
    Optimize.simplify(filtered) shouldBe Rel.Join(
      scan,
      Rel.Filter(right, column = 1, greater),
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = false,
    )
  }

  "a filter of a left join" should "stay above the join when it reads the right" in {
    val join = Rel.Join(
      scan,
      right,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = true,
    )
    val filtered = Rel.Filter(join, column = 2, greater)
    Optimize.simplify(filtered) shouldBe filtered
  }

  "a filter of a left join" should "filter both sides on their key" in {
    val join = Rel.Join(
      scan,
      right,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = true,
    )
    val filtered = Rel.Filter(join, column = 0, eqNull)
    Optimize.simplify(filtered) shouldBe Rel.Join(
      Rel.Filter(scan, column = 0, eqNull),
      Rel.Filter(right, column = 0, eqNull),
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = true,
    )
  }

  "a filter of another column of a left join" should "filter only the left side" in {
    val joined =
      (left: Rel) => Rel.Join(left, right, JoinKey(0), JoinKey(0), broadcast = None, outer = true)
    val filtered = Rel.Filter(joined(scan), column = 1, greater)
    Optimize.simplify(filtered) shouldBe joined(Rel.Filter(scan, column = 1, greater))
  }

  "a filter above another filter" should "go below it when it can go further" in {
    val grouped = Rel.Aggregate(scan, Vector(0), Vector.empty[Measure])
    val counted = Rel.Filter(grouped, column = 1, atLeastTwo)
    Optimize.simplify(Rel.Filter(counted, column = 0, greater)) shouldBe Rel.Filter(
      Rel.Aggregate(Rel.Filter(scan, column = 0, greater), Vector(0), Vector.empty[Measure]),
      column = 1,
      atLeastTwo,
    )
    val below = Rel.Filter(scan, column = 1, greater)
    Optimize.simplify(Rel.Filter(below, column = 0, eqNull)) shouldBe
      Rel.Filter(below, column = 0, eqNull)
    Optimize.simplify(Rel.Filter(below, column = 1, greater)) shouldBe below
  }

  "a filter of a group" should "filter the source key" in {
    val grouped = Rel.Aggregate(scan, Vector(0), Vector.empty[Measure])
    val filtered = Rel.Filter(grouped, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Aggregate(
      Rel.Filter(scan, column = 0, greater),
      Vector(0),
      Vector.empty[Measure],
    )
  }

  "a filter of a remapped group key" should "filter the source column" in {
    val grouped = Rel.Aggregate(scan, Vector(1), Vector.empty[Measure])
    val filtered = Rel.Filter(grouped, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Aggregate(
      Rel.Filter(scan, column = 1, greater),
      Vector(1),
      Vector.empty[Measure],
    )
  }

  "a filter of a measure" should "stay above the group" in {
    val grouped = Rel.Aggregate(scan, Vector(0), Vector(Measure.Sum(1)))
    val filtered = Rel.Filter(grouped, column = 1, greater)
    Optimize.simplify(filtered) shouldBe filtered
  }

  "a project of a join" should "drop the unread left column" in {
    val join = Rel.Join(
      scan,
      right,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = false,
    )
    val project = proj(join, Vector(0 -> "n", 2 -> "p"))
    Optimize.simplify(project) shouldBe proj(
      Rel.Join(
        proj(scan, Vector(0 -> "c0")),
        right,
        JoinKey(0),
        JoinKey(0),
        broadcast = None,
        outer = false,
      ),
      Vector(0 -> "n", 1 -> "p"),
    )
  }

  "a project of a join" should "drop the unread right column" in {
    val join = Rel.Join(
      scan,
      right,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = false,
    )
    val project = proj(join, Vector(0 -> "n", 1 -> "m"))
    Optimize.simplify(project) shouldBe canon(
      proj(
        Rel.Join(
          scan,
          proj(right, Vector(0 -> "c0")),
          JoinKey(0),
          JoinKey(0),
          broadcast = None,
          outer = false,
        ),
        Vector(0 -> "n", 1 -> "m"),
      ),
    )
  }

  "a compute of two literals" should "fold to one literal" in {
    val withLeft = comp(scan, ColumnExpr.Lit(ColumnLiteral.Int32(1)), "a")
    val withRight = comp(withLeft, ColumnExpr.Lit(ColumnLiteral.Int32(2)), "b")
    val sum = comp(withRight, ColumnExpr.Add(2, 3), "n")
    Optimize.simplify(sum) shouldBe canon(
      comp(
        withRight,
        ColumnExpr.Lit(ColumnLiteral.Int32(3)),
        "n",
      ),
    )
  }

  "a filter of a compute" should "filter a source column under the compute" in {
    val computed = comp(scan, ColumnExpr.Add(0, 1), "s")
    val filtered = Rel.Filter(computed, column = 0, greater)
    Optimize.simplify(filtered) shouldBe comp(
      Rel.Filter(scan, column = 0, greater),
      ColumnExpr.Add(0, 1),
      "s",
    )
  }

  "a filter of a stacked compute" should "filter a source column under both computes" in {
    val inner = comp(scan, ColumnExpr.Add(0, 1), "s")
    val outer = comp(inner, ColumnExpr.Add(2, 1), "t")
    val filtered = Rel.Filter(outer, column = 0, greater)
    Optimize.simplify(filtered) shouldBe canon(
      comp(
        comp(Rel.Filter(scan, column = 0, greater), ColumnExpr.Add(0, 1), "s"),
        ColumnExpr.Add(2, 1),
        "t",
      ),
    )
  }

  "a filter of a computed column" should "stay above the compute" in {
    val computed = comp(scan, ColumnExpr.Add(0, 1), "s")
    val filtered = Rel.Filter(computed, column = 2, greater)
    Optimize.simplify(filtered) shouldBe filtered
  }

  "a true filter of a literal" should "drop the filter" in {
    val flag = comp(scan, ColumnExpr.Lit(ColumnLiteral.Bool(true)), "ok")
    val filtered =
      Rel.Filter(flag, column = 2, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    Optimize.simplify(filtered) shouldBe flag
  }

  "a filter on a grouped join" should "keep the count column in the group width" in {
    val grouped = Rel.Aggregate(scan, Vector(0), Vector(Measure.Sum(1)))
    val joined = Rel.Join(grouped, right, JoinKey(0), JoinKey(0), None, outer = false)
    val filtered = Rel.Filter(joined, column = 2, greater)
    Optimize.simplify(filtered) shouldBe Rel.Join(
      Rel.Filter(grouped, column = 2, greater),
      right,
      JoinKey(0),
      JoinKey(0),
      None,
      outer = false,
    )
  }

  "a false filter of a literal" should "stay above the input" in {
    val flag = comp(scan, ColumnExpr.Lit(ColumnLiteral.Bool(false)), "ok")
    val filtered =
      Rel.Filter(flag, column = 2, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    Optimize.simplify(filtered) shouldBe filtered
  }

  "a limit of a project" should "limit the input, including a skip" in {
    val project = proj(scan, Vector(0 -> "n", 1 -> "m"))
    val limited = Rel.Limit(project, count = 2, skip = 1)
    Optimize.simplify(limited) shouldBe canon(
      proj(
        Rel.Limit(scan, count = 2, skip = 1),
        Vector(0 -> "n", 1 -> "m"),
      ),
    )
  }

  "a limit of a compute" should "limit the input" in {
    val computed = comp(scan, ColumnExpr.Add(0, 1), "s")
    val limited = Rel.Limit(computed, count = 3, skip = 0)
    Optimize.simplify(limited) shouldBe comp(
      Rel.Limit(scan, count = 3, skip = 0),
      ColumnExpr.Add(0, 1),
      "s",
    )
  }

  "a limit of a project over a sort" should "keep the limit above the sort" in {
    val sorted = Rel.Sort(scan, Vector(SortKey(0, descending = false)))
    val project = proj(sorted, Vector(0 -> "n"))
    val limited = Rel.Limit(project, count = 2, skip = 0)
    Optimize.simplify(limited) shouldBe proj(
      Rel.Limit(sorted, count = 2, skip = 0),
      Vector(0 -> "n"),
    )
  }

  "a limit of a filter" should "stay above the filter" in {
    val filtered = Rel.Filter(scan, column = 0, greater)
    val limited = Rel.Limit(filtered, count = 2, skip = 0)
    Optimize.simplify(limited) shouldBe Rel.Limit(filtered, count = 2, skip = 0)
  }

  "a filter of a sort" should "filter the input" in {
    val sorted = Rel.Sort(scan, Vector(SortKey(0, descending = false)))
    val filtered = Rel.Filter(sorted, column = 1, greater)
    Optimize.simplify(filtered) shouldBe Rel.Sort(
      Rel.Filter(scan, column = 1, greater),
      Vector(SortKey(0, descending = false)),
    )
  }

  "a filter of a union" should "filter both arms" in {
    val union = Rel.Union(scan, right)
    val filtered = Rel.Filter(union, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Union(
      Rel.Filter(scan, column = 0, greater),
      Rel.Filter(right, column = 0, greater),
    )
  }

  "a limit of a filter of a sort" should "filter under the sort" in {
    val sorted = Rel.Sort(scan, Vector(SortKey(0, descending = false)))
    val filtered = Rel.Filter(sorted, column = 1, greater)
    val limited = Rel.Limit(filtered, count = 2, skip = 0)
    Optimize.simplify(limited) shouldBe Rel.Limit(
      Rel.Sort(
        Rel.Filter(scan, column = 1, greater),
        Vector(SortKey(0, descending = false)),
      ),
      count = 2,
      skip = 0,
    )
  }

  "a filter of a limit" should "stay above the limit" in {
    val limited = Rel.Limit(scan, count = 2, skip = 0)
    val filtered = Rel.Filter(limited, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Filter(limited, column = 0, greater)
  }

  "a filter of a distinct" should "filter the input" in {
    val distinct = Rel.Distinct(scan)
    val filtered = Rel.Filter(distinct, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Distinct(Rel.Filter(scan, column = 0, greater))
  }

  "a project of a union all" should "prune each arm" in {
    val spec = Vector((1, "b"))
    Optimize.simplify(proj(Rel.Union(scan, right), spec)) shouldBe Rel.Union(
      proj(scan, spec),
      proj(right, spec),
    )
  }

  "a project of a distinct union" should "stay above the distinct" in {
    val spec = Vector((1, "b"))
    val distinct = proj(Rel.Distinct(Rel.Union(scan, right)), spec)
    Optimize.simplify(distinct) shouldBe distinct
  }

  "a project of an intersect or an except" should "stay above it" in {
    val spec = Vector((1, "b"))
    List(false, true).foreach { all =>
      val intersect = proj(Rel.Intersect(scan, right, all), spec)
      val except = proj(Rel.Except(scan, right, all), spec)
      Optimize.simplify(intersect) shouldBe intersect
      Optimize.simplify(except) shouldBe except
    }
  }

  "a filter of an intersect" should "filter both arms and keep all" in {
    List(false, true).foreach { all =>
      val filtered = Rel.Filter(Rel.Intersect(scan, right, all), column = 0, greater)
      Optimize.simplify(filtered) shouldBe Rel.Intersect(
        Rel.Filter(scan, column = 0, greater),
        Rel.Filter(right, column = 0, greater),
        all,
      )
    }
  }

  "a filter of an except" should "filter both arms and keep all" in {
    List(false, true).foreach { all =>
      val filtered = Rel.Filter(Rel.Except(scan, right, all), column = 0, greater)
      Optimize.simplify(filtered) shouldBe Rel.Except(
        Rel.Filter(scan, column = 0, greater),
        Rel.Filter(right, column = 0, greater),
        all,
      )
    }
  }

  "a filter of a distinct union" should "filter both arms under the distinct" in {
    val distinct = Rel.Distinct(Rel.Union(scan, right))
    val filtered = Rel.Filter(distinct, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Distinct(
      Rel.Union(
        Rel.Filter(scan, column = 0, greater),
        Rel.Filter(right, column = 0, greater),
      ),
    )
  }

  "a project over a sorted union all" should "renumber the keys below the sort" in {
    val sorted = Rel.Sort(Rel.Union(scan, right), Vector(SortKey(1, descending = true)))
    val spec = Vector(1 -> "m")
    Optimize.simplify(proj(sorted, spec)) shouldBe Rel.Sort(
      Rel.Union(proj(scan, spec), proj(right, spec)),
      Vector(SortKey(0, descending = true)),
    )
  }

  it should "stay above the sort when it drops a sort key" in {
    val sorted = Rel.Sort(Rel.Union(scan, right), Vector(SortKey(1, descending = false)))
    val project = proj(sorted, Vector(0 -> "n"))
    Optimize.simplify(project) shouldBe project
  }

  "a project over a sorted scan" should "stay above the sort" in {
    val project =
      proj(Rel.Sort(scan, Vector(SortKey(0, descending = false))), Vector(0 -> "n"))
    Optimize.simplify(project) shouldBe project
  }

  "a project over a sorted distinct union" should "stay above the sort" in {
    val sorted =
      Rel.Sort(Rel.Distinct(Rel.Union(scan, right)), Vector(SortKey(0, descending = false)))
    val project = proj(sorted, Vector(0 -> "n"))
    Optimize.simplify(project) shouldBe project
  }

  "a project over a sorted join" should "renumber the keys below the sort" in {
    val join = Rel.Join(
      scan,
      right,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = false,
    )
    val sorted = Rel.Sort(join, Vector(SortKey(2, descending = true)))
    Optimize.simplify(proj(sorted, Vector(2 -> "p"))) shouldBe Rel.Sort(
      proj(
        Rel.Join(
          proj(scan, Vector(0 -> "c0")),
          right,
          JoinKey(0),
          JoinKey(0),
          broadcast = None,
          outer = false,
        ),
        Vector(1 -> "p"),
      ),
      Vector(SortKey(0, descending = true)),
    )
  }

  it should "stay above the sort when it drops a sort key" in {
    val join = Rel.Join(
      scan,
      right,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = false,
    )
    val project =
      proj(Rel.Sort(join, Vector(SortKey(2, descending = false))), Vector(0 -> "n"))
    Optimize.simplify(project) shouldBe project
  }

  "a limit of a limit" should "keep the tighter count" in {
    val inner = Rel.Limit(scan, count = 5, skip = 0)
    Optimize.simplify(Rel.Limit(inner, count = 3, skip = 0)) shouldBe Rel.Limit(
      scan,
      count = 3,
      skip = 0,
    )
  }

  it should "add the offsets and shrink the inner window" in {
    val inner = Rel.Limit(scan, count = 5, skip = 2)
    Optimize.simplify(Rel.Limit(inner, count = 3, skip = 1)) shouldBe Rel.Limit(
      scan,
      count = 3,
      skip = 3,
    )
  }

  it should "keep the inner count when the outer asks for more rows" in {
    val inner = Rel.Limit(scan, count = 5, skip = 2)
    Optimize.simplify(Rel.Limit(inner, count = 10, skip = 0)) shouldBe Rel.Limit(
      scan,
      count = 5,
      skip = 2,
    )
  }

  it should "drop every row when the outer skip covers the inner window" in {
    val inner = Rel.Limit(scan, count = 5, skip = 0)
    Optimize.simplify(Rel.Limit(inner, count = 3, skip = 5)) shouldBe Rel.Limit(
      scan,
      count = 0,
      skip = 5,
    )
  }

  it should "fuse through a project" in {
    val inner = Rel.Limit(scan, count = 5, skip = 0)
    val project = proj(inner, Vector(0 -> "n"))
    Optimize.simplify(Rel.Limit(project, count = 3, skip = 0)) shouldBe proj(
      Rel.Limit(scan, count = 3, skip = 0),
      Vector(0 -> "n"),
    )
  }

  "a limit of a sorted limit" should "keep the outer limit above the sort" in {
    val sorted =
      Rel.Sort(Rel.Limit(scan, count = 5, skip = 0), Vector(SortKey(0, descending = false)))
    Optimize.simplify(Rel.Limit(sorted, count = 3, skip = 0)) shouldBe Rel.Limit(
      sorted,
      count = 3,
      skip = 0,
    )
  }

  "a project of a compute" should "drop the compute when it is unread" in {
    val computed = comp(scan, ColumnExpr.Add(0, 1), "s")
    Optimize.simplify(proj(computed, Vector(0 -> "n"))) shouldBe proj(
      scan,
      Vector(0 -> "n"),
    )
  }

  it should "keep the compute when the project reads it" in {
    val computed = comp(scan, ColumnExpr.Add(0, 1), "s")
    val project = proj(computed, Vector(2 -> "s"))
    Optimize.simplify(project) shouldBe Rel.Project(
      scan,
      Vector(Expr.Call(ColumnExpr.Add(0, 1), Vector(Expr.Col(0), Expr.Col(1))) -> "s"),
    )
  }

  it should "drop a stacked unread compute" in {
    val first = comp(scan, ColumnExpr.Add(0, 1), "s")
    val second = comp(first, ColumnExpr.Add(0, 1), "t")
    Optimize.simplify(proj(second, Vector(0 -> "n"))) shouldBe proj(
      scan,
      Vector(0 -> "n"),
    )
  }

  "a project over a sorted compute" should "drop the compute and stay above the sort" in {
    val computed = comp(scan, ColumnExpr.Add(0, 1), "s")
    val inner = proj(computed, Vector(0 -> "n", 2 -> "s"))
    val sorted = Rel.Sort(inner, Vector(SortKey(0, descending = false)))
    Optimize.simplify(proj(sorted, Vector(0 -> "n"))) shouldBe canon(
      proj(
        Rel.Sort(proj(scan, Vector(0 -> "n")), Vector(SortKey(0, descending = false))),
        Vector(0 -> "n"),
      ),
    )
  }

  it should "keep the compute when the sort reads it" in {
    val computed = comp(scan, ColumnExpr.Add(0, 1), "s")
    val inner = proj(computed, Vector(0 -> "n", 2 -> "s"))
    val project =
      proj(Rel.Sort(inner, Vector(SortKey(1, descending = false))), Vector(0 -> "n"))
    val fused = Rel.Project(
      scan,
      Vector(
        Expr.Col(0) -> "n",
        Expr.Call(ColumnExpr.Add(0, 1), Vector(Expr.Col(0), Expr.Col(1))) -> "s",
      ),
    )
    Optimize.simplify(project) shouldBe
      proj(Rel.Sort(fused, Vector(SortKey(1, descending = false))), Vector(0 -> "n"))
  }

  it should "keep the compute when the outer project reads it" in {
    val computed = comp(scan, ColumnExpr.Add(0, 1), "s")
    val inner = proj(computed, Vector(0 -> "n", 2 -> "s"))
    val project =
      proj(Rel.Sort(inner, Vector(SortKey(0, descending = false))), Vector(1 -> "s"))
    val fused = Rel.Project(
      scan,
      Vector(
        Expr.Col(0) -> "n",
        Expr.Call(ColumnExpr.Add(0, 1), Vector(Expr.Col(0), Expr.Col(1))) -> "s",
      ),
    )
    Optimize.simplify(project) shouldBe
      proj(Rel.Sort(fused, Vector(SortKey(0, descending = false))), Vector(1 -> "s"))
  }

  "identical adjacent sorts" should "keep one sort" in {
    val keys = Vector(SortKey(0, descending = false))
    val stacked = Rel.Sort(Rel.Sort(scan, keys), keys)
    Optimize.simplify(stacked) shouldBe Rel.Sort(scan, keys)
  }

  it should "keep both sorts when the keys differ" in {
    val inner = Rel.Sort(scan, Vector(SortKey(0, descending = false)))
    val stacked = Rel.Sort(inner, Vector(SortKey(1, descending = false)))
    Optimize.simplify(stacked) shouldBe stacked
  }

  it should "keep both sorts when the direction differs" in {
    val inner = Rel.Sort(scan, Vector(SortKey(0, descending = false)))
    val stacked = Rel.Sort(inner, Vector(SortKey(0, descending = true)))
    Optimize.simplify(stacked) shouldBe stacked
  }

  it should "fuse after a filter moves under the inner sort" in {
    val keys = Vector(SortKey(0, descending = false))
    val stacked = Rel.Sort(Rel.Filter(Rel.Sort(scan, keys), column = 1, greater), keys)
    Optimize.simplify(stacked) shouldBe Rel.Sort(
      Rel.Filter(scan, column = 1, greater),
      keys,
    )
  }

  "adjacent distincts" should "keep one distinct" in {
    val stacked = Rel.Distinct(Rel.Distinct(scan))
    Optimize.simplify(stacked) shouldBe Rel.Distinct(scan)
  }

  it should "fuse after a filter moves under the inner distinct" in {
    val stacked = Rel.Distinct(Rel.Filter(Rel.Distinct(scan), column = 0, greater))
    Optimize.simplify(stacked) shouldBe Rel.Distinct(Rel.Filter(scan, column = 0, greater))
  }

  private val inner = Rel.Join(scan, right, JoinKey(0), JoinKey(0), None, outer = false)
  private val three = ColumnExpr.Lit(ColumnLiteral.Int32(3))

  "a filter on a computed left column of a join" should "reach the left side" in {
    // n / 3 <> 0 over the join: the literal and the divide move left, then the filter follows.
    val rel = Rel.Filter(
      comp(comp(inner, three, "three"), ColumnExpr.Div(0, 3), "q"),
      column = 4,
      greater,
    )
    val pushed = Optimize.simplify(rel)
    def joinLeft(r: Rel): Option[Rel] = r match
      case Rel.Project(input, _, None) => joinLeft(input)
      case Rel.Join(l, _, _, _, _, _, _, _) => Some(l)
      case _ => None
    // The literal folds into the divide; only the divide moves left.
    val divide =
      Expr.Call(ColumnExpr.Div(0, 1), Vector(Expr.Col(0), Expr.lit(ColumnLiteral.Int32(3))))
    joinLeft(pushed) shouldBe Some(
      Rel.Filter(
        Rel.Project(scan, Vector(Expr.Col(0) -> "n", Expr.Col(1) -> "m", divide -> "q")),
        2,
        greater,
      ),
    )
    WideFields.knownRel(pushed).map(_.map(_.name)) shouldBe Some(
      Vector("n", "m", "p", "three", "q"),
    )
  }

  "a divide by a column" should "stay above the join, because it can throw" in {
    val rel = comp(inner, ColumnExpr.Div(0, 1), "q")
    Optimize.simplify(rel) shouldBe rel
  }

  "a decimal compare" should "stay above the join, because a rescale can overflow" in {
    val decimals = Rel.Scan(
      Schema(
        Vector(
          ColumnField("n", ColumnKind.Int32),
          ColumnField("d", ColumnKind.Decimal(18, 0)),
          ColumnField("e", ColumnKind.Decimal(18, 2)),
        ),
      ),
    )
    val joined = Rel.Join(decimals, right, JoinKey(0), JoinKey(0), None, outer = false)
    val rel = comp(joined, ColumnExpr.Compare(CompareOp.Gt, 1, 2), "q")
    Optimize.simplify(rel) shouldBe rel
  }

  "a compute on the right of a left join" should "stay above the join" in {
    val left = Rel.Join(scan, right, JoinKey(0), JoinKey(0), None, outer = true)
    val rel = comp(left, ColumnExpr.IsNull(2), "q")
    Optimize.simplify(rel) shouldBe rel
  }

  "a compute on the right of an inner join" should "move to the right side" in {
    val rel = comp(inner, ColumnExpr.IsNull(2), "q")
    Optimize.simplify(rel) shouldBe
      Rel.Join(
        scan,
        comp(right, ColumnExpr.IsNull(1), "q"),
        JoinKey(0),
        JoinKey(0),
        None,
        false,
      )
  }

  "a throwing compute over a projected join" should "keep its place" in {
    val rel = comp(
      proj(inner, Vector(0 -> "n", 1 -> "m", 2 -> "p")),
      ColumnExpr.Div(0, 1),
      "q",
    )
    val divide = Expr.Call(ColumnExpr.Div(0, 1), Vector(Expr.Col(0), Expr.Col(1)))
    Optimize.simplify(rel) shouldBe Rel.Project(
      inner,
      Vector(Expr.Col(0) -> "n", Expr.Col(1) -> "m", Expr.Col(2) -> "p", divide -> "q"),
    )
  }

  "a group over an inner join" should "read only its columns through the join" in {
    val rel = Rel.Aggregate(inner, Vector(0), Vector(Measure.Sum(1)))
    Optimize.simplify(rel) shouldBe canon(
      Rel.Aggregate(
        proj(
          Rel.Join(scan, proj(right, Vector(0 -> "c0")), JoinKey(0), JoinKey(0), None, false),
          Vector(0 -> "n", 1 -> "m"),
        ),
        Vector(0),
        Vector(Measure.Sum(1)),
      ),
    )
  }

  "an opaque closure" should "be a barrier: no merge, push, limit move, or prune across it" in {
    val twice: Int => Int = _ * 2
    val opaque = Expr.Opaque(twice, Vector(Expr.Col(0)), ColumnKind.Int32, "apply$mcII$sp")
    val fields = Vector(ColumnField("n", ColumnKind.Int32), ColumnField("m", ColumnKind.Int32))
    val mapped = Rel.Project(scan, Vector(opaque -> "n"))
    val outer = proj(mapped, Vector(0 -> "a", 0 -> "b"))
    Optimize.simplify(outer) shouldBe outer
    val filtered = Rel.Filter(proj(mapped, Vector(0 -> "n")), column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Filter(mapped, 0, greater)
    Optimize.simplify(Rel.Limit(mapped, 3, 0)) shouldBe Rel.Limit(mapped, 3, 0)
    Optimize.simplify(Rel.Filter(mapped, 0, greater)) shouldBe Rel.Filter(mapped, 0, greater)
    Expr.kind(opaque, fields) shouldBe Some(ColumnKind.Int32)
    Pushable.safe(opaque, fields, None) shouldBe false
    Expr.opaque(Expr.Call(ColumnExpr.Add(0, 1), Vector(opaque, Expr.Col(1)))) shouldBe true
  }

  private val window = Rel.Window(
    scan,
    Vector(0),
    Vector(SortKey(1, descending = false)),
    Vector(WindowCall(WindowFn.RowNumber, "r")),
    WindowFrame.wholePartition,
  )

  "a filter on a window partition key" should "move below the window" in {
    Optimize.simplify(Rel.Filter(window, column = 0, greater)) shouldBe
      Rel.Window(
        Rel.Filter(scan, column = 0, greater),
        Vector(0),
        Vector(SortKey(1, descending = false)),
        Vector(WindowCall(WindowFn.RowNumber, "r")),
        WindowFrame.wholePartition,
      )
  }

  "a filter on another window column" should "stay above the window" in {
    val onKey = Rel.Filter(window, column = 1, greater)
    Optimize.simplify(onKey) shouldBe onKey
    val onCall = Rel.Filter(window, column = 2, greater)
    Optimize.simplify(onCall) shouldBe onCall
  }

  "a partition-key filter under another filter" should "still move below the window" in {
    val both = Rel.Filter(Rel.Filter(window, column = 1, greater), column = 0, greater)
    Optimize.simplify(both) shouldBe Rel.Filter(
      Rel.Window(
        Rel.Filter(scan, column = 0, greater),
        Vector(0),
        Vector(SortKey(1, descending = false)),
        Vector(WindowCall(WindowFn.RowNumber, "r")),
        WindowFrame.wholePartition,
      ),
      column = 1,
      greater,
    )
  }
