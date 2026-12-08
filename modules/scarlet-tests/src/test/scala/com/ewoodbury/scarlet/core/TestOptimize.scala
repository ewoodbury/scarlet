package com.ewoodbury.scarlet.core

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.BatchFold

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
  private val greater = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0))
  private val eqNull = ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32(0))

  "a filter of a project" should "filter the source column" in {
    val project = Rel.Project(scan, Vector(0 -> "n", 1 -> "m"))
    val filtered = Rel.Filter(project, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Project(
      Rel.Filter(scan, column = 0, greater),
      Vector(0 -> "n", 1 -> "m"),
    )
  }

  "a filter of a reordered project" should "filter the remapped source column" in {
    val project = Rel.Project(scan, Vector(1 -> "m", 0 -> "n"))
    val filtered = Rel.Filter(project, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Project(
      Rel.Filter(scan, column = 1, greater),
      Vector(1 -> "m", 0 -> "n"),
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

  "a project of a filtered project" should "drop the unread inner column" in {
    val inner = Rel.Project(scan, Vector(0 -> "n", 1 -> "m"))
    val filtered = Rel.Filter(inner, column = 0, greater)
    val outer = Rel.Project(filtered, Vector(0 -> "n"))
    Optimize.simplify(outer) shouldBe Rel.Project(
      Rel.Project(Rel.Filter(scan, column = 0, greater), Vector(0 -> "n")),
      Vector(0 -> "n"),
    )
  }

  "a reordered nested project" should "keep only the unread-dropped inner column" in {
    val inner = Rel.Project(scan, Vector(0 -> "n", 1 -> "m"))
    val outer = Rel.Project(inner, Vector(1 -> "m"))
    Optimize.simplify(outer) shouldBe Rel.Project(
      Rel.Project(scan, Vector(1 -> "m")),
      Vector(0 -> "m"),
    )
  }

  "a filter of a join" should "filter the left source column" in {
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
      right,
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

  "a filter of a left join" should "filter the left source column" in {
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
      right,
      JoinKey(0),
      JoinKey(0),
      broadcast = None,
      outer = true,
    )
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
    val project = Rel.Project(join, Vector(0 -> "n", 2 -> "p"))
    Optimize.simplify(project) shouldBe Rel.Project(
      Rel.Join(
        Rel.Project(scan, Vector(0 -> "c0")),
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
    val project = Rel.Project(join, Vector(0 -> "n", 1 -> "m"))
    Optimize.simplify(project) shouldBe Rel.Project(
      Rel.Join(
        scan,
        Rel.Project(right, Vector(0 -> "c0")),
        JoinKey(0),
        JoinKey(0),
        broadcast = None,
        outer = false,
      ),
      Vector(0 -> "n", 1 -> "m"),
    )
  }

  "a compute of two literals" should "fold to one literal" in {
    val withLeft = Rel.Compute(scan, ColumnExpr.Lit(ColumnLiteral.Int32(1)), "a")
    val withRight = Rel.Compute(withLeft, ColumnExpr.Lit(ColumnLiteral.Int32(2)), "b")
    val sum = Rel.Compute(withRight, ColumnExpr.Add(2, 3), "n")
    Optimize.simplify(sum) shouldBe Rel.Compute(
      withRight,
      ColumnExpr.Lit(ColumnLiteral.Int32(3)),
      "n",
    )
  }

  "a filter of a compute" should "filter a source column under the compute" in {
    val computed = Rel.Compute(scan, ColumnExpr.Add(0, 1), "s")
    val filtered = Rel.Filter(computed, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Compute(
      Rel.Filter(scan, column = 0, greater),
      ColumnExpr.Add(0, 1),
      "s",
    )
  }

  "a filter of a stacked compute" should "filter a source column under both computes" in {
    val inner = Rel.Compute(scan, ColumnExpr.Add(0, 1), "s")
    val outer = Rel.Compute(inner, ColumnExpr.Add(2, 1), "t")
    val filtered = Rel.Filter(outer, column = 0, greater)
    Optimize.simplify(filtered) shouldBe Rel.Compute(
      Rel.Compute(Rel.Filter(scan, column = 0, greater), ColumnExpr.Add(0, 1), "s"),
      ColumnExpr.Add(2, 1),
      "t",
    )
  }

  "a filter of a computed column" should "stay above the compute" in {
    val computed = Rel.Compute(scan, ColumnExpr.Add(0, 1), "s")
    val filtered = Rel.Filter(computed, column = 2, greater)
    Optimize.simplify(filtered) shouldBe filtered
  }

  "a true filter of a literal" should "drop the filter" in {
    val flag = Rel.Compute(scan, ColumnExpr.Lit(ColumnLiteral.Bool(true)), "ok")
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
    val flag = Rel.Compute(scan, ColumnExpr.Lit(ColumnLiteral.Bool(false)), "ok")
    val filtered =
      Rel.Filter(flag, column = 2, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    Optimize.simplify(filtered) shouldBe filtered
  }

  "a limit of a project" should "limit the input, including a skip" in {
    val project = Rel.Project(scan, Vector(0 -> "n", 1 -> "m"))
    val limited = Rel.Limit(project, count = 2, skip = 1)
    Optimize.simplify(limited) shouldBe Rel.Project(
      Rel.Limit(scan, count = 2, skip = 1),
      Vector(0 -> "n", 1 -> "m"),
    )
  }

  "a limit of a compute" should "limit the input" in {
    val computed = Rel.Compute(scan, ColumnExpr.Add(0, 1), "s")
    val limited = Rel.Limit(computed, count = 3, skip = 0)
    Optimize.simplify(limited) shouldBe Rel.Compute(
      Rel.Limit(scan, count = 3, skip = 0),
      ColumnExpr.Add(0, 1),
      "s",
    )
  }

  "a limit of a project over a sort" should "keep the limit above the sort" in {
    val sorted = Rel.Sort(scan, Vector(SortKey(0, descending = false)))
    val project = Rel.Project(sorted, Vector(0 -> "n"))
    val limited = Rel.Limit(project, count = 2, skip = 0)
    Optimize.simplify(limited) shouldBe Rel.Project(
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
    Optimize.simplify(Rel.Project(Rel.Union(scan, right), spec)) shouldBe Rel.Union(
      Rel.Project(scan, spec),
      Rel.Project(right, spec),
    )
  }

  "a project of a distinct union" should "stay above the distinct" in {
    val spec = Vector((1, "b"))
    val distinct = Rel.Project(Rel.Distinct(Rel.Union(scan, right)), spec)
    Optimize.simplify(distinct) shouldBe distinct
  }

  "a project of an intersect or an except" should "stay above it" in {
    val spec = Vector((1, "b"))
    List(false, true).foreach { all =>
      val intersect = Rel.Project(Rel.Intersect(scan, right, all), spec)
      val except = Rel.Project(Rel.Except(scan, right, all), spec)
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
    Optimize.simplify(Rel.Project(sorted, spec)) shouldBe Rel.Sort(
      Rel.Union(Rel.Project(scan, spec), Rel.Project(right, spec)),
      Vector(SortKey(0, descending = true)),
    )
  }

  it should "stay above the sort when it drops a sort key" in {
    val sorted = Rel.Sort(Rel.Union(scan, right), Vector(SortKey(1, descending = false)))
    val project = Rel.Project(sorted, Vector(0 -> "n"))
    Optimize.simplify(project) shouldBe project
  }

  "a project over a sorted scan" should "stay above the sort" in {
    val project =
      Rel.Project(Rel.Sort(scan, Vector(SortKey(0, descending = false))), Vector(0 -> "n"))
    Optimize.simplify(project) shouldBe project
  }

  "a project over a sorted distinct union" should "stay above the sort" in {
    val sorted =
      Rel.Sort(Rel.Distinct(Rel.Union(scan, right)), Vector(SortKey(0, descending = false)))
    val project = Rel.Project(sorted, Vector(0 -> "n"))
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
    Optimize.simplify(Rel.Project(sorted, Vector(2 -> "p"))) shouldBe Rel.Sort(
      Rel.Project(
        Rel.Join(
          Rel.Project(scan, Vector(0 -> "c0")),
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
      Rel.Project(Rel.Sort(join, Vector(SortKey(2, descending = false))), Vector(0 -> "n"))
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
    val project = Rel.Project(inner, Vector(0 -> "n"))
    Optimize.simplify(Rel.Limit(project, count = 3, skip = 0)) shouldBe Rel.Project(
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
    val computed = Rel.Compute(scan, ColumnExpr.Add(0, 1), "s")
    Optimize.simplify(Rel.Project(computed, Vector(0 -> "n"))) shouldBe Rel.Project(
      scan,
      Vector(0 -> "n"),
    )
  }

  it should "keep the compute when the project reads it" in {
    val computed = Rel.Compute(scan, ColumnExpr.Add(0, 1), "s")
    val project = Rel.Project(computed, Vector(2 -> "s"))
    Optimize.simplify(project) shouldBe project
  }

  it should "drop a stacked unread compute" in {
    val first = Rel.Compute(scan, ColumnExpr.Add(0, 1), "s")
    val second = Rel.Compute(first, ColumnExpr.Add(0, 1), "t")
    Optimize.simplify(Rel.Project(second, Vector(0 -> "n"))) shouldBe Rel.Project(
      scan,
      Vector(0 -> "n"),
    )
  }

  "a project over a sorted compute" should "drop the compute and stay above the sort" in {
    val computed = Rel.Compute(scan, ColumnExpr.Add(0, 1), "s")
    val inner = Rel.Project(computed, Vector(0 -> "n", 2 -> "s"))
    val sorted = Rel.Sort(inner, Vector(SortKey(0, descending = false)))
    Optimize.simplify(Rel.Project(sorted, Vector(0 -> "n"))) shouldBe Rel.Project(
      Rel.Sort(Rel.Project(scan, Vector(0 -> "n")), Vector(SortKey(0, descending = false))),
      Vector(0 -> "n"),
    )
  }

  it should "keep the compute when the sort reads it" in {
    val computed = Rel.Compute(scan, ColumnExpr.Add(0, 1), "s")
    val inner = Rel.Project(computed, Vector(0 -> "n", 2 -> "s"))
    val project =
      Rel.Project(Rel.Sort(inner, Vector(SortKey(1, descending = false))), Vector(0 -> "n"))
    Optimize.simplify(project) shouldBe project
  }

  it should "keep the compute when the outer project reads it" in {
    val computed = Rel.Compute(scan, ColumnExpr.Add(0, 1), "s")
    val inner = Rel.Project(computed, Vector(0 -> "n", 2 -> "s"))
    val project =
      Rel.Project(Rel.Sort(inner, Vector(SortKey(0, descending = false))), Vector(1 -> "s"))
    Optimize.simplify(project) shouldBe project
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
      Rel.Compute(Rel.Compute(inner, three, "three"), ColumnExpr.Div(0, 3), "q"),
      column = 4,
      greater,
    )
    val pushed = Optimize.simplify(rel)
    def joinLeft(r: Rel): Option[Rel] = r match
      case Rel.Project(input, _) => joinLeft(input)
      case Rel.Join(l, _, _, _, _, _) => Some(l)
      case _ => None
    joinLeft(pushed) shouldBe Some(
      Rel.Filter(
        Rel.Compute(Rel.Compute(scan, three, "three"), ColumnExpr.Div(0, 2), "q"),
        3,
        greater,
      ),
    )
    WideFields.knownRel(pushed).map(_.map(_.name)) shouldBe Some(
      Vector("n", "m", "p", "three", "q"),
    )
  }

  "a divide by a column" should "stay above the join, because it can throw" in {
    val rel = Rel.Compute(inner, ColumnExpr.Div(0, 1), "q")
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
    val rel = Rel.Compute(joined, ColumnExpr.Compare(CompareOp.Gt, 1, 2), "q")
    Optimize.simplify(rel) shouldBe rel
  }

  "a compute on the right of a left join" should "stay above the join" in {
    val left = Rel.Join(scan, right, JoinKey(0), JoinKey(0), None, outer = true)
    val rel = Rel.Compute(left, ColumnExpr.IsNull(2), "q")
    Optimize.simplify(rel) shouldBe rel
  }

  "a compute on the right of an inner join" should "move to the right side" in {
    val rel = Rel.Compute(inner, ColumnExpr.IsNull(2), "q")
    Optimize.simplify(rel) shouldBe
      Rel.Join(
        scan,
        Rel.Compute(right, ColumnExpr.IsNull(1), "q"),
        JoinKey(0),
        JoinKey(0),
        None,
        false,
      )
  }

  "a throwing compute over a projected join" should "keep its place" in {
    val rel = Rel.Compute(
      Rel.Project(inner, Vector(0 -> "n", 1 -> "m", 2 -> "p")),
      ColumnExpr.Div(0, 1),
      "q",
    )
    Optimize.simplify(rel) shouldBe rel
  }

  "a group over an inner join" should "read only its columns through the join" in {
    val rel = Rel.Aggregate(inner, Vector(0), Vector(Measure.Sum(1)))
    Optimize.simplify(rel) shouldBe Rel.Aggregate(
      Rel.Project(
        Rel.Join(scan, Rel.Project(right, Vector(0 -> "c0")), JoinKey(0), JoinKey(0), None, false),
        Vector(0 -> "n", 1 -> "m"),
      ),
      Vector(0),
      Vector(Measure.Sum(1)),
    )
  }
