package com.ewoodbury.scarlet.execution
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Static filters pushed below a join or union reach each scan independently. */
class TestTableScanPerScanPushdown extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Int32),
    ColumnField("c", ColumnKind.Int32),
  )

  private def source(): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = TestTableScanPerScanPushdown.this.schema

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
        val ids = (1 to 3).toArray
        val columns = names.map {
          case "a" => Column.int32("a", ids)
          case "b" => Column.int32("b", ids.map(_ * 10))
          case "c" => Column.int32("c", ids.map(_ * 100))
          case other => throw new IllegalArgumentException(s"column $other is not in the table")
        }
        ColumnarCursor.of(Vector(Column.batch(columns)))

  private val tables = Map(
    "t" -> Dataset.fromSource(source()),
    "u" -> Dataset.fromSource(source()),
  )

  private def scanPredicates(explained: String): Vector[String] =
    explained.linesIterator.toVector.collect {
      case line if line.trim.startsWith("predicates:") => line.trim
    }

  "per-scan predicate pushdown" should "push a left-side filter into the left scan only" in {
    val explained = Sql.explain(
      "select x.b from t as x join u as y on x.a = y.a where x.b > 15",
      tables,
    )
    scanPredicates(explained) shouldBe Vector("predicates: b > 15", "predicates: none")
  }

  it should "push a right-side filter into the right scan only" in {
    val explained = Sql.explain(
      "select x.b from t as x join u as y on x.a = y.a where y.c > 150",
      tables,
    )
    scanPredicates(explained) shouldBe Vector("predicates: none", "predicates: c > 150")
  }

  it should "not push a right-side filter past a left join" in {
    val explained = Sql.explain(
      "select x.b from t as x left join u as y on x.a = y.a where y.c > 150",
      tables,
    )
    scanPredicates(explained) shouldBe Vector("predicates: none", "predicates: none")
  }

  it should "push a three-branch OR of AND clauses into each scan" in {
    val explained = Sql.explain(
      "select x.a from t as x join u as y on x.a = y.a " +
        "where (x.a > 10 and x.b < 30 and y.c > 100) or (x.a > 20 and x.b < 25 and y.c > 200) " +
        "or (x.a > 5 and x.b < 40 and y.c > 300)",
      tables,
    )
    val Vector(left, right) = scanPredicates(explained)
    left should include("a > 10")
    left should include("a > 20")
    left should include("a > 5")
    left should not include "c >"
    right should include("c > 100")
    right should include("c > 200")
    right should include("c > 300")
    right should not include "a >"
  }

  it should "not push an OR with a branch unconstrained on the scan" in {
    val explained = Sql.explain(
      "select x.a from t as x join u as y on x.a = y.a where (x.a > 10 and y.c > 100) or y.c > 200",
      tables,
    )
    // The left scan has a branch with no constraint, so it gets nothing; the right scan sees a
    // constraint in both branches, so the disjunction of the two is a necessary condition.
    scanPredicates(explained) shouldBe Vector("predicates: none", "predicates: (c > 100 OR c > 200)")
  }

  it should "push a computed OR over one scan and keep literal-on-left comparisons" in {
    val explained =
      Sql.explain("select a from t where (10 < a and b > 15) or (20 < a and b > 25)", tables)
    val Vector(predicate) = scanPredicates(explained)
    predicate should include("a > 10")
    predicate should include("a > 20")
    predicate should include("b > 15")
  }

  it should "push IS NULL and IS NOT NULL from a computed condition" in {
    val explained =
      Sql.explain("select a from t where (a is null or b > 15) and c is not null", tables)
    val Vector(predicate) = scanPredicates(explained)
    predicate should include("a IS NULL")
    predicate should include("c IS NOT NULL")
  }

  it should "push filters into both union arms" in {
    val explained = Sql.explain(
      "select a from t where b > 15 union all select a from u where c > 150",
      tables,
    )
    scanPredicates(explained) shouldBe Vector("predicates: b > 15", "predicates: c > 150")
  }

  it should "push filters below an aggregate over a join into each scan" in {
    val explained = Sql.explain(
      "select x.a, count(*) from t as x join u as y on x.a = y.a where x.b > 15 and y.c > 150 group by x.a",
      tables,
    )
    scanPredicates(explained) shouldBe Vector("predicates: b > 15", "predicates: c > 150")
  }

  it should "push a filter below a plain aggregate into its scan" in {
    val explained = Sql.explain("select count(*) from t where b > 15", tables)
    scanPredicates(explained) shouldBe Vector("predicates: b > 15")
  }

  it should "keep join results correct with pushed filters" in {
    Sql.run(
      "select x.b from t as x join u as y on x.a = y.a where x.b > 15 order by x.b",
      tables,
    ) match
      case QueryResult.Rows(rows) =>
        rows.collect().toVector.map {
          case Row(_, Vector(Cell.Int32(b))) => b
          case other => fail(s"unexpected row $other")
        } shouldBe Vector(20, 30)
      case QueryResult.Value(value, _) => fail(s"expected rows, got $value")
  }
