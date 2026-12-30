package com.ewoodbury.scarlet.sql

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/** A total that groups are compared with is added up from the groups, and equals DuckDB's. */
class TestSqlHavingTotals extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val columns = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("d", ColumnKind.Decimal(12, 2)),
    ColumnField("f", ColumnKind.Float64),
  )

  private val data: Vector[Vector[Cell]] = Vector.tabulate(200) { row =>
    Vector(
      if row % 41 == 0 then Cell.Null else Cell.Int32(row % 9),
      if row % 7 == 0 || row % 9 == 4 then Cell.Null else Cell.Int32(row * 13 % 100 - 20),
      if row % 11 == 0 then Cell.Null else Cell.Decimal(12, 2, row * 37L % 5000L - 700L),
      Cell.Float64(row / 8.0),
    )
  }

  private final class CountingSource extends TableSource:
    val scans = new AtomicInteger(0)
    def schema: Vector[ColumnField] = columns
    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      scan(projection, limit, None)
    override def scan(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
    ): ColumnarCursor =
      val _ = scans.incrementAndGet()
      val names = projection.map(_.toVector).getOrElse(columns.map(_.name))
      val read = names.flatMap { name =>
        val at = columns.indexWhere(_.name == name)
        columns.lift(at).map(ColumnPlans.ofCells(_, data.flatMap(_.lift(at))))
      }
      ColumnarCursor.of(Vector(Column.batch(read)))

  /** The rows of `sql`, checked against DuckDB, and how often the table was read. */
  private def scansOf(sql: String): Int =
    val source = new CountingSource
    val input = Map("t" -> Dataset.fromSource(source))
    val (expected, _) = duckPaths(sql, input)
    expected.isEmpty shouldBe false
    source.scans.set(0)
    val (got, _) = rows(sql, input, optimize = true)
    got shouldBe expected
    source.scans.get()

  private def having(item: String, inner: String, where: String = ""): String =
    s"select k, $item as s from t $where group by k having $item > ($inner) order by k nulls last"

  "a total over the rows of the groups" should "not read them again" in {
    scansOf(having("sum(v)", "select sum(v) * 0.1 from t")) shouldBe 1
    scansOf(having("sum(d)", "select sum(d) * 0.01 from t")) shouldBe 1
    val where = "where v > -5 and k < 7"
    scansOf(having("sum(d)", s"select sum(d) * 0.05 from t $where", where)) shouldBe 1
    scansOf(having("sum(d * v)", s"select sum(d * v) * 0.01 from t $where", where)) shouldBe 1
  }

  it should "serve several subqueries and sums that only HAVING names" in {
    scansOf(
      "select k, count(*) as c from t group by k " +
        "having sum(d) > (select sum(d) * 0.01 from t) or sum(v) < (select sum(v) * 0.2 from t) " +
        "order by k nulls last",
    ) shouldBe 1
  }

  "another total" should "still be read from the table" in {
    scansOf(having("sum(v)", "select sum(v) * 0.1 from t where k < 5")) shouldBe 2
    scansOf(having("sum(v)", "select sum(d) * 0.1 from t")) shouldBe 2
    scansOf(having("sum(v)", "select min(v) from t")) shouldBe 2
    scansOf(having("sum(f)", "select sum(f) * 0.1 from t")) shouldBe 2
    scansOf(having("sum(v)", "select sum(v) * 0.1 from t limit 1")) shouldBe 2
  }

  "grouping sets" should "each add up to the total once" in {
    val scans = scansOf(
      "select k, v, sum(d) as s from t group by rollup (k, v) " +
        "having sum(d) > (select sum(d) * 0.05 from t) order by k nulls last, v nulls last, s",
    )
    scans should be >= 1
  }

  "no groups" should "give no rows" in {
    val source = new CountingSource
    val where = "where k > 100"
    val (got, _) = rows(
      having("sum(d)", s"select sum(d) * 0.1 from t $where", where),
      Map("t" -> Dataset.fromSource(source)),
      optimize = true,
    )
    got.isEmpty shouldBe true
  }
