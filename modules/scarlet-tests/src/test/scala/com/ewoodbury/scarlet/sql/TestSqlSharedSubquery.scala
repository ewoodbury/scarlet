package com.ewoodbury.scarlet.sql

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/**
 * Structurally identical non-correlated subqueries run once: a repeated derived table, and a
 * derived table identical to a CTE body, scan the base table a single time. Correlated scalar
 * subqueries stay unshared, `EXPLAIN` executes nothing, and a second execution sees current data.
 */
class TestSqlSharedSubquery extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tableSchema = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
  )

  private final class CountingSource(data: Vector[Vector[Cell]]) extends TableSource:
    def schema: Vector[ColumnField] = tableSchema
    val scans = new AtomicInteger(0)
    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      scan(projection, limit, None)
    override def scan(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
    ): ColumnarCursor =
      val _ = scans.incrementAndGet()
      val names = projection.map(_.toVector).getOrElse(tableSchema.map(_.name))
      val fields = tableSchema.toArray
      val rowsData = data.map(_.toArray).toArray
      val columns = names.map { name =>
        val ordinal = tableSchema.indexWhere(_.name == name)
        ColumnPlans.ofCells(fields(ordinal), rowsData.map(row => row(ordinal)).toVector)
      }
      ColumnarCursor.of(Vector(Column.batch(columns)))

  private val data = Vector(
    Vector(Cell.Int32(1), Cell.Int32(10)),
    Vector(Cell.Int32(1), Cell.Int32(20)),
    Vector(Cell.Int32(2), Cell.Int32(30)),
    Vector(Cell.Int32(3), Cell.Int32(40)),
  )

  private val agg = "(select k, sum(v) as s from t group by k)"

  private def runCounted(sql: String): (List[Vector[Cell]], Int) =
    val source = new CountingSource(data)
    val (result, _) = rows(sql, Map("t" -> Dataset.fromSource(source)), optimize = true)
    (result, source.scans.get())

  private val aggRows = List(
    Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int64(30)),
    Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int64(30)),
    Vector(Cell.Int32(3), Cell.Int64(40), Cell.Int64(40)),
  )

  "identical derived subqueries" should "scan the base table once" in {
    val (rows, scans) = runCounted(
      s"select a.x, a.sx, b.sy from $agg a(x, sx) join $agg b(y, sy) on a.x = b.y order by a.x",
    )
    rows.shouldBe(aggRows)
    scans.shouldBe(1)
  }

  "a derived table identical to a CTE body" should "scan the base table once" in {
    val (rows, scans) = runCounted(
      s"with agg as $agg select c.k, c.s, a.s from agg c join $agg a on a.k = c.k order by c.k",
    )
    rows.shouldBe(aggRows)
    scans.shouldBe(1)
  }

  "a correlated exists" should "keep its per-row result" in {
    val source = new CountingSource(data)
    val (result, _) = rows(
      "select k, v from t where exists (select 1 from t u where u.k = t.k and u.v > 15) " +
        "and exists (select 1 from t u where u.k = t.k and u.v > 25) order by k, v",
      Map("t" -> Dataset.fromSource(source)),
      optimize = true,
    )
    result.shouldBe(
      List(
        Vector(Cell.Int32(2), Cell.Int32(30)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
      ),
    )
  }

  "identical scalar subqueries in a predicate" should "scan the base table once for the scalar" in {
    val (rows, scans) = runCounted(
      "select k, v from t where v >= (select min(v) from t) and v <= (select min(v) from t) + 25 order by k, v",
    )
    rows.shouldBe(
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int32(30)),
      ),
    )
    // One scan for the shared scalar, one for the outer table.
    scans.shouldBe(2)
  }

  "identical scalar subqueries in the select list" should "scan the base table once for the scalar" in {
    val (rows, scans) = runCounted(
      "select k, (select max(v) from t) as hi, (select max(v) from t) as hi2 from t order by k, v",
    )
    rows.shouldBe(
      List(
        Vector(Cell.Int32(1), Cell.Int64(40), Cell.Int64(40)),
        Vector(Cell.Int32(1), Cell.Int64(40), Cell.Int64(40)),
        Vector(Cell.Int32(2), Cell.Int64(40), Cell.Int64(40)),
        Vector(Cell.Int32(3), Cell.Int64(40), Cell.Int64(40)),
      ),
    )
    scans.shouldBe(2)
  }

  "a scalar subquery shadowed by a CTE" should "resolve against the CTE in the outer query" in {
    val (rows, _) = runCounted(
      "with t as (select k, v + 180 as v, (select min(v) from t) as dummy from t where v > 15) " +
        "select k, v, (select min(v) from t) as m from t order by k",
    )
    rows.shouldBe(
      List(
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Int64(200)),
        Vector(Cell.Int32(2), Cell.Int32(210), Cell.Int64(200)),
        Vector(Cell.Int32(3), Cell.Int32(220), Cell.Int64(200)),
      ),
    )
  }

  "a scalar subquery in a WHERE shadowed by a CTE" should "resolve against the CTE in the outer query" in {
    val (rows, _) = runCounted(
      "with t as (select k, v + 180 as v from t where v > (select min(v) from t)) " +
        "select k, v from t where v > (select min(v) from t) order by k",
    )
    // The body keeps v > 10, so the CTE min is 200 and the outer filter keeps 210 and 220.
    rows.shouldBe(
      List(
        Vector(Cell.Int32(2), Cell.Int32(210)),
        Vector(Cell.Int32(3), Cell.Int32(220)),
      ),
    )
  }

  "EXPLAIN of identical subqueries" should "execute no scan" in {
    val source = new CountingSource(data)
    val _ = Sql.explain(
      s"select a.k from $agg a join $agg b on a.k = b.k",
      Map("t" -> Dataset.fromSource(source)),
    )
    source.scans.get().shouldBe(0)
  }

  "a second execution" should "see current data" in {
    val first = new CountingSource(data)
    val (firstRows, _) = rows(
      s"select a.k from $agg a join $agg b on a.k = b.k order by a.k",
      Map("t" -> Dataset.fromSource(first)),
      optimize = true,
    )
    firstRows.shouldBe(List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3))))
    val second = new CountingSource(Vector(Vector(Cell.Int32(9), Cell.Int32(99))))
    val (rows2, _) = rows(
      s"select a.k from $agg a join $agg b on a.k = b.k order by a.k",
      Map("t" -> Dataset.fromSource(second)),
      optimize = true,
    )
    rows2.shouldBe(List(Vector(Cell.Int32(9))))
  }
