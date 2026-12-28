package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Measure, WideInput}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A distinct count run as two groups gives the one-group answer. */
final class TestDistinctGroup extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, rows: Int, kind: ColumnKind)(next: Int => Cell): WideInput =
    WideInput.ofCells(ColumnField(name, kind), Vector.tabulate(rows)(next))

  private def tables(seed: Int, rows: Int, values: Int): Map[String, Dataset[Row]] =
    val random = new scala.util.Random(seed)
    def maybe(cell: => Cell): Cell = if random.nextInt(9) == 0 then Cell.Null else cell
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          input("k", rows, ColumnKind.Int32)(_ => maybe(Cell.Int32(random.nextInt(12)))),
          input("w", rows, ColumnKind.Utf8)(_ => maybe(Cell.Utf8("w" * random.nextInt(5)))),
          input("x", rows, ColumnKind.Int64)(_ =>
            maybe(Cell.Int64(random.nextInt(values).toLong - 5)),
          ),
          input("s", rows, ColumnKind.Utf8)(_ => maybe(Cell.Utf8("s" + random.nextInt(values)))),
          input("v", rows, ColumnKind.Int64)(row => maybe(Cell.Int64(row.toLong % 101 - 50))),
          input("gone", rows, ColumnKind.Int64)(_ => Cell.Null),
        ),
        4,
      ),
    )

  private val queries = Vector(
    "select k, count(distinct x) as u from t group by k order by k",
    "select w, count(distinct s) as u from t group by w order by w",
    "select k, w, count(distinct x) as u from t group by k, w order by k, w",
    "select k, count(distinct gone) as u, count(*) as c from t group by k order by k",
    """select k, sum(v) as a, count(*) as c, min(v) as lo, max(v) as hi, count(v) as n,
      |count(distinct x) as u from t group by k order by k""".stripMargin,
    """select k, count(distinct x) as u, min(x) as lo, max(x) as hi, sum(x) as total
      |from t group by k order by k""".stripMargin,
    """select w, count(distinct s) as u, min(s) as lo, max(w) as hi, max(v) as top
      |from t where v > -20 group by w order by w""".stripMargin,
    "select k, count(distinct x) as u from t where v > 1000 group by k order by k",
    """select k, count(distinct x) as u from t group by k
      |having u > 3 and count(*) > 10 order by u desc, k""".stripMargin,
  )

  private def global(sql: String, input: Map[String, Dataset[Row]]): String =
    Sql.run(sql, input) match
      case QueryResult.Value(value, _) => value.mkString
      case QueryResult.Rows(rows) => rows.collect().mkString

  for (seed, rows, values) <- Vector((1, 900, 30), (2, 20000, 9000), (3, 5, 3)) do
    s"Distinct counts over $rows rows" should "match DuckDB" in {
      val input = tables(seed, rows, values)
      queries.foreach(sql => withClue(sql)(duckPaths(sql, input)))
    }

    it should "count one whole column like the row path" in {
      val input = tables(seed, rows, values)
      val saved = EngineConfig.get
      Vector("x", "s", "k", "gone").foreach { name =>
        val sql = s"select count(distinct $name) from t"
        val columnar = global(sql, input)
        EngineConfig.set(saved.copy(columnarExecution = false))
        val oracle =
          try global(sql, input)
          finally EngineConfig.set(saved)
        withClue(sql)(assert(columnar == oracle))
      }
    }

  "A grouped distinct count" should "lower to two groups" in {
    val scan = PhysicalOp.Scan(PhysicalOp.Kind.Columns, Vector.empty)
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("x", ColumnKind.Int64),
      ColumnField("v", ColumnKind.Int64),
    )
    def staged(measures: Measure*): Boolean =
      DistinctGroup.lower(scan, fields, Vector(0), measures.toVector).isDefined
    assert(staged(Measure.Distinct(1)))
    assert(staged(Measure.Sum(2), Measure.Distinct(1), Measure.Min(1)))
    // The value is the key, two values are counted, or nothing is.
    assert(!staged(Measure.Distinct(0)))
    assert(!staged(Measure.Distinct(1), Measure.Distinct(2)))
    assert(!staged(Measure.Sum(2)))
  }
