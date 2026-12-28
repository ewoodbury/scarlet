package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/** Integer averages sum integers, so they are exact, split across workers, and match DuckDB. */
final class TestIntegerAverageLead extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def table(rows: Int, wide: Boolean): Map[String, Dataset[Row]] =
    val random = new scala.util.Random(11)
    def cells(kind: ColumnKind)(next: Int => Cell): (ColumnKind, Vector[Cell]) =
      kind -> Vector.tabulate(rows)(next)
    def input(name: String, column: (ColumnKind, Vector[Cell])): WideInput =
      WideInput.ofCells(ColumnField(name, column._1), column._2)
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          input("k", cells(ColumnKind.Int32)(row => Cell.Int32(row % 7))),
          input(
            "i",
            cells(ColumnKind.Int32)(row =>
              if row % 7 == 3 || row % 5 == 0 then Cell.Null else Cell.Int32(random.nextInt()),
            ),
          ),
          input(
            "l",
            cells(ColumnKind.Int64)(row =>
              if row % 7 == 3 || row % 11 == 0 then Cell.Null
              else if wide then Cell.Int64(random.nextLong())
              else Cell.Int64(random.nextInt(2001).toLong - 1000L),
            ),
          ),
        ),
        3,
      ),
    )

  private val queries = Vector(
    "SELECT avg(i), avg(l), count(*) FROM t",
    "SELECT k, avg(i) AS a, avg(l) AS b, sum(k) AS s, count(l) AS c FROM t GROUP BY k ORDER BY k",
    "SELECT k, avg(l) AS a, min(l) AS lo, max(l) AS hi FROM t GROUP BY k ORDER BY k",
    "SELECT k, count(*) AS c FROM t GROUP BY k HAVING count(l) > 1 ORDER BY k",
    "SELECT avg(l) AS a FROM t WHERE l IS NULL",
  )

  private def rowsOf(sql: String, input: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    rows(sql, input, optimize = true)._1

  for (rows, wide) <- Vector((0, false), (40, false), (9000, false)) do
    s"An integer average of $rows rows" should "match DuckDB on every path" in {
      queries.foreach { sql =>
        val input = table(rows, wide)
        withClue(s"$sql ${rowsOf(sql, input)} ${DuckConformance.query(sql, input)}") {
          duckPaths(sql, input)
        }
      }
    }

  "A long average" should "stay within one rounding of the exact mean past 2^53" in {
    val rows = 9000
    val input = table(rows, wide = true)
    val (found, _) = samePaths("SELECT k, avg(l) AS a FROM t GROUP BY k ORDER BY k", input)
    val exact = DuckConformance.query("SELECT k, avg(l) AS a FROM t GROUP BY k ORDER BY k", input)
    found.length shouldBe exact.length
    found.zip(exact).foreach {
      case (Vector(k1, Cell.Null), Vector(k2, Cell.Null)) => k1 shouldBe k2
      case (Vector(k1, Cell.Float64(got)), Vector(k2, Cell.Float64(want))) =>
        k1 shouldBe k2
        got shouldBe want +- (2 * math.ulp(want))
      case other => fail(s"unexpected rows $other")
    }
  }

  "A count of a column" should "not take the present count of an average ahead of it" in {
    val input = table(400, wide = false)
    Vector(
      "SELECT k, avg(i) AS a, count(l) AS c, count(i) AS d FROM t GROUP BY k ORDER BY k",
      "SELECT k, count(l) AS c, avg(i) AS a, count(l) AS d FROM t GROUP BY k ORDER BY k",
      "SELECT avg(i) AS a, count(l) AS c, count(*) AS n FROM t",
    ).foreach(sql => withClue(sql)(duckPaths(sql, input)))
  }
