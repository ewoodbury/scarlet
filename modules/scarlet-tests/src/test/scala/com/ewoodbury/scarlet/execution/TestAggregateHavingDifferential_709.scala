package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Cell, ColumnKind, Row, ScarletUserFailure}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Differential tests against DuckDB for grouped and global aggregates with NULLs, HAVING, empty
 * input, several aggregates per group, and grouped overflow. Every query runs through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and DuckDB on the same tables,
 * with a deterministic `ORDER BY` so row order is part of the comparison. Global aggregates return
 * [[QueryResult.Value]] rather than rows, so those go through [[scalarAgree]] instead.
 */
import DifferentialFixtures.input

final class TestAggregateHavingDifferential_709
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private val g: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(3),
            ),
          ),
          input(
            "i",
            ColumnKind.Int32,
            Vector(Cell.Int32(10), Cell.Null, Cell.Int32(20), Cell.Int32(30), Cell.Null, Cell.Null),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(100L),
              Cell.Int64(200L),
              Cell.Null,
              Cell.Int64(400L),
              Cell.Null,
              Cell.Null,
            ),
          ),
          input(
            "a",
            ColumnKind.Decimal(10, 2),
            Vector(
              Cell.Decimal(10, 2, 150L),
              Cell.Decimal(10, 2, 250L),
              Cell.Null,
              Cell.Decimal(10, 2, 50L),
              Cell.Null,
              Cell.Null,
            ),
          ),
          input(
            "f",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(1.5),
              Cell.Null,
              Cell.Float64(2.5),
              Cell.Float64(3.5),
              Cell.Null,
              Cell.Null,
            ),
          ),
          input(
            "s",
            ColumnKind.Utf8,
            Vector(Cell.Utf8("b"), Cell.Utf8("a"), Cell.Null, Cell.Utf8("c"), Cell.Null, Cell.Null),
          ),
          input(
            "d",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(19723),
              Cell.Int32(19782),
              Cell.Null,
              Cell.Int32(19783),
              Cell.Null,
              Cell.Null,
            ),
          ),
        ),
        2,
      ),
    )

  private val empty: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          input("k", ColumnKind.Int32, Vector.empty),
          input("i", ColumnKind.Int32, Vector.empty),
          input("j", ColumnKind.Int64, Vector.empty),
          input("a", ColumnKind.Decimal(10, 2), Vector.empty),
          input("f", ColumnKind.Float64, Vector.empty),
          input("s", ColumnKind.Utf8, Vector.empty),
          input("d", ColumnKind.Int32, Vector.empty),
        ),
        2,
      ),
    )

  private val joined: Map[String, Dataset[Row]] =
    Map(
      "parts" -> DatasetPlans.ofColumns(
        Vector(
          input("pid", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2))),
          input("label", ColumnKind.Utf8, Vector(Cell.Utf8("a"), Cell.Utf8("b"))),
        ),
        2,
      ),
      "orders" -> DatasetPlans.ofColumns(
        Vector(
          input("oid", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3))),
          input("pid", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(2))),
          input("amt", ColumnKind.Int32, Vector(Cell.Int32(10), Cell.Null, Cell.Int32(30))),
        ),
        2,
      ),
    )

  private def agree(sql: String, input: Map[String, Dataset[Row]]): Unit =
    duckPaths(sql, input, dates = Set("d"))

  /**
   * Global aggregates return [[QueryResult.Value]] (or `Rows` with no rows for a NULL text/string
   * MIN over empty input); compare columnar, row, and DuckDB, with NULL on both sides counting as
   * agreement.
   */
  private def scalarAgree(sql: String, input: Map[String, Dataset[Row]]): Unit =
    def scalar(columnar: Boolean): Option[Long] =
      EngineConfig.set(EngineConfig.get.copy(columnarExecution = columnar))
      Sql.run(sql, input) match
        case QueryResult.Value(value, _) => value
        case QueryResult.Rows(rows) =>
          if (rows.collect().isEmpty) then None
          else fail(s"expected a scalar value for $sql")
    val columnar = scalar(true)
    scalar(false) shouldBe columnar
    val fromDuck = DuckConformance.query(sql, input, Set("d"))
    fromDuck.size shouldBe 1
    fromDuck.headOption match
      case Some(Vector(Cell.Null)) =>
        assert(columnar.isEmpty, s"expected NULL from Scarlet, got $columnar")
      case Some(Vector(cell)) =>
        val expected = cell match
          case Cell.Int64(value) => Some(value)
          case Cell.Int32(value) => Some(value.toLong)
          case Cell.Decimal(_, _, value) => Some(value)
          case other => fail(s"unexpected DuckDB scalar $other")
        columnar shouldBe expected
      case other => fail(s"expected a DuckDB scalar, got $other")

  "grouped aggregates" should "agree with DuckDB, including the all-null group" in {
    agree(
      "SELECT k, COUNT(*) AS c, COUNT(i) AS ci, COUNT(j) AS cj FROM g GROUP BY k ORDER BY k",
      g,
    )
    agree(
      "SELECT k, SUM(i) AS si, SUM(j) AS sj, SUM(a) AS sa, SUM(f) AS sf FROM g GROUP BY k ORDER BY k",
      g,
    )
    agree(
      "SELECT k, AVG(i) AS ai, AVG(j) AS aj, AVG(a) AS aa, AVG(f) AS af FROM g GROUP BY k ORDER BY k",
      g,
    )
    agree(
      "SELECT k, MIN(i) AS mi, MAX(i) AS xi, MIN(j) AS mj, MAX(j) AS xj FROM g GROUP BY k ORDER BY k",
      g,
    )
    agree(
      "SELECT k, MIN(s) AS ms, MAX(s) AS xs, MIN(f) AS mf, MAX(f) AS xf FROM g GROUP BY k ORDER BY k",
      g,
    )
  }

  "date aggregates" should "agree between columnar and row paths" in {
    // DuckDB reads the int32 `d` column back as DATE cells while Scarlet keeps days, so the
    // oracle comparison would compare Cell.Date with Cell.Int32; check both Scarlet paths.
    samePaths("SELECT k, MIN(d) AS md, MAX(d) AS xd FROM g GROUP BY k ORDER BY k", g)
  }

  "global aggregates" should "agree with DuckDB" in {
    scalarAgree("SELECT COUNT(*) AS c FROM g", g)
    scalarAgree("SELECT COUNT(i) AS c FROM g", g)
    scalarAgree("SELECT COUNT(j) AS c FROM g", g)
    scalarAgree("SELECT SUM(i) AS s FROM g", g)
    scalarAgree("SELECT SUM(j) AS s FROM g", g)
    agree("SELECT SUM(a) AS s FROM g", g)
    scalarAgree("SELECT MIN(i) AS m FROM g", g)
    scalarAgree("SELECT MAX(i) AS m FROM g", g)
  }

  "global string MIN and MAX" should "agree with DuckDB" in {
    // Finding: global min/max of Utf8 is refused ("min of Utf8 is not supported") while DuckDB
    // returns the lexicographic extremes; grouped MIN/MAX(s) do agree (see grouped aggregates).
    pending
    agree("SELECT MIN(s) AS m FROM g", g)
    agree("SELECT MAX(s) AS m FROM g", g)
  }

  "aggregates over empty input" should "agree with DuckDB" in {
    agree("SELECT k, COUNT(*) AS c, SUM(i) AS si FROM g GROUP BY k ORDER BY k", empty)
    scalarAgree("SELECT COUNT(*) AS c FROM g", empty)
    scalarAgree("SELECT COUNT(i) AS c FROM g", empty)
    scalarAgree("SELECT SUM(i) AS s FROM g", empty)
    scalarAgree("SELECT SUM(j) AS s FROM g", empty)
    scalarAgree("SELECT MIN(i) AS m FROM g", empty)
  }

  "HAVING COUNT(*) in the select list" should "agree with DuckDB" in {
    agree("SELECT k, SUM(i) AS si FROM g GROUP BY k HAVING COUNT(*) > 1 ORDER BY k", g)
  }

  "HAVING SUM IS NULL" should "agree with DuckDB" in { // Finding: IS NULL in HAVING is refused ("that SQL syntax is not supported"); DuckDB returns the all-null group.
    pending
    agree("SELECT k, SUM(i) AS si FROM g GROUP BY k HAVING SUM(i) IS NULL ORDER BY k", g)
  }

  "HAVING with a WHERE filter" should "agree with DuckDB" in {
    agree(
      "SELECT k, COUNT(*) AS c FROM g WHERE i IS NOT NULL GROUP BY k HAVING COUNT(i) >= 1 ORDER BY k",
      g,
    )
  }

  "HAVING on an aggregate not in the select list" should "agree with DuckDB" in { // Finding: refused with "a grouped select lists the keys, then count, sum, min, max, and count(distinct)"; DuckDB returns k=1 only.
    pending
    agree("SELECT k FROM g GROUP BY k HAVING SUM(i) > 15 ORDER BY k", g)
  }

  "several aggregates and distinct" should "agree with DuckDB" in {
    agree(
      "SELECT k, COUNT(*) AS c, COUNT(DISTINCT i) AS di, SUM(j) AS sj, AVG(f) AS af FROM g GROUP BY k ORDER BY k",
      g,
    )
  }

  "distinct aggregates without a group key" should "agree with DuckDB" in { // Finding: two COUNT(DISTINCT) in one query refused with "a group has one distinct count"; DuckDB returns (2, 2).
    pending
    agree("SELECT COUNT(DISTINCT i) AS di, COUNT(DISTINCT s) AS ds FROM g", g)
  }

  "distinct aggregates grouped by ordinal" should "agree with DuckDB" in { // Finding: GROUP BY 1 refused ("that function is not supported" in keyOrdinal); DuckDB accepts ordinals.
    pending
    agree("SELECT COUNT(DISTINCT i) AS di, COUNT(DISTINCT s) AS ds FROM g GROUP BY 1", g)
  }

  "aggregates over a join" should "agree with DuckDB" in {
    agree(
      "SELECT p.label, COUNT(*) AS c, SUM(o.amt) AS sa, COUNT(o.amt) AS ca " +
        "FROM parts p JOIN orders o ON o.pid = p.pid GROUP BY p.label ORDER BY p.label",
      joined,
    )
    agree(
      "SELECT p.label, SUM(o.amt) AS sa FROM parts p JOIN orders o ON o.pid = p.pid " +
        "GROUP BY p.label HAVING SUM(o.amt) > 10 ORDER BY p.label",
      joined,
    )
  }

  "grouped SUM near the Long limits" should "refuse overflow with a typed error on every path" in {
    def overflow(input: Map[String, Dataset[Row]]): Unit =
      val sql = "SELECT k, SUM(j) AS sj FROM t GROUP BY k ORDER BY k"
      List(true, false).foreach { optimize =>
        List(true, false).foreach { columnar =>
          val saved = EngineConfig.get
          EngineConfig.set(
            EngineConfig.get.copy(optimize = optimize, columnarExecution = columnar),
          )
          try
            val thrown = the[ScarletUserFailure] thrownBy {
              Sql.run(sql, input) match
                case QueryResult.Rows(result) =>
                  val _ = result.collect()
                case QueryResult.Value(Some(_), _) => fail("expected rows")
                case QueryResult.Value(None, _) => fail("expected rows")
            }
            thrown.getClass shouldBe classOf[ScarletUserFailure]
            thrown.getMessage shouldBe "sum overflows 64-bit integer"
          finally EngineConfig.set(saved)
        }
      }
    overflow(
      Map(
        "t" -> DatasetPlans.ofColumns(
          Vector(
            input("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(1))),
            input("j", ColumnKind.Int64, Vector(Cell.Int64(Long.MaxValue), Cell.Int64(1L))),
          ),
          1,
        ),
      ),
    )
    overflow(
      Map(
        "t" -> DatasetPlans.ofColumns(
          Vector(
            input("k", ColumnKind.Int32, Vector(Cell.Int32(2), Cell.Int32(2))),
            input("j", ColumnKind.Int64, Vector(Cell.Int64(Long.MinValue), Cell.Int64(-1L))),
          ),
          1,
        ),
      ),
    )
    agree(
      "SELECT k, SUM(j) AS sj FROM t GROUP BY k ORDER BY k",
      Map(
        "t" -> DatasetPlans.ofColumns(
          Vector(
            input(
              "k",
              ColumnKind.Int32,
              Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(2), Cell.Int32(2)),
            ),
            input(
              "j",
              ColumnKind.Int64,
              Vector(Cell.Int64(100L), Cell.Int64(200L), Cell.Int64(-5L), Cell.Int64(5L)),
            ),
          ),
          1,
        ),
      ),
    )
  }

  "ORDER BY on an aggregate with LIMIT" should "agree with DuckDB" in {
    agree("SELECT k, SUM(i) AS si FROM g GROUP BY k ORDER BY si DESC LIMIT 2", g)
    agree("SELECT k, COUNT(*) AS c FROM g GROUP BY k ORDER BY c DESC, k LIMIT 1", g)
  }

  "GROUPING SETS" should "agree with DuckDB" in { // Finding: refused with "a group needs a column"; DuckDB returns the grouped and grand-total rows.
    pending
    agree("SELECT k, SUM(i) AS si FROM g GROUP BY GROUPING SETS ((k), ()) ORDER BY k", g)
  }

  "ROLLUP" should "agree with DuckDB" in { // Finding: refused with "that function is not supported"; DuckDB returns the grouped and grand-total rows.
    pending
    agree("SELECT k, SUM(i) AS si FROM g GROUP BY ROLLUP(k) ORDER BY k", g)
  }

  "CUBE" should "agree with DuckDB" in { // Finding: refused with "that function is not supported"; DuckDB returns the grouped and grand-total rows.
    pending
    agree("SELECT k, SUM(i) AS si FROM g GROUP BY CUBE(k) ORDER BY k", g)
  }

end TestAggregateHavingDifferential_709
