package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * DuckDB differential for string-to-numeric, float-to-decimal, decimal-to-varchar, and
 * timestamp-to-varchar casts. A fraction rounds half away from zero. `1.005` stored as a double is
 * the binary value, so it becomes `1.00`; the text `'1.005'` becomes `1.01`. Float or decimal to
 * an integer stays refused.
 */
final class TestMissingCastsDuckDb_755 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val text: Array[String] = Array(
    "  42  ",
    "+1",
    "-0",
    "1.5",
    "1.4",
    "-1.5",
    "2.5",
    "-2.5",
    "1e3",
    "1.2e1",
    "1E+2",
    "  -7.9 ",
    "1.",
    ".5",
    "1.999",
    "-1.1",
    "0008",
    "1e-1",
    "+1.5",
    " -1.5 ",
    "1.005",
    "1.225",
    "1.235",
    "-1.005",
    " -0 ",
    "\t42\n",
  )

  private val strings: Map[String, Dataset[Row]] =
    table(2)(
      WideInput.ints("id", Array.tabulate(text.length)(_ + 1)),
      WideInput.ints("g", Array.tabulate(text.length)(i => if i % 2 == 0 then 1 else 2)),
      WideInput.strings("s", text),
    )

  private val floats: Map[String, Dataset[Row]] =
    table(2)(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9)),
      WideInput.doubles(
        "x",
        Array(1.5, 1.005, -1.005, 1.225, -1.235, 2.5, -2.5, 0.1, -0.0),
      ),
      WideInput.floats(
        "r",
        Array(1.25f, 1.005f, -1.005f, 0.1f, -0.0f, 2.5f, -2.5f, 0.0f, 1.0f),
      ),
    )

  private val decimals: Map[String, Dataset[Row]] =
    table(1)(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.decimals("p", 10, 2, Array(1250L, -50L, 0L, 10L, 123400L)),
      WideInput.decimals("q", 10, 0, Array(7L, -7L, 0L, 1234L, -1234L)),
    )

  private val stamps: Map[String, Dataset[Row]] =
    table(1)(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.timestamps(
        "ts",
        Array(
          1705276800000000L, 1705276800123456L, 1705276800100000L, -1000000L, 0L,
        ),
      ),
    )

  private val missing: Map[String, Dataset[Row]] =
    table(1)(
      WideInput.ints("id", Array(1)),
      WideInput.nullableStrings("s", Array(""), Array(false)),
      WideInput.nullableDoubles("x", Array(0.0), Array(false)),
      WideInput.nullableFloats("r", Array(0.0f), Array(false)),
      WideInput.nullableDecimals("p", 10, 2, Array(0L), Array(false)),
      WideInput.nullableTimestamps("ts", Array(0L), Array(false)),
    )

  private val one: Map[String, Dataset[Row]] =
    table(1)(WideInput.ints("id", Array(1)))

  "string columns" should "cast to int, bigint, real, double, and decimal like DuckDB" in {
    duckPaths("SELECT id, CAST(s AS INT) AS r FROM t ORDER BY id", strings)
    duckPaths("SELECT id, CAST(s AS BIGINT) AS r FROM t ORDER BY id", strings)
    duckPaths("SELECT id, CAST(s AS DOUBLE) AS r FROM t ORDER BY id", strings)
    duckPaths("SELECT id, CAST(s AS REAL) AS r FROM t ORDER BY id", strings)
    // 1000 and 100: the oracle's decimal cell drops a negative scale, so those two stay on int.
    duckPaths(
      "SELECT id, CAST(s AS DECIMAL(10, 2)) AS r FROM t WHERE id <> 9 AND id <> 11 ORDER BY id",
      strings,
    )
    duckPaths(
      "SELECT id, CAST(s AS DECIMAL(10, 0)) AS r FROM t WHERE id <> 9 AND id <> 11 ORDER BY id",
      strings,
    )
  }

  "string literals" should "cast like DuckDB, including half away from zero" in {
    duckPaths(
      "SELECT CAST('  42  ' AS INT) AS a, CAST('1.5' AS INT) AS b, " +
        "CAST('+1.5' AS BIGINT) AS c, CAST('1e3' AS DOUBLE) AS d, " +
        "CAST('  1.25 ' AS REAL) AS e, CAST('1.005' AS DECIMAL(10, 2)) AS f, " +
        "CAST('1.225' AS DECIMAL(10, 2)) AS g, CAST('-1.005' AS DECIMAL(10, 2)) AS h, " +
        "CAST('1e-1' AS DECIMAL(4, 2)) AS i, CAST('1.2e1' AS DECIMAL(10, 1)) AS j, " +
        "CAST('2147483647.4' AS INT) AS k, CAST('-9223372036854775808.1' AS BIGINT) AS m " +
        "FROM t",
      one,
    )
    duckPaths(
      "SELECT CAST('999999999999999999.4' AS DECIMAL(18, 0)) AS r FROM t",
      one,
    )
  }

  "null inputs" should "stay null" in {
    duckPaths(
      "SELECT CAST(s AS INT) AS a, CAST(s AS DECIMAL(10, 2)) AS b, " +
        "CAST(x AS DECIMAL(10, 2)) AS c, CAST(r AS DECIMAL(4, 1)) AS d, " +
        "CAST(p AS VARCHAR) AS e, CAST(ts AS VARCHAR) AS f FROM t",
      missing,
    )
  }

  "float and double columns" should "cast to decimal like DuckDB" in {
    duckPaths("SELECT id, CAST(x AS DECIMAL(10, 2)) AS r FROM t ORDER BY id", floats)
    duckPaths("SELECT id, CAST(x AS DECIMAL(10, 0)) AS r FROM t ORDER BY id", floats)
    duckPaths("SELECT id, CAST(r AS DECIMAL(10, 2)) AS r FROM t ORDER BY id", floats)
  }

  "decimal columns" should "cast to varchar like DuckDB" in {
    duckPaths(
      "SELECT id, CAST(p AS VARCHAR) AS t, CAST(q AS VARCHAR) AS u FROM t ORDER BY id",
      decimals,
    )
    duckPaths(
      "SELECT id FROM t WHERE CAST(p AS VARCHAR) IS NOT NULL ORDER BY id",
      decimals,
    )
  }

  "timestamp columns and literals" should "cast to varchar with a space and a trimmed fraction" in {
    duckPaths("SELECT id, CAST(ts AS VARCHAR) AS t FROM t ORDER BY id", stamps)
    duckPaths(
      "SELECT id FROM t WHERE CAST(ts AS VARCHAR) IS NOT NULL ORDER BY id",
      stamps,
    )
    duckPaths(
      "SELECT CAST(TIMESTAMP '2024-01-15 00:00:00' AS VARCHAR) AS a, " +
        "CAST(TIMESTAMP '2024-01-15 00:00:00.123456' AS VARCHAR) AS b, " +
        "CAST(TIMESTAMP '2024-01-15 00:00:00.100000' AS VARCHAR) AS c, " +
        "CAST(TIMESTAMP '2024-01-15 00:00:00.1' AS VARCHAR) AS d, " +
        "CAST(TIMESTAMP '1969-12-31 23:59:59' AS VARCHAR) AS e FROM t",
      one,
    )
  }

  "these casts" should "agree inside WHERE, CASE, aggregates, and ORDER BY" in {
    duckPaths("SELECT id FROM t WHERE CAST(s AS INT) = 42 ORDER BY id", strings)
    duckPaths(
      "SELECT id, CASE WHEN CAST(s AS INT) > 100 THEN CAST(s AS INT) ELSE 0 END AS r " +
        "FROM t ORDER BY id",
      strings,
    )
    duckPaths(
      "SELECT g, MIN(CAST(s AS INT)) AS lo, MAX(CAST(s AS INT)) AS hi, " +
        "COUNT(CAST(s AS INT)) AS n FROM t GROUP BY g ORDER BY g",
      strings,
    )
    duckPaths("SELECT id FROM t ORDER BY CAST(s AS INT), id", strings)
    duckPaths(
      "SELECT id, CASE WHEN id < 5 THEN CAST(x AS DECIMAL(10, 2)) " +
        "ELSE CAST(0 AS DECIMAL(10, 2)) END AS r FROM t ORDER BY id",
      floats,
    )
    duckPaths("SELECT id FROM t ORDER BY CAST(x AS DECIMAL(10, 2)), id", floats)
  }

  "invalid text and overflow" should "fail in Scarlet and DuckDB and name the text" in {
    bothRefuse("SELECT CAST('not-a-number' AS INT) AS r FROM t", one, "not-a-number")
    bothRefuse("SELECT CAST('' AS INT) AS r FROM t", one, "is not a number")
    bothRefuse("SELECT CAST('   ' AS DOUBLE) AS r FROM t", one, "is not a number")
    bothRefuse("SELECT CAST('1.5foo' AS BIGINT) AS r FROM t", one, "1.5foo")
    bothRefuse("SELECT CAST('+' AS INT) AS r FROM t", one, "is not a number")
    bothRefuse("SELECT CAST('1e' AS DECIMAL(10, 2)) AS r FROM t", one, "1e")
    bothRefuse("SELECT CAST('++1' AS INT) AS r FROM t", one, "++1")
    bothRefuse("SELECT CAST('1 2' AS REAL) AS r FROM t", one, "1 2")
    bothRefuse("SELECT CAST('1,000' AS INT) AS r FROM t", one, "1,000")
    bothRefuse("SELECT CAST('2147483648' AS INT) AS r FROM t", one, "2147483648")
    bothRefuse("SELECT CAST('2147483647.5' AS INT) AS r FROM t", one, "2147483647.5")
    bothRefuse("SELECT CAST('-2147483649' AS INT) AS r FROM t", one, "-2147483649")
    bothRefuse(
      "SELECT CAST('9223372036854775808' AS BIGINT) AS r FROM t",
      one,
      "9223372036854775808",
    )
    bothRefuse(
      "SELECT CAST('-9223372036854775808.5' AS BIGINT) AS r FROM t",
      one,
      "-9223372036854775808.5",
    )
    bothRefuse(
      "SELECT CAST('999999999999999999.5' AS DECIMAL(18, 0)) AS r FROM t",
      one,
      "999999999999999999.5",
    )
    bothRefuse("SELECT CAST(s AS INT) AS r FROM t", badText, "not-a-number")
    bothRefuse("SELECT CAST(s AS DECIMAL(10, 2)) AS r FROM t", emptyText, "is not a number")
    bothRefuse("SELECT CAST(x AS DECIMAL(10, 2)) AS r FROM t", nan, "NaN")
    bothRefuse("SELECT CAST(x AS DECIMAL(10, 2)) AS r FROM t", infinite, "Infinity")
    bothRefuse("SELECT CAST(x AS DECIMAL(18, 0)) AS r FROM t", tooWide, "does not fit")
  }

  private val badText: Map[String, Dataset[Row]] =
    table(1)(
      WideInput.ints("id", Array(1)),
      WideInput.strings("s", Array("not-a-number")),
    )

  private val emptyText: Map[String, Dataset[Row]] =
    table(1)(
      WideInput.ints("id", Array(1)),
      WideInput.strings("s", Array("")),
    )

  private val nan: Map[String, Dataset[Row]] =
    table(1)(
      WideInput.ints("id", Array(1)),
      WideInput.doubles("x", Array(Double.NaN)),
    )

  private val infinite: Map[String, Dataset[Row]] =
    table(1)(
      WideInput.ints("id", Array(1)),
      WideInput.doubles("x", Array(Double.PositiveInfinity)),
    )

  private val tooWide: Map[String, Dataset[Row]] =
    table(1)(
      WideInput.ints("id", Array(1)),
      WideInput.doubles("x", Array(1.0e20)),
    )

  /** Scarlet names the source on both paths. DuckDB raises its own conversion error. */
  private def bothRefuse(sql: String, input: Map[String, Dataset[Row]], text: String): Unit =
    List(true, false).foreach { columnar =>
      val thrown = the[IllegalArgumentException] thrownBy {
        EngineConfig.set(base.copy(columnarExecution = columnar))
        Sql.run(sql, input) match
          case QueryResult.Rows(result) =>
            val _ = result.collect()
          case QueryResult.Value(Some(_), _) => fail("expected the cast to fail")
          case QueryResult.Value(None, _) => fail("expected the cast to fail")
      }
      thrown.getMessage should include(text)
    }
    val duckThrew =
      try
        val _ = DuckConformance.query(sql, input, Set.empty)
        false
      catch case _: java.sql.SQLException => true
    duckThrew shouldBe true
