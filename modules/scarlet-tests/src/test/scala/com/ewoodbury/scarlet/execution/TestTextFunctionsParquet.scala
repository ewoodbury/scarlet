package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Text functions, text measures and text windows over Parquet columns whose dictionaries are too
 * large to keep strings, against DuckDB. `s` is different on nearly each row, `m` repeats, and
 * both have nulls, empty strings and characters outside of ASCII.
 */
final class TestTextFunctionsParquet extends AnyFlatSpec with DuckTables:

  private val text =
    """CASE WHEN %1$s %% 11 = 3 THEN NULL WHEN %1$s %% 13 = 5 THEN ''
      | WHEN %1$s %% 7 = 1 THEN 'Éa😀 ' || md5(CAST(%1$s AS VARCHAR))
      | ELSE ' ' || md5(CAST(%1$s AS VARCHAR)) || ' https://www.h' || (%1$s %% 90) || '.org/x' END""".stripMargin
      .replace("\n", "")

  protected val specs: Vector[(String, String, Vector[ColumnField])] = Vector(
    (
      "t",
      s"""SELECT i AS id, CAST(i % 300 AS INTEGER) AS k, ${text.format("i")} AS s,
         | ${text.format("(i % 6000)")} AS m,
         | CAST(DATE '1990-01-01' + CAST(i % 15000 AS INTEGER) AS VARCHAR) AS d,
         | CAST(i * 37 AS VARCHAR) AS n FROM range(140000) r(i)""".stripMargin.replace("\n", ""),
      Vector(
        ColumnField("id", ColumnKind.Int64),
        ColumnField("k", ColumnKind.Int32),
        ColumnField("s", ColumnKind.Utf8),
        ColumnField("m", ColumnKind.Utf8),
        ColumnField("d", ColumnKind.Utf8),
        ColumnField("n", ColumnKind.Utf8),
      ),
    ),
  )

  "functions of text" should "agree with DuckDB" in {
    Vector(
      "upper(%s)",
      "lower(%s)",
      "trim(%s)",
      "concat(%s, k)",
      "%s || m",
      "replace(%s, 'a', 'éé')",
      "substring(%s, 2, 9)",
      "md5(%s)",
      "CASE WHEN k < 100 THEN %s WHEN k < 200 THEN m ELSE 'none' END",
      "coalesce(%s, d)",
    ).foreach { form =>
      Vector("s", "m").foreach { column =>
        val call = form.replace("%s", column)
        withClue(call)(check(s"SELECT id, $call AS u FROM t WHERE id % 29 < 2"))
        withClue(call)(
          check(
            s"SELECT u, COUNT(*) AS c, MAX(id) AS b FROM (SELECT id, $call AS u FROM t) x GROUP BY u",
          ),
        )
      }
    }
  }

  "filters and casts of text" should "agree with DuckDB" in {
    Vector(
      "s <> m",
      "s = m",
      "s < m",
      "m >= s",
      "regexp_matches(s, 'a[0-9]+b')",
      "starts_with(m, 'Éa😀')",
      "upper(m) LIKE '%H1%'",
      "position('b' in s) = 5",
    ).foreach { test =>
      withClue(test)(check(s"SELECT COUNT(*) AS c, SUM(id) AS b FROM t WHERE $test"))
    }
    check(
      "SELECT SUM(CAST(n AS BIGINT)) AS a, SUM(TRY_CAST(n AS INTEGER)) AS b, " +
        "COUNT(TRY_CAST(s AS DATE)) AS c FROM t",
    )
  }

  "measures and windows of text" should "agree with DuckDB" in {
    check("SELECT k, MIN(s) AS a, MAX(s) AS b, MIN(m) AS c, MAX(m) AS d FROM t GROUP BY k")
    check("SELECT m, MIN(s) AS a, MAX(d) AS b, COUNT(*) AS c FROM t GROUP BY m")
    check("SELECT k, d, MIN(s) AS a, COUNT(DISTINCT m) AS b FROM t GROUP BY k, d")
    Vector(
      "LAG(s) OVER (PARTITION BY k ORDER BY id)",
      "LEAD(m, 2, 'none') OVER (PARTITION BY k ORDER BY id)",
      "MAX(s) OVER (PARTITION BY k)",
      "MIN(s) OVER (PARTITION BY k ORDER BY id)",
      "FIRST_VALUE(s) OVER (PARTITION BY k ORDER BY m, id)",
      "ROW_NUMBER() OVER (PARTITION BY k ORDER BY s, id)",
    ).foreach { call =>
      withClue(call)(check(s"SELECT id, $call AS u FROM t WHERE id % 3 = 0"))
    }
  }

  "rows of text" should "agree with DuckDB" in {
    check("SELECT id, s, m FROM t")
    check("SELECT id, m, s FROM t ORDER BY m, s, id LIMIT 40000")
  }
