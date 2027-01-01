package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Text functions over NULL, empty, ASCII and non-ASCII text past 4 KB, against DuckDB. The strings
 * are made by the query itself, so both sides see the same input.
 */
final class TestTextFunctionsLarge1525 extends AnyFlatSpec with DuckTables:

  protected val specs: Vector[(String, String, Vector[ColumnField])] = Vector(
    (
      "t",
      """SELECT i AS id,
        | CASE i
        |   WHEN 0 THEN NULL
        |   WHEN 1 THEN ''
        |   WHEN 2 THEN repeat('ab', 3000)
        |   WHEN 3 THEN repeat('Éa😀 ', 1500)
        |   WHEN 4 THEN ' ' || repeat('x', 5000) || ' '
        |   WHEN 5 THEN repeat('aé', 2500)
        |   ELSE 'short ' || i
        | END AS s
        | FROM range(6) r(i)""".stripMargin.replace("\n", ""),
      Vector(
        ColumnField("id", ColumnKind.Int64),
        ColumnField("s", ColumnKind.Utf8),
      ),
    ),
  )

  "functions of long text" should "agree with DuckDB" in {
    // Whole-string forms: the same on either side, whatever the text holds.
    Vector(
      "upper(s)",
      "lower(s)",
      "reverse(s)",
      "trim(s)",
      "trim(s, 'x')",
      "replace(s, 'ab', 'éé')",
      "repeat(s, 2)",
      "md5(s)",
      "lpad(s, 20, 'é')",
      "rpad(s, 20, 'é')",
      "s || '!'",
      "concat_ws(',', s, s)",
      "CASE WHEN starts_with(s, 'ab') THEN 'yes' ELSE 'no' END",
      "CASE WHEN ends_with(s, 'ab') THEN 'yes' ELSE 'no' END",
      "CASE WHEN contains(s, 'Éa') THEN 'yes' ELSE 'no' END",
      "position('É' in s)",
      "split_part(s, 'a', 3)",
      "translate(s, 'ab', 'xy')",
      "ascii(s)",
      "chr(233)",
      "CASE WHEN regexp_matches(s, '^a') THEN 'yes' ELSE 'no' END",
      "CASE WHEN regexp_matches(s, 'Éa') THEN 'yes' ELSE 'no' END",
    ).foreach { form =>
      withClue(form)(check(s"SELECT id, $form AS u FROM t"))
    }
    // Forms that count units: Scarlet counts UTF-16 units, DuckDB counts code points, so
    // drop the surrogate pair first and count what is left.
    val bmp = "replace(s, '😀', '')"
    Vector(
      s"length($bmp)",
      s"substring($bmp, 2, 9)",
      s"substring($bmp, 4000, 100)",
      s"left($bmp, 5)",
      s"left($bmp, 5000)",
      s"right($bmp, 5)",
      s"right($bmp, 5000)",
    ).foreach { form =>
      withClue(form)(check(s"SELECT id, $form AS u FROM t"))
    }
  }

  "groups of long text" should "agree with DuckDB" in {
    check("SELECT s, COUNT(*) AS c, MIN(id) AS b, MAX(id) AS d FROM t GROUP BY s")
    check("SELECT COUNT(DISTINCT s) AS c, COUNT(*) AS d FROM t")
    check("SELECT id, s FROM t ORDER BY s, id")
  }
