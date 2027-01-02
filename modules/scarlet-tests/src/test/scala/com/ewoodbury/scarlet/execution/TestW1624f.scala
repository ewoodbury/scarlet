package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, Row, ScarletUserFailure}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * W1624f from DuckDB sqllogictest run 1624: `test_neumann.test` #9 and `test_pg_union.test`
 * #38 must give the right rows or a named refusal, never a raw internal error.
 */
class TestW1624f extends AnyFlatSpec with Matchers:

  private val students = Dataset.fromColumns(
    Vector(
      Column.nullableInt32("id", Array(1, 2), Array(true, true)),
      Column.nullableUtf8("name", Array("Mark", "Dirk"), Array(true, true)),
      Column.nullableUtf8("major", Array("CS", "CS"), Array(true, true)),
      Column.nullableInt32("year", Array(2017, 2017), Array(true, true)),
    ),
  )

  private val exams = Dataset.fromColumns(
    Vector(
      Column.nullableInt32("sid", Array(1, 1, 2, 2), Array(true, true, true, true)),
      Column.nullableUtf8(
        "course",
        Array("Database Systems", "Graphics", "Database Systems", "Graphics"),
        Array(true, true, true, true),
      ),
      Column.nullableUtf8(
        "curriculum",
        Array("CS", "CS", "CS", "CS"),
        Array(true, true, true, true),
      ),
      Column.nullableInt32("grade", Array(10, 9, 7, 7), Array(true, true, true, true)),
      Column.nullableInt32("year", Array(2015, 2016, 2015, 2016), Array(true, true, true, true)),
    ),
  )

  private val tables = Map("students" -> students, "exams" -> exams)

  "test_neumann.test #9" should "refuse duplicate column names by name, not a raw error" in {
    val sql =
      "SELECT s.name, e.course, e.grade FROM students s, exams e " +
        "WHERE s.id = e.sid " +
        "AND e.grade = (SELECT MAX(e2.grade) FROM exams e2 WHERE s.id = e2.sid) " +
        "ORDER BY name, course"
    val error = intercept[ScarletUserFailure](Sql.run(sql, tables))
    error.getMessage should include("column names must be unique")
  }

  "test_pg_union.test #38" should "trim trailing characters and order the union" in {
    val text = Dataset.fromColumns(
      Vector(Column.utf8("f1", Array("doh!", "hi de ho neighbor"))),
    )
    val varchar = Dataset.fromColumns(
      Vector(Column.utf8("f1", Array("a", "ab", "abcd", "abcd    "))),
    )
    val char = Dataset.fromColumns(
      Vector(Column.utf8("f1", Array("a", "ab", "abcd", "abcd    "))),
    )
    val sql =
      "SELECT '[' || f1 || ']' AS value FROM TEXT_TBL " +
        "UNION SELECT '[' || f1 || ']' FROM VARCHAR_TBL " +
        "UNION SELECT '[' || TRIM(TRAILING FROM f1) || ']' FROM CHAR_TBL ORDER BY 1"
    val all = tables ++ Map("TEXT_TBL" -> text, "VARCHAR_TBL" -> varchar, "CHAR_TBL" -> char)
    val rows: Vector[Row] = Sql.run(sql, all) match
      case QueryResult.Rows(found) => found.collect().toVector
      case other => fail(s"not rows: $other")
    rows.map(_.cells) shouldBe Vector(
      "[a]",
      "[ab]",
      "[abcd    ]",
      "[abcd]",
      "[doh!]",
      "[hi de ho neighbor]",
    ).map(value => Vector(Cell.Utf8(value)))
  }
