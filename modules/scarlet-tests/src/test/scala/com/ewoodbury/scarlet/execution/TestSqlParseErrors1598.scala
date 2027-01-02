package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.sql.Sql

/** Assignment 1598, part 2: a parse failure is one line, not the parser's dump. */
final class TestSqlParseErrors1598 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def oneLine(sql: String): String =
    val thrown = the[IllegalArgumentException] thrownBy { val _ = Sql.run(sql, Map.empty) }
    thrown.getMessage should not include ("net.sf.jsqlparser")
    thrown.getMessage.linesIterator.size shouldBe 1
    thrown.getMessage

  "parse errors" should "name the word, its place, and a hint" in {
    val cases: Vector[(String, String, String)] = Vector(
      (
        "this is not sql",
        "unexpected \"this\" at line 1, column 1",
        "check the clause before \"this\"",
      ),
      (
        "selct k from t",
        "unexpected \"selct\" at line 1, column 1",
        "check the clause before \"selct\"",
      ),
      (
        "select from t",
        "unexpected \"select\" at line 1, column 1",
        "check the clause before \"select\"",
      ),
      (
        "select k from",
        "unexpected \"from\" at line 1, column 10",
        "check the clause before \"from\"",
      ),
      (
        "select k, from t",
        "unexpected \",\" at line 1, column 9",
        "check the clause before \",\"",
      ),
      (
        "select (k from t",
        "unexpected \"from\" at line 1, column 11",
        "check the clause before \"from\"",
      ),
      (
        "select k from t order by",
        "unexpected \"end of input\" at line 1, column 24",
        "add the missing value or clause",
      ),
      (
        "select k from t limit",
        "unexpected \"end of input\" at line 1, column 21",
        "add the missing value or clause",
      ),
    )
    cases.foreach { case (sql, head, hint) =>
      withClue(sql) {
        val message = oneLine(sql)
        message should startWith(head)
        message should include(hint)
      }
    }
  }
