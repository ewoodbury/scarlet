package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlDuckAnswers}

/**
 * A clause the parser accepts and the binder does not read is refused by name, wherever it is in
 * the statement. It is never dropped.
 */
class TestSqlUnreadClauses extends AnyFlatSpec with SqlBatch with SqlDuckAnswers:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> columns(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.ints("k", Array(1, 1, 2, 9)),
      WideInput.strings("s", Array("1", "b", "c", "d")),
    ),
    "u" -> columns(WideInput.ints("id", Array(2, 3, 7)), WideInput.ints("k", Array(1, 3, 1))),
  )

  /** `clause` is refused by name for each statement. */
  private def refuses(clause: String)(statements: String*): Unit =
    s"$clause" should "be refused" in {
      statements.foreach(sql => withClue(s"$sql: ")(refused(sql, clause, tables)))
    }

  refuses("more than one statement")(
    "select id from t where id = 1; select id from t",
    "select id from t; drop table t",
  )
  refuses("SELECT INTO")("select id into z from t")
  refuses("FOR UPDATE")(
    "select id from t for update",
    "select id from t for update skip locked",
    "select id from t where id in (select id from t for update)",
    "with a as (select id from t for update) select id from a",
  )
  refuses("FOR SHARE")("select id from t for share")
  refuses("SAFE_CAST")(
    "select safe_cast(s as int) as z from t",
    "select id, sum(id) over (partition by safe_cast(s as int)) as z from t",
    "select id, sum(id) over (order by safe_cast(s as int)) as z from t",
    "select id from t order by safe_cast(s as int)",
  )
  refuses("a string prefix")("select id from t where s = b'01'")
  refuses("a schema or database name")("select id from db.t", "select db.t.id from t")
  refuses("OFFSET in this subquery")(
    "select id from t where exists (select 1 from u where u.k = t.k offset 5)",
    "select id from t where k in (select k from u offset 5)",
  )
  refuses("FETCH in this subquery")(
    "select id from t where k in (select k from u fetch first 0 rows only)",
  )
  refuses("LIMIT after a bracketed query")(
    "with a as ((select id from t) limit 1) select id from a",
  )

  "NOTNULL" should "not read as IS NULL" in {
    val nulls = Map(
      "t" -> columns(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.nullableInts("k", Array(1, 0, 1), Array(true, false, true)),
      ),
    )
    duckAnswers("select id from t where k notnull", nulls)
    duckAnswers("select id from t where k isnull", nulls)
    duckAnswers("select k, count(*) as n from t group by k having max(id) notnull", nulls)
  }

  "ORDER BY an aggregate" should "sort by the one that reads the same column" in {
    duckAnswers(
      "select k, sum(id) as a, sum(k) as b from t group by k order by sum(k) desc, k",
      tables,
    )
    duckAnswers("select k, count(*) as n from t group by k order by count(*) desc, k", tables)
  }

  "one trailing semicolon, a comment, and a hint" should "change nothing" in {
    duckAnswers("select id from t where id = 1;", tables)
    duckAnswers("select id from t; -- done", tables)
    duckAnswers("select /*+ hint(t) */ id from t", tables)
    duckAnswers("select id from t where s = N'b' or s = E'c'", tables)
  }
