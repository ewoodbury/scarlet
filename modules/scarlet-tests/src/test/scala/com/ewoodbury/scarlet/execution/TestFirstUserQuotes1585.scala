package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1585, group 1. A double-quoted table, column, or alias is that name. A single-quoted
 * string stays text. An unquoted name is unchanged.
 *
 * Table `t`: k is 1, null, 3; s is "a", null, "c". `empty` has the same columns and no rows.
 */
class TestFirstUserQuotes1585 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array(1, 0, 3), Array(true, false, true)),
      WideInput.nullableStrings("s", Array("a", "", "c"), Array(true, false, true)),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableStrings("s", Array.empty[String], Array.empty[Boolean]),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t, "empty" -> empty)

  private def names(sql: String): Vector[String] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) =>
        rows.collect().toList match
          case row :: _ => row.fields.map(_.name)
          case Nil => fail("the query returned no rows")
      case other => fail(s"expected rows, got $other")

  "a quoted column and table" should "read the registered names" in {
    val _ = duckPaths("""select "k", "s" from "t" order by "k"""", tables)
    val _ = duckPaths("""select t."k" from t where t."k" = 1""", tables)
    val _ =
      duckPaths("""select "a"."k" from t as "a" where "a"."k" = 1 or "a"."s" is null""", tables)
  }

  "a quoted alias" should "order, group, and store the name without quotes" in {
    val _ = duckPaths("""select k as "N" from t order by "N"""", tables)
    val _ = duckPaths("""select s as "N", count(*) from t group by "N" order by "N"""", tables)
    val _ = duckPaths("""select k as "full name" from t order by "full name"""", tables)
    val _ = duckPaths("""select k as "a""b" from t order by "a""b"""", tables)
    names("""select k as "N" from t""") shouldBe Vector("N")
    names("""select k as "full name" from t""") shouldBe Vector("full name")
    names("""select k as "a""b" from t""") shouldBe Vector("a\"b")
  }

  "a quoted table alias" should "qualify its columns" in {
    val _ = duckPaths(
      """select "T".k, "T".s from t as "T" where "T".k = 1 or "T".k is null order by "T".k""",
      tables,
    )
  }

  "a quoted name in a common table" should "read that table" in {
    val _ = duckPaths(
      """with "c" as (select "k", "s" from "t") select "s" from "c" order by "k"""",
      tables,
    )
  }

  "a quoted column list" should "rename the derived table" in {
    val _ = duckPaths(
      """select "id", "label" from (select k, s from t) as "S"("id", "label") order by "id"""",
      tables,
    )
    names("""select "id" from (select k from t) as "S"("id")""") shouldBe Vector("id")
  }

  "a single-quoted string" should "stay text" in {
    val _ = duckPaths("""select 'k', k from t order by k""", tables)
    val _ = duckPaths("""select 'k' from empty""", tables)
  }

  "quoted names on an empty table" should "return no rows" in {
    val _ = duckPaths("""select "k", "s" from "empty" order by "k"""", tables)
    val _ = duckPaths("""select k as "N" from empty group by "N" order by "N"""", tables)
  }
