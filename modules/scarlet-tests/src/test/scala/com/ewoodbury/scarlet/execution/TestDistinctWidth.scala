package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A distinct returns the columns of its input and no others. It groups by every column once the
 * input has more than 1,024 rows and no nulls, so every check runs on both sides of that size.
 */
class TestDistinctWidth extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val sizes = List(3, 1024, 1025, 5000)

  private def input(rows: Int, nulls: Boolean): Map[String, Dataset[Row]] =
    val present = Array.tabulate(rows)(at => !nulls || at % 7 != 3)
    val all = Vector(
      WideInput.nullableInts("y", Array.tabulate(rows)(_ % 5), present),
      WideInput.longs("m", Array.tabulate(rows)(at => (at % 3).toLong)),
      WideInput.strings("s", Array.tabulate(rows)(at => s"s${at % 2}")),
    )
    Map("t" -> DatasetPlans.ofColumns(all, 3), "u" -> DatasetPlans.ofColumns(all, 2))

  private val queries: List[(String, Vector[String])] = List(
    "select distinct y from t" -> Vector("y"),
    "select distinct s from t" -> Vector("s"),
    "select distinct y, m from t" -> Vector("y", "m"),
    "select distinct y + 1 as z, s from t" -> Vector("z", "s"),
    "select y from t union select y from u" -> Vector("y"),
    "select y, s from t union select y, s from u" -> Vector("y", "s"),
    "select y from (select distinct y, m from t) x" -> Vector("y"),
  )

  for
    size <- sizes
    nulls <- List(false, true)
  do
    s"distinct of $size rows, nulls $nulls" should "return only the columns selected" in {
      val tables = input(size, nulls)
      queries.foreach { (sql, names) =>
        val expected = DuckConformance.query(sql, tables).map(_.toString).sorted
        for
          optimize <- List(true, false)
          columnar <- List(true, false)
        do
          EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
          withClue(s"optimize=$optimize columnar=$columnar $sql: ") {
            val found = Sql.run(sql, tables) match
              case QueryResult.Rows(rows) => rows.collect().toList
              case QueryResult.Value(_, _) => fail("expected rows")
            found.map(_.fields.map(_.name).toVector).distinct shouldBe List(names)
            found.map(_.cells.toString).sorted shouldBe expected
          }
      }
    }

    s"Dataset.distinct of $size rows, nulls $nulls" should "keep the width of a row" in {
      val rows = input(size, nulls)("t")
      for columnar <- List(true, false) do
        EngineConfig.set(base.copy(columnarExecution = columnar))
        val found = rows.distinct().collect().toList
        found.map(_.fields.map(_.name).toVector).distinct shouldBe List(Vector("y", "m", "s"))
        found.toSet shouldBe rows.collect().toSet
        found.size shouldBe found.toSet.size
    }
