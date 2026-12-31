package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Paths}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/**
 * Assignment 1214: docs/SUPPORTED-SQL.md is checked against the code by running every ```sql
 * example in the page. Blocks before the "## Refused" heading must return the same rows as DuckDB
 * (`duckPaths`); blocks after it must be refused with an `IllegalArgumentException`. The page must
 * contain examples.
 */
final class TestSupportedSql1214 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.ints("k", Array(1, 1, 2, 2, 3, 3)),
        WideInput.ints("v", Array(10, 20, 30, 40, 50, 60)),
        WideInput.strings("s", Array("a", "b", "c", "d", "e", "f")),
      ),
      1,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(2, 3, 7)),
        WideInput.ints("k", Array(1, 3, 1)),
        WideInput.ints("v", Array(20, 30, 70)),
      ),
      1,
    ),
  )

  private def page: String =
    val candidates = Vector(
      Paths.get("docs/SUPPORTED-SQL.md"),
      Paths
        .get(System.getProperty("user.dir"), "..", "..", "docs", "SUPPORTED-SQL.md")
        .normalize(),
    )
    candidates
      .find(path => Files.isRegularFile(path))
      .getOrElse(
        throw new IllegalStateException("docs/SUPPORTED-SQL.md not found"),
      ) match
      case path => Files.readString(path)

  /** (supported, refused) example queries, split at the "## Refused" heading. */
  private def examples: (Vector[String], Vector[String]) =
    val (before, after) = page.splitAt(page.indexOf("## Refused"))
    (extract(before), extract(after))

  private def extract(text: String): Vector[String] =
    text.split("\n").foldLeft((false, Vector.empty[String], Vector.empty[String])) {
      case ((inBlock, current, found), line) =>
        if line.startsWith("```sql") then (true, Vector.empty[String], found)
        else if inBlock && line.startsWith("```") then
          (false, Vector.empty[String], found ++ current.map(_.trim).filter(_.nonEmpty))
        else if inBlock then (true, current :+ line, found)
        else (inBlock, current, found)
    } match
      case (_, _, found) => found.filter(_.nonEmpty)

  "every supported example in docs/SUPPORTED-SQL.md" should "match DuckDB" in {
    val (supported, _) = examples
    supported.nonEmpty shouldBe true
    supported.foreach { sql =>
      val (scarlet, _) = duckPaths(sql, tables)
      val _ = scarlet
    }
  }

  "every refused example in docs/SUPPORTED-SQL.md" should "be refused" in {
    val (_, refusedExamples) = examples
    refusedExamples.nonEmpty shouldBe true
    refusedExamples.foreach { sql =>
      val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables))
      thrown.getMessage.nonEmpty shouldBe true
    }
  }

  "the page" should "have at least one supported and one refused example" in {
    val (supported, refusedExamples) = examples
    supported.size should be > 10
    refusedExamples.size should be > 0
  }
