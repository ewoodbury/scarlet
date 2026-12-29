package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{HostText, WideInput}

/**
 * Assignment 925: REGEXP_REPLACE and REGEXP_EXTRACT match DuckDB or are refused by name. No
 * `ColumnExpr` node computes a regex replace or extract, so every form except the one bound host
 * extraction (`SqlExpr.replaceHost`) is refused by name in `SqlRegexp`. The host form and
 * `regexp_matches` still run through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row
 * path, and the DuckDB oracle).
 */
final class TestRegexpReplaceExtract925 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.ints("id", Array(1, 2, 3, 4, 5)),
    WideInput.nullableStrings(
      "s",
      Array("https://www.example.com/a", "http://bare.io/x", "abc123", "no digits", "12345"),
      Array(true, true, true, true, false),
    ),
  )

  "regexp_replace" should "extract the host for the one bound pattern" in {
    val _ = agreePaths(
      s"select regexp_replace(s, '${HostText.pattern}', '${HostText.replacement}') from t order by id",
      List(
        Vector(Cell.Utf8("example.com")),
        Vector(Cell.Utf8("bare.io")),
        Vector(Cell.Utf8("abc123")),
        Vector(Cell.Utf8("no digits")),
        Vector(Cell.Null),
      ),
      input,
    )
  }

  "regexp_replace" should "be refused by name for other literal patterns" in {
    refused("select regexp_replace(s, 'a', 'b') from t", "regexp_replace is not supported", input)
    refused(
      "select regexp_replace(s, '^[0-9]+', '') from t",
      "regexp_replace is not supported",
      input,
    )
    refused(
      "select regexp_replace(s, 'a', 'b', 'g') from t",
      "regexp_replace is not supported",
      input,
    )
  }

  "regexp_replace" should "be refused by name for a non-literal pattern" in {
    refused(
      "select regexp_replace(s, s, 'x') from t",
      "regexp_replace is not supported",
      input,
    )
  }

  "regexp_extract" should "be refused by name" in {
    refused(
      "select regexp_extract(s, '([0-9]+)') from t",
      "regexp_extract is not supported",
      input,
    )
    refused(
      "select regexp_extract(s, '([0-9]+)', 2) from t",
      "regexp_extract is not supported",
      input,
    )
  }

  "regexp_matches" should "still match with a literal pattern and keep nulls null" in {
    val _ = agreePaths(
      "select regexp_matches(s, '[0-9]+') from t order by id",
      List(
        Vector(Cell.Bool(false)),
        Vector(Cell.Bool(false)),
        Vector(Cell.Bool(true)),
        Vector(Cell.Bool(false)),
        Vector(Cell.Null),
      ),
      input,
    )
  }
