package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 828: `regexp_matches(s, pattern)` with a literal pattern, a partial match returning
 * BOOLEAN, matching DuckDB. Every query runs through [[SqlQueryCheck.duckPaths]]: optimize on and
 * off, the row path, and the DuckDB oracle. A null input stays null.
 */
final class TestSqlRegexpMatches828 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val texts: Map[String, Dataset[Row]] =
    table(2)(
      WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableStrings(
        "s",
        Array("banana", "apple", "abc123", "héllo", "xyz", "AN", "grape", "banana"),
        Array(true, true, true, true, true, true, true, false),
      ),
    )

  "regexp_matches with a plain pattern" should "match DuckDB, nulls included" in {
    duckPaths("select k, regexp_matches(s, 'an') from t order by k", texts)
  }

  "regexp_matches with an anchored pattern" should "match DuckDB" in {
    duckPaths("select k, regexp_matches(s, '^a.*e$') from t order by k", texts)
  }

  "regexp_matches with a character class" should "match DuckDB" in {
    duckPaths("select k, regexp_matches(s, '[0-9]+') from t order by k", texts)
  }

  "regexp_matches with a non-ASCII pattern" should "match DuckDB" in {
    duckPaths("select k, regexp_matches(s, 'é') from t order by k", texts)
  }

  "regexp_matches with a column pattern" should "be refused" in {
    refused("select regexp_matches(s, s) from t", "not supported", texts)
  }

  "regexp_matches with a flags argument" should "be refused" in {
    refused("select regexp_matches(s, 'an', 'i') from t", "not supported", texts)
  }

  "regexp_matches of an integer" should "be refused" in {
    refused("select regexp_matches(k, '1') from t", "not supported", texts)
  }
