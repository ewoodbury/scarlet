package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1348: a literal-pattern `regexp_matches` as a normal boolean expression in WHERE,
 * CASE, GROUP BY, ORDER BY, and derived tables. Every query runs through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle. A null
 * input stays null, and an empty string is a real value that an anchored pattern can match.
 */
final class TestSqlRegexpMatchesContexts1348 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val texts: Map[String, Dataset[Row]] =
    table(2)(
      WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9)),
      WideInput.nullableStrings(
        "s",
        Array("banana", "apple", "abc123", "héllo", "xyz", "AN", "grape", "banana", ""),
        Array(true, true, true, true, true, true, true, false, true),
      ),
    )

  "a bare regexp_matches in WHERE" should "match DuckDB, nulls excluded" in {
    duckPaths("select k, s from t where regexp_matches(s, 'an') order by k", texts)
  }

  "regexp_matches = true in WHERE" should "match DuckDB, nulls excluded" in {
    duckPaths("select k, s from t where regexp_matches(s, 'an') = true order by k", texts)
  }

  "NOT regexp_matches in WHERE" should "match DuckDB, nulls excluded" in {
    duckPaths("select k, s from t where not regexp_matches(s, 'an') order by k", texts)
  }

  "regexp_matches combined with AND and OR in WHERE" should "match DuckDB" in {
    duckPaths(
      "select k, s from t where regexp_matches(s, 'an') and k > 1 or regexp_matches(s, '^a') order by k",
      texts,
    )
  }

  "regexp_matches in a CASE WHEN" should "match DuckDB, nulls falling through to ELSE" in {
    duckPaths(
      "select k, case when regexp_matches(s, 'an') then 'yes' else 'no' end from t order by k",
      texts,
    )
  }

  "regexp_matches as an ORDER BY key" should "sort false before true, then by k" in {
    duckPaths(
      "select k, regexp_matches(s, 'an') from t order by regexp_matches(s, 'an'), k",
      texts,
    )
  }

  "regexp_matches as a descending ORDER BY key" should "sort true before false, then by k" in {
    duckPaths(
      "select k, regexp_matches(s, 'an') from t order by regexp_matches(s, 'an') desc, k",
      texts,
    )
  }

  "regexp_matches as an ORDER BY key with NULLs first" should "be refused" in {
    // Nulls sort last for ascending and descending keys; NULLS FIRST asks for a different order.
    refused(
      "select k, regexp_matches(s, 'an') from t order by regexp_matches(s, 'an') asc nulls first, k",
      "ORDER BY is not supported",
      texts,
    )
  }

  "regexp_matches as an ORDER BY key with NULLs last" should "sort the null input last" in {
    duckPaths(
      "select k, regexp_matches(s, 'an') from t order by regexp_matches(s, 'an') asc nulls last, k",
      texts,
    )
  }

  "regexp_matches in a derived table WHERE" should "match DuckDB" in {
    duckPaths(
      "select k, s from (select k, s from t where regexp_matches(s, 'an')) as sub order by k",
      texts,
    )
  }

  "an anchored pattern matching only the empty string" should "match DuckDB" in {
    duckPaths("select k, s from t where regexp_matches(s, '^$') order by k", texts)
  }

  "a pattern matching nothing" should "match DuckDB" in {
    duckPaths("select k, s from t where regexp_matches(s, 'zzz') order by k", texts)
  }

  "a column pattern in WHERE" should "be refused" in {
    refused("select k from t where regexp_matches(s, s)", "not supported", texts)
  }

  "a flags argument in WHERE" should "be refused" in {
    refused("select k from t where regexp_matches(s, 'an', 'i')", "not supported", texts)
  }
