package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * `MD5(s)` through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB
 * oracle on the same UTF-8 column, including nulls, the empty string, a duplicate value, and
 * multi-byte UTF-8. The lowercase hex digest is the UTF-8 bytes' MD5.
 */
final class TestMd5Function875 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ofCells(
            ColumnField("k", ColumnKind.Int32),
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4), Cell.Int32(5)),
          ),
          WideInput.ofCells(
            ColumnField("s", ColumnKind.Utf8),
            Vector(
              Cell.Utf8("hello"),
              Cell.Utf8(""),
              Cell.Utf8("hello"),
              Cell.Utf8("éclair"),
              Cell.Null,
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "md5" should "hash a text column, nulls staying null" in {
    agree("select k, md5(s) from w order by k")
  }

  it should "hash a literal, case-insensitively named" in {
    agree("select k, md5('hello') from w order by k")
    agree("select k, MD5('abc') from w order by k")
  }

  it should "hash a null literal as null" in {
    agree("select k, md5(null) from w order by k")
  }

  it should "refuse a non-text argument and a wrong arity" in {
    refused("select md5(k) from w", "md5 of", tables)
    refused("select md5(s, s) from w", "not supported", tables)
    refused("select md5() from w", "not supported", tables)
  }
