package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1291: `//` outside quotes and comments is an operator that JSqlParser used to read as
 * a line comment, silently dropping the rest of the line. It divides whole numbers; strings,
 * quoted identifiers and comments keep `//` inside them.
 */
final class TestSqlDoubleSlash1291 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2)),
        WideInput.ints("k", Array(2, 3)),
        WideInput.strings("s", Array("a//b", "it's // xy")),
      ),
      1,
    ),
  )

  "the // operator" should "divide whole numbers in every position" in {
    duckPaths("select 7 // 2 as v from t", input)
    duckPaths("select k // 2 as v from t order by id", input)
    duckPaths("select k//2 as v, 9//k as w from t order by id", input)
    duckPaths("select k from t where k // 2 = 1 order by k", input)
    duckPaths("select k from t order by k // 2, k", input)
    duckPaths("select k // 2 * 3 as v, '//' as w -- a // b\nfrom t order by id", input)
    duckPaths("select k // 2 as g, count(*) as n from t group by k // 2 order by g", input)
  }

  it should "refuse a decimal and a float by name" in {
    refused("select 7.5 // 2 from t", "// operator divides whole numbers only", input)
  }

  it should "keep // inside strings and quoted identifiers" in {
    withClue("string a//b")(
      agreePaths(
        "select k from t where s = 'a//b'",
        List(Vector(Cell.Int32(2))),
        input,
      ),
    )
    withClue("escaped quote")(
      agreePaths(
        "select k from t where s like 'zz''s // xy%'",
        List.empty,
        input,
      ),
    )
    withClue("quoted identifier")(
      agreePaths(
        "select k as \"x//y\" from t where id = 1",
        List(Vector(Cell.Int32(2))),
        input,
      ),
    )
  }

  it should "keep // inside line and block comments" in {
    agreePaths(
      "select id from t where id = 1 -- // comment",
      List(Vector(Cell.Int32(1))),
      input,
    )
    agreePaths(
      "select id from t where id = 1 /* // */",
      List(Vector(Cell.Int32(1))),
      input,
    )
    agreePaths(
      "select id, 7 as v from t where id = 1 -- // comment",
      List(Vector(Cell.Int32(1), Cell.Int32(7))),
      input,
    )
    agreePaths(
      "select id, 7 as v from t where id = 1 /* // */",
      List(Vector(Cell.Int32(1), Cell.Int32(7))),
      input,
    )
  }
