package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * `length` is a GROUP BY key when that key is selected, including by alias or by repeating the
 * call. A non-key column in the select list stays refused.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlGroupLength extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def same(sql: String, expected: List[Vector[Cell]]): String =
    agreePaths(sql, expected, tables)

  "length as a group key" should "group by the selected call" in {
    val sql = "select length(s) as n, count(*) as c from t group by length(s) order by n"
    same(sql, groups) should include("WideCompute")
  }

  it should "group by the select alias" in {
    val sql = "select length(s) as n, count(*) as c from t group by n order by n"
    same(sql, groups) should include("WideCompute")
  }

  private val groups = List(
    Vector(Cell.Int32(1), Cell.Int64(2L)),
    Vector(Cell.Int32(3), Cell.Int64(1L)),
  )

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.strings("s", Array("a", "b", "cat"))),
        1,
      ),
    )
