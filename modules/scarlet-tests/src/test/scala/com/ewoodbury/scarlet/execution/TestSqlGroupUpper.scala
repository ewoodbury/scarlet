package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * `upper` is a GROUP BY key when that key is selected, including by alias or by repeating the
 * call. A non-key column in the select list stays refused.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlGroupUpper extends AnyFlatSpec with SqlBatch with SqlFixtureCheck:

  "upper as a group key" should "group by the selected call" in {
    val sql = "select upper(s) as k, count(*) as c from t group by upper(s) order by k"
    same(sql, groups) should include("WideCompute")
  }

  it should "group by the select alias" in {
    val sql = "select upper(s) as k, count(*) as c from t group by k order by k"
    same(sql, groups) should include("WideCompute")
  }

  private val groups = List(
    Vector(Cell.Utf8("A"), Cell.Int64(2L)),
    Vector(Cell.Utf8("B"), Cell.Int64(1L)),
  )

  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.strings("s", Array("a", "A", "b"))),
        1,
      ),
    )
