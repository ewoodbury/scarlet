package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/** Text aggregates are refused by name, never answered wrongly. */
class TestStringAgg924 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val table: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("g", Array(1, 1, 2)),
        WideInput.strings("name", Array("a", "b", "c")),
      ),
      2,
    ),
  )

  "string_agg" should "be refused by name" in {
    refused("select string_agg(name, ',') from t", "string_agg is not supported", table)
  }

  "string_agg with a distinct argument" should "be refused by name" in {
    refused(
      "select string_agg(distinct name, ',') from t",
      "string_agg is not supported",
      table,
    )
  }

  "STRING_AGG in upper case" should "be refused by name" in {
    refused("select STRING_AGG(name, ',') from t", "string_agg is not supported", table)
  }

  "string_agg in a group by" should "be refused by name" in {
    refused(
      "select g, string_agg(name, ',') from t group by g order by g",
      "string_agg is not supported",
      table,
    )
  }

  "group_concat" should "be refused by name" in {
    refused("select group_concat(name, ',') from t", "group_concat is not supported", table)
  }

  "GROUP_CONCAT with one argument" should "be refused by name" in {
    refused("select GROUP_CONCAT(name) from t", "group_concat is not supported", table)
  }

  "listagg" should "be refused by name" in {
    refused("select listagg(name, ',') from t", "listagg is not supported", table)
  }

  "LISTAGG with a distinct argument" should "be refused by name" in {
    refused(
      "select LISTAGG(distinct name, ',') from t",
      "listagg is not supported",
      table,
    )
  }
