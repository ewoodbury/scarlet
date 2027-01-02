package com.ewoodbury.scarlet.execution

import java.time.{LocalDateTime, ZoneOffset}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment W1624d, from `cast/timestamp_date_cast.test` records 2 and 3 and
 * `cast/string_to_list_cast.test` record 82.
 *
 * A timestamp cast to date keeps the row whose local day is 2021-02-04. The sweep's empty result
 * is a JDBC timestamp copied as epoch millis into a microsecond column. `'[8,7,6]'::INT[]` stays a
 * named refusal: there is no list kind. Record 82's `SELECT *` is an empty table after `COPY` from
 * `{TEST_DIR}` fails.
 */
final class TestEmptyCastsW1624d extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val none: Map[String, Dataset[Row]] = Map.empty

  private val micros: Long =
    LocalDateTime.of(2021, 2, 4, 19, 30, 0).toEpochSecond(ZoneOffset.UTC) * 1000000L

  private val test: Map[String, Dataset[Row]] =
    Map(
      "test" -> DatasetPlans.ofColumns(Vector(WideInput.timestamps("t", Array(micros)))),
    )

  "cast/timestamp_date_cast.test" should "keep the row whose timestamp falls on that date" in {
    val _ = duckPaths("select * from test where (t::date) = '2021-02-04'::date", test)
    val _ = duckPaths("select * from test where (t::date) = '2021-02-04'", test)
  }

  "cast/string_to_list_cast.test" should "refuse a string cast to a list by name" in {
    refused("select '[8,7,6]'::INT[]", "array type", none)
  }
