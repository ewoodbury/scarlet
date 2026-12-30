package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/**
 * Assignment 1259: `WideCast` failures carry typed Scarlet exceptions. Bad text and out-of-range
 * values are [[ScarletUserFailure]]; a `cannot cast X to Y` refusal is
 * [[ScarletUnsupportedFailure]]. Both still extend [[IllegalArgumentException]] and keep their
 * messages. TRY_CAST still returns NULL for a bad value instead of throwing.
 *
 * The `cannot cast` branches are not reachable through SQL: `SqlCast` binds only the source kinds
 * each target accepts, so those branches are exercised by calling `WideCast.cast` directly.
 */
final class TestCastErrors1259 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput.strings("s", Array("2024-13-01", "not-a-date", "25:00:00", "2024-02-29")),
      ),
      1,
    ),
    "n" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("i", Array(7)),
        WideInput.doubles("d", Array(1.5)),
        WideInput.dates("day", Array(106751991)),
        WideInput.dates("big", Array(4000000)),
        WideInput.timestamps("ts", Array(345600000000000000L)),
      ),
      1,
    ),
  )

  private def collect(sql: String, tables: Map[String, Dataset[Row]]): Unit =
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) =>
        val _ = result.collect()
      case QueryResult.Value(Some(_), _) => fail("expected rows")
      case QueryResult.Value(None, _) => fail("expected a scalar value")

  private def userError(sql: String, message: String): Unit =
    val thrown = the[ScarletUserFailure] thrownBy collect(sql, input)
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe message

  private def unsupportedError(column: Column, to: ColumnKind, message: String): Unit =
    val thrown = the[ScarletUnsupportedFailure] thrownBy WideCast.cast(column, to, 1)
    thrown.getClass shouldBe classOf[ScarletUnsupportedFailure]
    thrown.getMessage shouldBe message

  private val ints = Int32Column.of(Array(7), Validity.allValid(1), 1)
  private val doubles = Float64Column.of(Array(1.5), Validity.allValid(1), 1)
  private val dates = DateColumn.of(Array(4000000), Validity.allValid(1), 1)
  private val binary = BinaryColumn.of(Array(0, 1), Array[Byte](65), Validity.allValid(1), 1)

  "cast of a bad month to date" should "raise a user failure" in {
    userError(
      "select cast(s as date) from t where id = 1",
      "2024-13-01 is not a DATE, expected YYYY-MM-DD",
    )
  }

  "cast of garbage text to timestamp" should "raise a user failure" in {
    userError(
      "select cast(s as timestamp) from t where id = 2",
      "not-a-date is not a TIMESTAMP, expected YYYY-MM-DDTHH:MM:SS[.ffffff]",
    )
  }

  "cast of an out-of-range time to time" should "raise a user failure" in {
    userError(
      "select cast(s as time) from t where id = 3",
      "25:00:00 is not a TIME, expected HH:MM:SS[.ffffff]",
    )
  }

  "cast of a day past the timestamp range" should "raise a user failure" in {
    userError(
      "select cast(day as timestamp) from n",
      "the day 106751991 is outside the TIMESTAMP range",
    )
  }

  "cast of a date outside 0001..9999 to varchar" should "raise a user failure" in {
    userError(
      "select cast(big as varchar) from n",
      "4000000 has no DATE text, its year is outside 0001..9999",
    )
  }

  "cast of a timestamp outside 0001..9999 to varchar" should "raise a user failure" in {
    userError(
      "select cast(ts as varchar) from n",
      "345600000000000000 has no TIMESTAMP text, its year is outside 0001..9999",
    )
  }

  "cast of an int to date" should "raise an unsupported failure" in {
    unsupportedError(ints, ColumnKind.Date, "cannot cast Int32 to date")
  }

  "cast of an int to timestamp" should "raise an unsupported failure" in {
    unsupportedError(ints, ColumnKind.Timestamp, "cannot cast Int32 to timestamp")
  }

  "cast of an int to time" should "raise an unsupported failure" in {
    unsupportedError(ints, ColumnKind.Time, "cannot cast Int32 to time")
  }

  "cast of a double to binary" should "raise an unsupported failure" in {
    unsupportedError(doubles, ColumnKind.Binary, "cannot cast Float64 to binary")
  }

  "cast of a double to uuid" should "raise an unsupported failure" in {
    unsupportedError(doubles, ColumnKind.Uuid, "cannot cast Float64 to uuid")
  }

  "cast of a date to double" should "raise an unsupported failure" in {
    unsupportedError(dates, ColumnKind.Float64, "cannot cast Date to double")
  }

  "cast of a date to float" should "raise an unsupported failure" in {
    unsupportedError(dates, ColumnKind.Float32, "cannot cast Date to float")
  }

  "cast of binary to varchar" should "raise an unsupported failure" in {
    unsupportedError(binary, ColumnKind.Utf8, "cannot cast Binary to varchar")
  }

  "try_cast of a bad date string" should "still return null, not throw" in {
    samePaths("select id, try_cast(s as date) from t where id = 1", input)._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Null),
    )
  }
