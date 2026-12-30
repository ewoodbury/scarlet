package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/**
 * Assignment 1260: `WideDate` failures carry typed Scarlet exceptions. Bad values are
 * [[ScarletUserFailure]]; an unsupported argument kind is [[ScarletUnsupportedFailure]]. Both
 * still extend [[IllegalArgumentException]] and keep their messages. DuckDB raises for the
 * `make_date`, `to_timestamp`, and `last_day` repros, so no semantics change here.
 *
 * The kind branches are not reachable through SQL: the binders refuse the wrong kinds first, so
 * those branches are exercised by calling `WideDate` directly.
 */
final class TestDateFunctionErrors1260 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("y", Array(2024)),
        WideInput.ints("m", Array(2)),
        WideInput.ints("d", Array(30)),
        WideInput.ints("bigday", Array(106751992)),
        WideInput.longs("big", Array(Long.MaxValue)),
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

  private def directUser(error: => Any, message: String): Unit =
    val thrown = the[ScarletUserFailure] thrownBy error
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe message

  private def directUnsupported(error: => Any, message: String): Unit =
    val thrown = the[ScarletUnsupportedFailure] thrownBy error
    thrown.getClass shouldBe classOf[ScarletUnsupportedFailure]
    thrown.getMessage shouldBe message

  private val ints = Int32Column.of(Array(1), Validity.allValid(1), 1)
  private val text = DictUtf8Column.of(Array("x"), Array(0), Validity.allValid(1), 1)
  private val hugeLong = Int64Column.of(Array(3_000_000_000L), Validity.allValid(1), 1)

  "make_date of an impossible date" should "raise a user failure" in {
    userError(
      "select make_date(y, m, d) from t",
      "make_date(2024, 2, 30) is not a calendar date",
    )
  }

  "make_date of a long year outside int range" should "raise a user failure" in {
    directUser(
      WideDate.makeDate(hugeLong, ints, ints, 1),
      "make_date year 3000000000 is outside int range",
    )
  }

  "epoch of a day outside the timestamp range" should "raise a user failure" in {
    userError("select epoch(bigday) from t", "the day 106751992 is outside the TIMESTAMP range")
  }

  "to_timestamp of an epoch outside the timestamp range" should "raise a user failure" in {
    userError(
      "select to_timestamp(big) from t",
      "the epoch 9223372036854775807 is outside the TIMESTAMP range",
    )
  }

  "last_day of text" should "raise an unsupported failure" in {
    directUnsupported(WideDate.lastDay(text, 1), "last_day of Utf8Dict is not supported")
  }

  "make_date of a text month" should "raise an unsupported failure" in {
    directUnsupported(
      WideDate.makeDate(ints, text, ints, 1),
      "make_date month of Utf8Dict is not supported",
    )
  }

  "epoch micros of text" should "raise an unsupported failure" in {
    directUnsupported(WideDate.epochMicros(text, 1), "epoch micros of Utf8Dict is not supported")
  }

  "to_timestamp of text" should "raise an unsupported failure" in {
    directUnsupported(
      WideDate.epochTimestamp(text, 1),
      "to_timestamp of Utf8Dict is not supported",
    )
  }

  "year of text" should "raise an unsupported failure" in {
    directUnsupported(WideDate.year(text, 1), "year of Utf8Dict is not supported")
  }

  "date_diff of ints" should "raise an unsupported failure" in {
    directUnsupported(
      WideDate.diff(ints, ints, 0, 1),
      "date_diff of Int32 and Int32 is not supported",
    )
  }
