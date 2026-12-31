package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.WideTryCastSources
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row, ScarletUserFailure}
import com.ewoodbury.scarlet.execution.{ExecutionModuleSupport, SqlBatch, SqlQueryCheck}

/**
 * Assignment 1327: the bad-value throws in `WideTryCastSources` are typed `ScarletUserFailure`s
 * with unchanged messages. Every caller catches `IllegalArgumentException`, so TRY_CAST still
 * returns NULL for bad values.
 */
final class TestTryCastSourceErrors1327
    extends AnyFlatSpec
    with Matchers
    with SqlBatch
    with SqlQueryCheck:

  ExecutionModuleSupport.initialize()

  private def typed(run: => Any, message: String): Unit =
    val e =
      try
        run
        fail(s"expected a ScarletUserFailure: $message")
      catch case e: IllegalArgumentException => e
    e.getClass shouldBe classOf[ScarletUserFailure]
    e.getMessage shouldBe message

  "scaledDouble of NaN" should "be a typed user failure" in {
    typed(WideTryCastSources.scaledDouble(Double.NaN, 9, 2), "NaN does not fit in a DECIMAL(9, 2)")
  }

  "scaled of an out-of-range decimal" should "be a typed user failure" in {
    typed(
      WideTryCastSources.scaled(java.math.BigDecimal("100000000"), 9, 2),
      "100000000 does not fit in a DECIMAL(9, 2)",
    )
  }

  "floatOf and doubleOf of non-numeric text" should "be typed user failures" in {
    typed(WideTryCastSources.floatOf("abc"), "abc is not a number")
    typed(WideTryCastSources.doubleOf("abc"), "abc is not a number")
  }

  "floatTextOf of empty text" should "be a typed user failure" in {
    typed(WideTryCastSources.floatTextOf(""), " is not a number")
  }

  "intOf and longOf out of range" should "be typed user failures" in {
    typed(
      WideTryCastSources.intOf("99999999999999999999"),
      "99999999999999999999 does not fit in an INT32",
    )
    typed(
      WideTryCastSources.longOf("99999999999999999999999"),
      "99999999999999999999999 does not fit in an INT64",
    )
  }

  "whole of empty and non-numeric text" should "be typed user failures" in {
    typed(WideTryCastSources.whole(""), " is not a number")
    typed(WideTryCastSources.whole("abc"), "abc is not a number")
  }

  "TRY_CAST of bad text" should "still return NULL" in {
    val tables: Map[String, Dataset[Row]] = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.strings("s", Array("42", "abc", "", "99999999999999999999")),
        ),
        1,
      ),
    )
    agreePaths(
      "select k, try_cast(s as integer) as v from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(42)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
      ),
      tables,
    )
    agreePaths(
      "select k, try_cast(s as double) as v from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Float64(42.0)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Float64(1.0e20)),
      ),
      tables,
    )
  }
