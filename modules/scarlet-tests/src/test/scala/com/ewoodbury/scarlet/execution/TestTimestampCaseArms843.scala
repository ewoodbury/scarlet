package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * `CASE`, `COALESCE`, `IFNULL`, and `NULLIF` over timestamp columns. All four bind to a one-WHEN
 * `Case` node, evaluated by `WideCase`. Every query runs through `duckPaths` (optimize on and off,
 * the row path, and the DuckDB oracle), keeping null conditions and null arms.
 */
final class TestTimestampCaseArms843 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val first = micros("1995-09-15 13:45:07")
  private val second = micros("1969-12-31 23:59:59")
  private val third = micros("1970-01-01 00:00:00.000001")
  private val fourth = micros("1995-09-15 23:59:58.000001")
  private val fifth = micros("2001-01-01 00:00:00")
  private val sixth = micros("2002-02-02 02:02:02")
  private val seventh = micros("2004-04-04 04:04:04")

  private val stamps: Map[String, Dataset[Row]] =
    Map(
      "stamps" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5)),
          WideInput.nullableInts("i", Array(1, 0, -1, 0, 2), Array(true, false, true, true, true)),
          WideInput.nullableTimestamps(
            "ts",
            Array(first, 0L, second, third, fourth),
            Array(true, false, true, true, true),
          ),
          WideInput.nullableTimestamps(
            "u",
            Array(fifth, sixth, second, 0L, seventh),
            Array(true, true, true, false, true),
          ),
        ),
        1,
      ),
    )

  "a searched CASE" should "pick then or else timestamps, with a null condition and null arms" in {
    val (columnar, shape) =
      duckPaths("select k, case when i > 0 then ts else u end as v from stamps order by k", stamps)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Timestamp(first)),
      Vector(Cell.Int32(2), Cell.Timestamp(sixth)),
      Vector(Cell.Int32(3), Cell.Timestamp(second)),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Timestamp(fourth)),
    )
    shape should include("WideCompute")
  }

  it should "keep a null arm when both arms are the same timestamp column" in {
    val (columnar, _) =
      duckPaths(
        "select k, case when k > 2 then ts else ts end as v from stamps order by k",
        stamps,
      )
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Timestamp(first)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Timestamp(second)),
      Vector(Cell.Int32(4), Cell.Timestamp(third)),
      Vector(Cell.Int32(5), Cell.Timestamp(fourth)),
    )
  }

  "coalesce" should "fall through a null timestamp arm, in either position" in {
    val (columnar, _) =
      duckPaths("select k, coalesce(ts, u) as v from stamps order by k", stamps)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Timestamp(first)),
      Vector(Cell.Int32(2), Cell.Timestamp(sixth)),
      Vector(Cell.Int32(3), Cell.Timestamp(second)),
      Vector(Cell.Int32(4), Cell.Timestamp(third)),
      Vector(Cell.Int32(5), Cell.Timestamp(fourth)),
    )
  }

  "ifnull" should "fall through a null timestamp arm, in either position" in {
    val (columnar, _) =
      duckPaths("select k, ifnull(ts, u) as v from stamps order by k", stamps)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Timestamp(first)),
      Vector(Cell.Int32(2), Cell.Timestamp(sixth)),
      Vector(Cell.Int32(3), Cell.Timestamp(second)),
      Vector(Cell.Int32(4), Cell.Timestamp(third)),
      Vector(Cell.Int32(5), Cell.Timestamp(fourth)),
    )
  }

  "nullif" should "null an equal timestamp and keep a null arm" in {
    val (columnar, _) =
      duckPaths("select k, nullif(ts, u) as v from stamps order by k", stamps)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Timestamp(first)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Timestamp(third)),
      Vector(Cell.Int32(5), Cell.Timestamp(fourth)),
    )
  }

  it should "null every row when both arms are the same timestamp column" in {
    val (columnar, _) =
      duckPaths("select k, nullif(ts, ts) as v from stamps order by k", stamps)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Null),
    )
  }

  private def micros(text: String): Long =
    DateRule.parseMicros(text).getOrElse(sys.error(text))
