package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1060: pins the row gathering moved from `ColumnBatches` into `ColumnGather`. Joins
 * gather the build side and filters gather the surviving rows, so these `agreePaths` queries
 * exercise every `gather*` kind against DuckDB.
 */
final class TestColumnGatherSplit1060 extends AnyFlatSpec with SqlQueryCheck:

  private val left: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.nullableInts("i", Array(10, 0, 30), Array(true, false, true)),
      WideInput.nullableLongs("l", Array(100L, 200L, 0L), Array(true, true, false)),
      WideInput.nullableDoubles("d", Array(1.5, 0.0, 3.5), Array(true, false, true)),
      WideInput.nullableFloats("f", Array(2.5f, 0.0f, 4.5f), Array(true, false, true)),
      WideInput.nullableBools("b", Array(true, false, true), Array(true, true, true)),
      WideInput.nullableStrings("s", Array("a", "b", "c"), Array(true, false, true)),
      WideInput
        .nullableDecimals("dec", 9, 2, Array(12345L, 0L, -67890L), Array(true, false, true)),
      WideInput.nullableDates("dt", Array(19782, 0, 19784), Array(true, false, true)),
      WideInput.nullableTimestamps("ts", Array(1000L, 0L, 3000L), Array(true, false, true)),
      WideInput.nullableTimes("tm", Array(3600L, 0L, 7200L), Array(true, false, true)),
    ),
    1,
  )

  private val right: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 3)),
      WideInput.strings("tag", Array("one", "three")),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("l" -> left, "r" -> right)

  "gathering" should "agree with DuckDB on a join over every gathered kind" in {
    agreePaths(
      "select l.id, l.i, l.l, l.d, l.f, l.b, l.s, r.tag from l join r on l.id = r.id order by l.id",
      List(
        Vector(
          Cell.Int32(1),
          Cell.Int32(10),
          Cell.Int64(100),
          Cell.Float64(1.5),
          Cell.Float32(2.5f),
          Cell.Bool(true),
          Cell.Utf8("a"),
          Cell.Utf8("one"),
        ),
        Vector(
          Cell.Int32(3),
          Cell.Int32(30),
          Cell.Null,
          Cell.Float64(3.5),
          Cell.Float32(4.5f),
          Cell.Bool(true),
          Cell.Utf8("c"),
          Cell.Utf8("three"),
        ),
      ),
      input,
    )
  }

  it should "agree with DuckDB on a filter over the remaining gathered kinds" in {
    agreePaths(
      "select id, dec, ts, tm from l where id > 1 order by id",
      List(
        Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Null),
        Vector(
          Cell.Int32(3),
          Cell.Decimal(9, 2, -67890L),
          Cell.Timestamp(3000L),
          Cell.Time(7200L),
        ),
      ),
      input,
    )
    // DuckDB reads `dt` as int day counts, which sameCell does not equate with Cell.Date, so
    // the date kind is pinned across Scarlet's paths instead.
    val (rows, _) = samePaths("select id, dt from l where id > 1 order by id", input)
    rows shouldBe List(
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Date(19784)),
    )
  }
