package com.ewoodbury.scarlet.javaapi

import java.math.BigDecimal
import java.time.LocalDate
import java.util.Collections

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.javaapi.sql.Sql

/** Parity tests for batch-backed Java collect() and QueryResult.rows() across kinds and nulls. */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
final class TestJavaCollectBatchBacked extends AnyFlatSpec:

  "ScarletEngine.collect and QueryResult.rows" should "preserve values, nulls, and order" in {
    val engine = ScarletEngine.create()
    try
      val table = Table
        .builder()
        .nullableInt32("i", Array(1, 0, 3), Array(true, false, true))
        .nullableInt64("l", Array(10L, 20L, 0L), Array(true, true, false))
        .float64("d", Array(1.5, 2.5, 3.5))
        .nullableBool("b", Array(true, false, true), Array(true, true, false))
        .nullableUtf8("s", Array("US", "", "US"), Array(true, false, true))
        .nullableDecimal("dec", 10, 2, Array(1234L, 0L, -567L), Array(true, false, true))
        .nullableDate(
          "day",
          Array(LocalDate.of(2026, 12, 30).toEpochDay.toInt, 0, 0),
          Array(true, false, true),
        )
        .build()

      val collected = engine.collect(table)
      assert(collected.length == 3)
      assert(collected(0).columnCount() == 7)
      assert(collected(0).values()(0) == Integer.valueOf(1))
      assert(collected(1).isNull(0))
      assert(collected(1).values()(0) == null)
      assert(collected(0).values()(4) == "US")
      assert(collected(1).isNull(4))
      assert(collected(2).values()(4) == "US")
      assert(collected(0).decimal(5) == new BigDecimal("12.34"))
      assert(collected(1).decimal(5) == null)
      assert(collected(2).decimal(5) == new BigDecimal("-5.67"))
      assert(collected(0).localDate(6) == LocalDate.of(2026, 12, 30))
      assert(collected(1).localDate(6) == null)

      val sqlRows = Sql
        .run("select i, s, dec from t", Collections.singletonMap("t", table))
        .rows()
      assert(sqlRows.length == 3)
      assert(sqlRows(0).values()(0) == Integer.valueOf(1))
      assert(sqlRows(0).values()(1) == "US")
      assert(sqlRows(0).decimal(2) == new BigDecimal("12.34"))
      assert(sqlRows(1).isNull(0))
      assert(sqlRows(1).isNull(1))
      assert(sqlRows(1).isNull(2))
      assert(sqlRows(2).values()(0) == Integer.valueOf(3))
      assert(sqlRows(2).values()(1) == "US")
      assert(sqlRows(2).decimal(2) == new BigDecimal("-5.67"))
    finally engine.close()
  }

  it should "handle empty results without failing" in {
    val table = Table.builder().int32("i", Array(1, 2)).build()
    val empty = Sql
      .run("select i from t where i > 10", Collections.singletonMap("t", table))
      .rows()
    assert(empty.length == 0)
  }

  it should "keep the row limit of the query options" in {
    val table = Table.builder().int32("i", Array(1, 2, 3)).build()
    val engine = ScarletEngine.create()
    try
      val two = QueryOptions.builder().maxResultRows(2L).build()
      val error = intercept[com.ewoodbury.scarlet.core.RowLimitExceededException](
        engine.collect(table, two),
      )
      assert(error.getMessage.contains("2"))
      val three = QueryOptions.builder().maxResultRows(3L).build()
      assert(engine.collect(table, three).length == 3)
    finally engine.close()
  }
