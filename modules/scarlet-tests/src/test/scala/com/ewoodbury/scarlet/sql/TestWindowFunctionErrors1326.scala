package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.{UuidRule, WideInput}
import com.ewoodbury.scarlet.core.{BinaryBytes, Row, ScarletUnsupportedFailure}

/**
 * Assignment 1326: unsupported kinds for window `sum`, `min`/`max`, and `avg` raise
 * `ScarletUnsupportedFailure` with the messages unchanged. Every case goes through `Sql.run` and
 * asserts the exact class with `getClass`, not just the `IllegalArgumentException` superclass. The
 * `kindAt` ordinal throw (line 88) is an internal invariant: SQL and the Dataset window API bind
 * ordinals from resolved columns, so it is left unchanged.
 */
class TestWindowFunctionErrors1326 extends AnyFlatSpec with Matchers:

  private val uuid1 = UuidRule.parse("00000000-0000-0000-0000-000000000001")
  private val events: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.strings("name", Array("ada", "bob", "cy")),
      WideInput.binaries(
        "b",
        Array(
          BinaryBytes(Array[Byte](1)),
          BinaryBytes(Array[Byte](2)),
          BinaryBytes(Array[Byte](3)),
        ),
      ),
      WideInput.uuids(
        "u",
        Array(uuid1._1, uuid1._1, uuid1._1),
        Array(uuid1._2, uuid1._2, uuid1._2),
      ),
    ),
    1,
  )
  private val tables: Map[String, Dataset[Row]] = Map("events" -> events)

  private def expect(sql: String, message: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy Sql.run(sql, tables)
    thrown.getClass shouldBe classOf[ScarletUnsupportedFailure]
    thrown.getMessage shouldBe message

  "window sum" should "refuse text and binary as unsupported" in {
    expect(
      "select id, sum(name) over () as s from events",
      "sum of Utf8 is not supported",
    )
    expect(
      "select id, sum(b) over () as s from events",
      "sum of Binary is not supported",
    )
  }

  it should "refuse uuid as unsupported" in {
    expect(
      "select id, sum(u) over () as s from events",
      "sum of Uuid is not supported",
    )
  }

  "window avg" should "refuse text and binary as unsupported" in {
    expect(
      "select id, avg(name) over () as a from events",
      "avg of Utf8 is not supported",
    )
    expect(
      "select id, avg(b) over () as a from events",
      "avg of Binary is not supported",
    )
  }

  "window min and max" should "refuse binary and uuid as unsupported" in {
    expect(
      "select id, min(b) over () as m from events",
      "min or max of Binary is not supported",
    )
    expect(
      "select id, max(u) over () as m from events",
      "min or max of Uuid is not supported",
    )
  }
