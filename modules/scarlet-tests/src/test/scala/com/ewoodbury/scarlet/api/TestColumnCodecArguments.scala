package com.ewoodbury.scarlet.api

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.ColumnCodec
import com.ewoodbury.scarlet.core.{Cell, ScarletUserFailure}

/** `ColumnCodec.arguments` names the first missing field on a short row (1577, R2149). */
class TestColumnCodecArguments extends AnyFunSuite with Matchers:

  test("a short row names the first missing field") {
    val bindings = Array(
      ("id", ColumnCodec.int32(nullable = false), 0),
      ("name", ColumnCodec.utf8(nullable = false), 1),
    )
    val thrown = intercept[ScarletUserFailure] {
      ColumnCodec.arguments(bindings, Vector(Cell.Int32(1)))
    }
    thrown.getMessage shouldBe "field name is missing"
  }

  test("an in-range row reads every binding") {
    val bindings = Array(
      ("id", ColumnCodec.int32(nullable = false), 0),
      ("name", ColumnCodec.utf8(nullable = false), 1),
    )
    ColumnCodec.arguments(bindings, Vector(Cell.Int32(1), Cell.Utf8("ada"))) shouldBe Array(
      Integer.valueOf(1),
      "ada",
    )
  }
