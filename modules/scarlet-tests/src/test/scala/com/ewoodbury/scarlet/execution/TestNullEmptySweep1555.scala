package com.ewoodbury.scarlet.execution

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Fixed seeds for NullEmptySweep1555 (1555): every area agrees with DuckDB. */
final class TestNullEmptySweep1555 extends AnyFunSuite with Matchers:

  test("fixed seeds agree with DuckDB") {
    NullEmptySweep1555.checkSeeds(Vector(1L, 2L, 4L, 7L, 42L, 100L, 999L, 1000L, 5000L)) shouldBe
      Vector.fill(9)("Agreed")
  }
