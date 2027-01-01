package com.ewoodbury.scarlet.execution

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Fixed seeds for NestedFieldSweep1565 (1565): one per agreeing area. */
final class TestNestedFieldSweep1565 extends AnyFunSuite with Matchers:

  test("fixed seeds agree with DuckDB") {
    NestedFieldSweep1565.checkSeeds(Vector(1L, 3L, 4L, 5L, 6L, 7L, 9L, 100L, 999L)) shouldBe
      Vector.fill(9)("Agreed")
  }
