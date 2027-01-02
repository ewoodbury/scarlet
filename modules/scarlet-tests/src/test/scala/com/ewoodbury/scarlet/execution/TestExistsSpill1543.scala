package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** F1543: spill-on correlated 3-key EXISTS seeds from sweep 1543 must agree. */
class TestExistsSpill1543 extends AnyFlatSpec with Matchers:

  "the six spill-on seeds from sweep 1543" should "agree with DuckDB" in {
    RandomSweep1495.checkSeeds(Vector(7662L, 9803L, 10264L, 12254L, 13363L, 17932L)) shouldBe
      Vector.fill(6)("Agreed")
  }
