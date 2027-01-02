package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Fixed-seed CI slice of assignment 1495. The full sweep (seeds 1–60000) runs outside CI through
 * [[RandomSweep1495]]; these seeds keep one agreed case per area in the default tests, including a
 * multi-column `EXISTS`, a `GROUPING SETS` join, and a date group-by.
 */
final class TestRandomSweep1495 extends AnyFlatSpec with Matchers:

  "fixed seeds" should "agree with DuckDB in all three areas" in {
    RandomSweep1495.checkSeeds(
      Vector(1L, 2L, 3L, 20001L, 20002L, 20003L, 40001L, 40002L, 40003L),
    ) shouldBe
      Vector.fill(9)("Agreed")
  }

  "seed 7662" should "agree with DuckDB for a spill-on 3-key EXISTS" in {
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(spillEnabled = true))
      RandomSweep1495.checkSeeds(
        Vector(7662L, 9803L, 10264L, 12254L, 13363L, 17932L),
      ) shouldBe Vector.fill(6)("Agreed")
    finally EngineConfig.set(saved)
  }
