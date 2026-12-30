package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * Fixed seeds for CI. Eight small cases and four projects on tables past 131,072 rows. A wrong
 * answer or an error fails. A refusal, or the same numbers under a different kind, does not: those
 * are recorded by the long run, not treated as agreement.
 */
class TestCorrectnessSearch extends AnyFlatSpec with Matchers:

  "generated seeds" should "match DuckDB on the fixed list" in {
    val bad = CorrectnessGen.ciSeeds.map(CorrectnessSearch.runSeed).filter { result =>
      result.status == CorrectnessSearch.Status.Wrong ||
      result.status == CorrectnessSearch.Status.Error
    }
    bad.map(result => s"${result.seed} ${result.status} ${result.sql} ${result.detail}") shouldBe
      Vector.empty[String]
  }
