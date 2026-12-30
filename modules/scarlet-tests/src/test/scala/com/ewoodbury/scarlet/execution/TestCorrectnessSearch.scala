package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.Cell

/**
 * Fixed seeds for CI. Eight small cases and four projects on tables past 131,072 rows. Any wrong
 * answer, kind or name mismatch, non-allowlisted refusal, Scarlet error, or DuckDB error fails.
 */
class TestCorrectnessSearch extends AnyFlatSpec with Matchers:

  "generated seeds" should "match DuckDB on the fixed list" in {
    val bad =
      (CorrectnessGen.ciSeeds ++ windowCiSeeds)
        .map(CorrectnessSearch.runSeed)
        .filter(CorrectnessSearch.isFailure)
    bad.map(result => s"${result.seed} ${result.status} ${result.sql} ${result.detail}") shouldBe
      Vector.empty[String]
  }

  /** Two windows of at most 1,024 rows. Preview only; the rows themselves are not built. */
  private def windowCiSeeds: Vector[Long] =
    @tailrec
    def collect(seed: Long, found: Vector[Long]): Vector[Long] =
      if found.length == 2 then found
      else if seed > 4000L then
        throw new IllegalStateException(
          s"window ci seeds stopped at $seed with ${found.length}",
        )
      else
        val seen = CorrectnessGen.preview(seed)
        val next =
          if seen.shape == "window" && seen.rows <= 1024 then found :+ seed else found
        collect(seed + 1L, next)
    collect(1L, Vector.empty)

  "comparison" should "fail on kind mismatch, name mismatch, empty-result name mismatch, and swapped columns" in {
    val (kindStatus, _) = CorrectnessSearch.compareForTest(
      Vector("c"),
      Vector(Vector(Cell.Int32(1))),
      Vector("c"),
      Vector(Vector(Cell.Int64(1L))),
    )
    kindStatus shouldBe CorrectnessSearch.Status.Kind

    val (nameStatus, _) = CorrectnessSearch.compareForTest(
      Vector("a"),
      Vector(Vector(Cell.Int64(1L))),
      Vector("b"),
      Vector(Vector(Cell.Int64(1L))),
    )
    nameStatus shouldBe CorrectnessSearch.Status.Name

    val (emptyNameStatus, _) = CorrectnessSearch.compareForTest(
      Vector("a"),
      Vector.empty,
      Vector("b"),
      Vector.empty,
    )
    emptyNameStatus shouldBe CorrectnessSearch.Status.Name

    val (swappedStatus, detail) = CorrectnessSearch.compareForTest(
      Vector("a", "b"),
      Vector(Vector(Cell.Int64(0L), Cell.Int64(1L))),
      Vector("a", "b"),
      Vector(Vector(Cell.Int64(1L), Cell.Int64(0L))),
    )
    swappedStatus shouldBe CorrectnessSearch.Status.Wrong
    detail should include("columns swapped")

    val (floatStatus, _) = CorrectnessSearch.compareForTest(
      Vector("f"),
      Vector(Vector(Cell.Float64(1.0)), Vector(Cell.Float64(Double.NaN))),
      Vector("f"),
      Vector(Vector(Cell.Float64(1.0 + 1e-10)), Vector(Cell.Float64(Double.NaN))),
      floatTolerance = true,
    )
    floatStatus shouldBe CorrectnessSearch.Status.Agreed
  }
