package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.Cell

/**
 * Fixed seeds for CI. Eight small cases and four projects on tables past 131,072 rows, plus two
 * short join cases, two short subquery cases, two set-operation cases, two window cases and two
 * `types` cases. Any wrong answer, kind or name mismatch, non-allowlisted refusal, Scarlet error,
 * or DuckDB error fails.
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

  "subquery seeds" should "match DuckDB on two short subquery cases" in {
    // First two seeds at or below 1,024 rows whose shape is a subquery (assignment 1276).
    @scala.annotation.tailrec
    def collect(seed: Long, found: Vector[Long]): Vector[Long] =
      if found.length >= 2 then found
      else if seed > 5000L then
        throw new IllegalStateException(s"subquery ci seeds stopped at $seed with $found")
      else
        val seen = CorrectnessGen.preview(seed)
        if seen.shape == "subqueries" && seen.rows <= 1024 then collect(seed + 1L, found :+ seed)
        else collect(seed + 1L, found)
    val bad =
      collect(1L, Vector.empty[Long])
        .map(CorrectnessSearch.runSeed)
        .filter(
          CorrectnessSearch.isFailure,
        )
    bad.map(result => s"${result.seed} ${result.status} ${result.sql} ${result.detail}") shouldBe
      Vector.empty[String]
  }

  "join seeds" should "match DuckDB on two fixed join cases" in {
    val bad =
      Vector(168L, 159L).map(CorrectnessSearch.runSeed).filter(CorrectnessSearch.isFailure)
    bad.map(result => s"${result.seed} ${result.status} ${result.sql} ${result.detail}") shouldBe
      Vector.empty[String]
  }

  "parquet seeds" should "match DuckDB on two fixed Parquet cases" in {
    val bad =
      Vector(27L, 106L).map(CorrectnessSearch.runSeed).filter(CorrectnessSearch.isFailure)
    bad.map(result => s"${result.seed} ${result.status} ${result.sql} ${result.detail}") shouldBe
      Vector.empty[String]
  }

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

  "set operation seeds" should "match DuckDB on the fixed list" in {
    val seeds = Vector(9L, 15L)
    seeds.foreach(seed => CorrectnessGen.preview(seed).shape shouldBe "setops")
    val bad = seeds.map(CorrectnessSearch.runSeed).filter(CorrectnessSearch.isFailure)
    bad.map(result => s"${result.seed} ${result.status} ${result.sql} ${result.detail}") shouldBe
      Vector.empty[String]
  }

  "ordered comparison" should "check the order, tie groups, and only keys under LIMIT" in {
    val names = Vector("a", "b")
    val (orderStatus, _) = CorrectnessSearch.compareForTest(
      names,
      Vector(Vector(Cell.Int32(1), Cell.Int32(0)), Vector(Cell.Int32(0), Cell.Int32(1))),
      names,
      Vector(Vector(Cell.Int32(0), Cell.Int32(1)), Vector(Cell.Int32(1), Cell.Int32(0))),
      floatTolerance = false,
      sql = "select a, b from t order by a",
    )
    orderStatus shouldBe CorrectnessSearch.Status.Wrong

    val (tieStatus, _) = CorrectnessSearch.compareForTest(
      names,
      Vector(
        Vector(Cell.Int32(0), Cell.Int32(1)),
        Vector(Cell.Int32(0), Cell.Int32(2)),
        Vector(Cell.Int32(1), Cell.Int32(3)),
      ),
      names,
      Vector(
        Vector(Cell.Int32(0), Cell.Int32(2)),
        Vector(Cell.Int32(0), Cell.Int32(1)),
        Vector(Cell.Int32(1), Cell.Int32(3)),
      ),
      floatTolerance = false,
      sql = "select a, b from t order by a",
    )
    tieStatus shouldBe CorrectnessSearch.Status.Agreed

    val (tieValueStatus, _) = CorrectnessSearch.compareForTest(
      names,
      Vector(Vector(Cell.Int32(0), Cell.Int32(1)), Vector(Cell.Int32(0), Cell.Int32(2))),
      names,
      Vector(Vector(Cell.Int32(0), Cell.Int32(1)), Vector(Cell.Int32(0), Cell.Int32(3))),
      floatTolerance = false,
      sql = "select a, b from t order by a",
    )
    tieValueStatus shouldBe CorrectnessSearch.Status.Wrong

    val (limitTieStatus, _) = CorrectnessSearch.compareForTest(
      names,
      Vector(Vector(Cell.Int32(0), Cell.Int32(1)), Vector(Cell.Int32(0), Cell.Int32(2))),
      names,
      Vector(Vector(Cell.Int32(0), Cell.Int32(2)), Vector(Cell.Int32(0), Cell.Int32(1))),
      floatTolerance = false,
      sql = "select a, b from t order by a limit 2",
    )
    limitTieStatus shouldBe CorrectnessSearch.Status.Agreed

    val (limitKeyStatus, _) = CorrectnessSearch.compareForTest(
      names,
      Vector(Vector(Cell.Int32(0), Cell.Int32(1)), Vector(Cell.Int32(1), Cell.Int32(2))),
      names,
      Vector(Vector(Cell.Int32(1), Cell.Int32(2)), Vector(Cell.Int32(0), Cell.Int32(1))),
      floatTolerance = false,
      sql = "select a, b from t order by a limit 2",
    )
    limitKeyStatus shouldBe CorrectnessSearch.Status.Wrong
  }

  "star seeds" should "match DuckDB on two short select-star cases" in {
    // First two seeds at or below 1,024 rows whose shape is star (assignment 1423).
    @scala.annotation.tailrec
    def collect(seed: Long, found: Vector[Long]): Vector[Long] =
      if found.length >= 2 then found
      else if seed > 5000L then
        throw new IllegalStateException(s"star ci seeds stopped at $seed with $found")
      else
        val seen = CorrectnessGen.preview(seed)
        if seen.shape == "star" && seen.rows <= 1024 then collect(seed + 1L, found :+ seed)
        else collect(seed + 1L, found)
    val bad =
      collect(1L, Vector.empty[Long]).map(CorrectnessSearch.runSeed).filter(CorrectnessSearch.isFailure)
    bad.map(result => s"${result.seed} ${result.status} ${result.sql} ${result.detail}") shouldBe
      Vector.empty[String]
  }

  "sweep summary" should "count by shape and status and skip recorded seeds" in {
    val lines = Vector(
      "1\tfilter\tAgreed\t10\t3\tfalse\t",
      "2\tstar\tWrong\t10\t4\tfalse\tbad",
      "3\tfilter\tAgreed\t10\t5\tfalse\t",
    )
    CorrectnessSweep.summarize(lines) shouldBe Vector(
      ("filter", "Agreed", 2),
      ("star", "Wrong", 1),
    )
    CorrectnessSweep.readDone(
      java.nio.file.Paths.get("/tmp/opencode/does-not-exist-1423.tsv"),
    ) shouldBe Set.empty[Long]
  }

  "order seeds" should "match DuckDB on the fixed list" in {
    val seeds = Vector(23L, 35L)
    seeds.foreach(seed => CorrectnessGen.preview(seed).shape shouldBe "order")
    val bad = seeds.map(CorrectnessSearch.runSeed).filter(CorrectnessSearch.isFailure)
    bad.map(result => s"${result.seed} ${result.status} ${result.sql} ${result.detail}") shouldBe
      Vector.empty[String]
  }
