package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * Assignment 1603. The H2O db-benchmark questions on a fixed seed, checked against DuckDB. Group
 * `id0000000472` averages to the raw quotient 50.27509450000002. Group `id0000000001` averages to
 * 49.4094285131579. The suite requires those texts. A parallel scan's row-group partials are
 * different doubles, and a rounded sixth decimal is not this result.
 */
final class TestH2oWorkload1603 extends AnyFlatSpec with Matchers:

  "the h2o questions" should "match DuckDB, and count a refusal instead of failing" in {
    H2oWorkload.CiRows should be > 131072
    H2oWorkload.questions.count(question => question.name.startsWith("g")) shouldBe 10
    H2oWorkload.questions.count(question => question.name.startsWith("j")) shouldBe 5
    val report = H2oWorkload.compare(H2oWorkload.CiRows)
    val lines = report.rows.map((name, status) => s"$name $status").mkString("\n")
    withClue(lines + "\n") {
      report.differed shouldBe Vector.empty[String]
      Vector(
        "g1",
        "g2",
        "g3",
        "g4",
        "g5",
        "g7",
        "g8",
        "g10",
        "e1",
        "n1",
        "j1",
        "j2",
        "j3",
        "j4",
        "j5",
      ).foreach { name =>
        report.agreed should contain(name)
      }
    }
  }
