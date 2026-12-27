package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TestQ32Tie_633 extends AnyFlatSpec with Matchers:

  private val q32 =
    "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) " +
      "FROM hits GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10"

  "tieReferenceSql" should "append the order key for Q32" in {
    ProfileCompare.tieReferenceSql(q32) shouldBe defined
    ProfileCompare.tieReferenceSql(q32).get should include("(COUNT(*)) AS __pk0")
  }

  it should "validate all-tied LIMIT 10 results drawn from the reference" in {
    // Reference rows: 5 projected columns + key column + rank.
    val reference: Vector[Vector[String]] = (0 until 30).toVector.map { i =>
      Vector(
        i.toString,
        (i % 10000).toString,
        "1",
        (i % 10).toString,
        (800 + i % 200).toString,
        "1",
        "1",
      )
    }
    val left = Vector(
      Vector("0", "0", "1", "0", "800"),
      Vector("5", "5", "1", "5", "805"),
    )
    // Width 5, keyCount 1, limit 2, offset 0: two rows drawn from the tied group.
    ProfileCompare.tieWindow(
      left,
      left,
      reference,
      width = 5,
      keyCount = 1,
      limit = 2,
      offset = 0,
    ) shouldBe true
  }

  it should "validate a LIMIT from a large all-tied reference" in {
    val reference: Vector[Vector[String]] = (0 until 5000).toVector.map { i =>
      Vector(
        i.toString,
        (i % 10000).toString,
        "1",
        (i % 10).toString,
        (800 + i % 200).toString,
        "1",
        "1",
      )
    }
    val left = Vector(
      Vector("4999", "4999", "1", "9", "999"),
      Vector("1234", "1234", "1", "4", "834"),
    )
    ProfileCompare.tieWindow(
      left,
      left,
      reference,
      width = 5,
      keyCount = 1,
      limit = 2,
      offset = 0,
    ) shouldBe true
    ProfileCompare.tieWindow(
      Vector(Vector("4999", "4999", "1", "9", "998"), Vector("1234", "1234", "1", "4", "834")),
      left,
      reference,
      width = 5,
      keyCount = 1,
      limit = 2,
      offset = 0,
    ) shouldBe false
  }
