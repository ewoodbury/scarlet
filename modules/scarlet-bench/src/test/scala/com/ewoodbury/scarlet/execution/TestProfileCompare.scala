package com.ewoodbury.scarlet.execution

import java.nio.file.Path

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TestProfileCompare extends AnyFlatSpec with Matchers:

  "float tolerance" should "accept a difference within 1e-9 relative" in {
    ProfileCompare.cellsAgree("1.0", "1.0000000005") shouldBe true
    ProfileCompare.cellsAgree("1000000.0", "1000000.0005") shouldBe true
    ProfileCompare.cellsAgree("0.1", "0.10000000005") shouldBe true
  }

  it should "reject a difference outside 1e-9 relative" in {
    ProfileCompare.cellsAgree("1.0", "1.0000001") shouldBe false
    ProfileCompare.cellsAgree("1000000.0", "1000000.01") shouldBe false
  }

  it should "keep integers, strings, dates, and null exact" in {
    ProfileCompare.cellsAgree("1000000000", "1000000001") shouldBe false
    ProfileCompare.cellsAgree("abc", "abd") shouldBe false
    ProfileCompare.cellsAgree("null", "null") shouldBe true
    ProfileCompare.cellsAgree("null", "0") shouldBe false
    ProfileCompare.cellsAgree("2024-01-02", "2024-01-03") shouldBe false
    ProfileCompare.cellsAgree("1.5", "1.5") shouldBe true
  }

  it should "only match NaN and Infinity with themselves" in {
    ProfileCompare.cellsAgree("NaN", "NaN") shouldBe true
    ProfileCompare.cellsAgree("NaN", "1.0") shouldBe false
    ProfileCompare.cellsAgree("Infinity", "Infinity") shouldBe true
    ProfileCompare.cellsAgree("Infinity", "1e308") shouldBe false
  }

  "tie-limit validation" should "accept a valid tie subset at the cutoff" in {
    // Order by count DESC, limit 2; both engines agree on the first row and differ
    // only in which of the tied count=5 rows they return.
    val scarlet = Vector(Vector("a", "10"), Vector("b", "5"))
    val duck = Vector(Vector("a", "10"), Vector("c", "5"))
    val reference = Vector(Vector("a", "10"), Vector("b", "5"), Vector("c", "5"))
    ProfileCompare.tieLimit(scarlet, duck, reference, limit = 2, keyIndex = 1, descending = true) shouldBe true
  }

  it should "reject a wrong row at the cutoff" in {
    val scarlet = Vector(Vector("a", "10"), Vector("z", "5"))
    val duck = Vector(Vector("a", "10"), Vector("c", "5"))
    val reference = Vector(Vector("a", "10"), Vector("b", "5"), Vector("c", "5"))
    ProfileCompare.tieLimit(scarlet, duck, reference, limit = 2, keyIndex = 1, descending = true) shouldBe false
  }

  it should "reject a wrong row before the cutoff" in {
    val scarlet = Vector(Vector("x", "10"), Vector("b", "5"))
    val duck = Vector(Vector("a", "10"), Vector("c", "5"))
    val reference = Vector(Vector("a", "10"), Vector("b", "5"), Vector("c", "5"))
    ProfileCompare.tieLimit(scarlet, duck, reference, limit = 2, keyIndex = 1, descending = true) shouldBe false
  }

  it should "reject a wrong row count or unsorted output" in {
    val duck = Vector(Vector("a", "10"), Vector("c", "5"))
    val reference = Vector(Vector("a", "10"), Vector("b", "5"), Vector("c", "5"))
    ProfileCompare.tieLimit(Vector(Vector("a", "10")), duck, reference, 2, 1, true) shouldBe false
    ProfileCompare.tieLimit(Vector(Vector("b", "5"), Vector("a", "10")), duck, reference, 2, 1, true) shouldBe false
  }

  "unordered limit validation" should "accept any rows from the full result" in {
    val reference = Vector(Vector("a"), Vector("b"), Vector("c"))
    ProfileCompare.unorderedLimit(Vector(Vector("c"), Vector("a")), Vector(Vector("a"), Vector("b")), reference, 2) shouldBe true
    ProfileCompare.unorderedLimit(Vector(Vector("z"), Vector("a")), Vector(Vector("a"), Vector("b")), reference, 2) shouldBe false
  }

  "limit parsing" should "find LIMIT and build a tie-inclusive reference" in {
    ProfileCompare.limitOf("SELECT * FROM hits ORDER BY c DESC LIMIT 10") shouldBe Some(10)
    ProfileCompare.tieReferenceSql("SELECT * FROM hits ORDER BY c DESC LIMIT 10") shouldBe
      Some("SELECT * FROM hits ORDER BY c DESC")
    ProfileCompare.hasOffset("SELECT * FROM hits LIMIT 10 OFFSET 1000") shouldBe true
  }

  "hits path resolution" should "use the generated file when unset" in {
    val generated = Path.of("generated.parquet")
    ProfileCompare.resolveHitsPath(None, generated, _ => false) shouldBe Right[String, Path](generated)
  }

  it should "use a set path that exists and fail cleanly when missing" in {
    val provided = Path.of("real-hits.parquet")
    ProfileCompare.resolveHitsPath(Some("real-hits.parquet"), Path.of("g"), _ => true) shouldBe Right[String, Path](provided)
    ProfileCompare.resolveHitsPath(Some("missing.parquet"), Path.of("g"), _ => false) match
      case Left(message) => message should include("PROFILE_HITS_PATH")
      case Right(_) => fail("expected a missing-file failure")
  }
