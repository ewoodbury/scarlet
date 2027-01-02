package com.ewoodbury.scarlet.execution

import java.nio.file.Path

import scala.concurrent.duration.*

import org.scalatest.concurrent.TimeLimits.failAfter
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TestProfileCompare extends AnyFlatSpec with Matchers:

  private def rows(values: String*): Vector[Vector[String]] =
    values.toVector.map(_.split('|').toVector)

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

  // Reference rows carry the projected columns, then one column per sort key, then the rank.
  private val countReference = rows("a|10|10|1", "b|5|5|2", "c|5|5|2")

  "tie-limit validation" should "accept a valid tie subset at the cutoff" in {
    val scarlet = rows("a|10", "b|5")
    val duck = rows("a|10", "c|5")
    ProfileCompare.tieWindow(
      scarlet,
      duck,
      countReference,
      2,
      1,
      limit = 2,
      offset = 0,
    ) shouldBe true
  }

  it should "reject a wrong row at the cutoff" in {
    ProfileCompare.tieWindow(
      rows("a|10", "z|5"),
      rows("a|10", "c|5"),
      countReference,
      2,
      1,
      2,
      0,
    ) shouldBe false
  }

  it should "reject a wrong row before the cutoff" in {
    ProfileCompare.tieWindow(
      rows("x|10", "b|5"),
      rows("a|10", "c|5"),
      countReference,
      2,
      1,
      2,
      0,
    ) shouldBe false
  }

  it should "reject a wrong row count or unsorted output" in {
    val duck = rows("a|10", "c|5")
    ProfileCompare.tieWindow(rows("a|10"), duck, countReference, 2, 1, 2, 0) shouldBe false
    ProfileCompare.tieWindow(rows("b|5", "a|10"), duck, countReference, 2, 1, 2, 0) shouldBe false
  }

  it should "validate a large all-tied cutoff quickly" in {
    val tied = 200000
    val reference = (0 until tied).toVector.map(i => Vector(s"r$i", "1", "1", "1"))
    val first = reference.take(50).map(_.take(2))
    val second = reference.slice(50000, 50050).map(_.take(2))
    failAfter(10.seconds) {
      ProfileCompare.tieWindow(first, second, reference, 2, 1, 50, 0) shouldBe true
    }
  }

  it should "reject a worse secondary key even when the first key ties" in {
    // ORDER BY t, p LIMIT 3. (1, a) rows tie on both keys; the cutoff (1, b) ties on t only.
    val reference = rows("x|1|a|1|a|1", "y|1|a|1|a|1", "z|1|b|1|b|3", "w|1|b|1|b|3", "v|1|c|1|c|5")
    val duck = rows("x|1|a", "y|1|a", "z|1|b")
    ProfileCompare.tieWindow(
      rows("y|1|a", "x|1|a", "w|1|b"),
      duck,
      reference,
      3,
      2,
      3,
      0,
    ) shouldBe true
    // (1, c) ties the cutoff on t but is worse on p.
    ProfileCompare.tieWindow(
      rows("x|1|a", "y|1|a", "v|1|c"),
      duck,
      reference,
      3,
      2,
      3,
      0,
    ) shouldBe false
    // Dropping a required (1, a) row for a cutoff-key row is rejected.
    ProfileCompare.tieWindow(
      rows("x|1|a", "z|1|b", "w|1|b"),
      duck,
      reference,
      3,
      2,
      3,
      0,
    ) shouldBe false
    // A cutoff-key row placed before the strictly earlier group is rejected.
    ProfileCompare.tieWindow(
      rows("z|1|b", "x|1|a", "y|1|a"),
      duck,
      reference,
      3,
      2,
      3,
      0,
    ) shouldBe false
  }

  it should "reject a duplicate cutoff row when the reference has one copy" in {
    val scarlet = rows("a|10", "b|5", "b|5")
    val duck = rows("a|10", "b|5", "c|5")
    val reference = rows("a|10|10|1", "b|5|5|2", "c|5|5|2", "d|5|5|2")
    ProfileCompare.tieWindow(rows("a|10", "b|5", "d|5"), duck, reference, 2, 1, 3, 0) shouldBe true
    ProfileCompare.tieWindow(scarlet, duck, reference, 2, 1, 3, 0) shouldBe false
  }

  "LIMIT OFFSET validation" should "compare the offset window, including ties at both boundaries" in {
    // Ordered reference by k: positions 0..6. Window OFFSET 2 LIMIT 2 is positions 2 and 3.
    // k: a1=1, a2=2, b1=3, b2=3, b3=3, c1=4, d1=5
    val reference =
      rows("a1|1|1|1", "a2|2|2|2", "b1|3|3|3", "b2|3|3|3", "b3|3|3|3", "c1|4|4|6", "d1|5|5|7")
    // Position 2 starts inside the k=3 group, position 3 ends inside it: any two of b1, b2, b3.
    ProfileCompare.tieWindow(
      rows("b2|3", "b3|3"),
      rows("b1|3", "b2|3"),
      reference,
      2,
      1,
      2,
      2,
    ) shouldBe true
    // A row from before the window start boundary is rejected.
    ProfileCompare.tieWindow(
      rows("a2|2", "b1|3"),
      rows("b1|3", "b2|3"),
      reference,
      2,
      1,
      2,
      2,
    ) shouldBe false
    // A row after the window end is rejected.
    ProfileCompare.tieWindow(
      rows("b1|3", "c1|4"),
      rows("b1|3", "b2|3"),
      reference,
      2,
      1,
      2,
      2,
    ) shouldBe false
    // The suffix left by an unstripped OFFSET (positions 4.. of the offset result) is rejected.
    ProfileCompare.tieWindow(
      rows("c1|4", "d1|5"),
      rows("b1|3", "b2|3"),
      reference,
      2,
      1,
      2,
      2,
    ) shouldBe false
  }

  it should "strip both LIMIT and OFFSET from the reference and bound it by rank" in {
    val sql = "SELECT URL FROM hits GROUP BY URL ORDER BY PageViews DESC LIMIT 10 OFFSET 1000;"
    ProfileCompare.limitOffset(sql) shouldBe Some((10, 1000))
    ProfileCompare.stripLimitOffset(
      sql,
    ) shouldBe "SELECT URL FROM hits GROUP BY URL ORDER BY PageViews DESC"
    ProfileCompare.hasOffset(sql) shouldBe true
    val reference = ProfileCompare.tieReferenceSql(sql).getOrElse("")
    reference should include("__profile_rank <= 1010")
    reference should include("(PageViews) AS __pk0")
    reference.toLowerCase(java.util.Locale.ROOT) should not include "offset 1000"
    reference.toLowerCase(java.util.Locale.ROOT) should not include "limit 10"
  }

  "unordered limit validation" should "accept any distinct rows from the full result" in {
    val reference = rows("a", "b", "c")
    ProfileCompare.unorderedLimit(rows("c", "a"), rows("a", "b"), reference, 2) shouldBe true
    ProfileCompare.unorderedLimit(rows("z", "a"), rows("a", "b"), reference, 2) shouldBe false
    ProfileCompare.unorderedLimit(rows("a", "a"), rows("a", "b"), reference, 2) shouldBe false
  }

  "order key parsing" should "read every key with its direction" in {
    ProfileCompare.orderItems(
      "SELECT p FROM hits WHERE p <> '' ORDER BY EventTime, SearchPhrase DESC LIMIT 10",
    ) shouldBe
      Vector(
        ProfileCompare.OrderItem("EventTime", descending = false, None),
        ProfileCompare.OrderItem("SearchPhrase", descending = true, None),
      )
    ProfileCompare.orderItems("SELECT a FROM t ORDER BY a") shouldBe
      Vector(ProfileCompare.OrderItem("a", descending = false, None))
    ProfileCompare.hasOrderBy("SELECT a FROM t LIMIT 3") shouldBe false
  }

  it should "append hidden sort keys and resolve aliases" in {
    ProfileCompare.appendOrderKeys(
      "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime, SearchPhrase",
    ) shouldBe Some(
      "SELECT SearchPhrase, (EventTime) AS __pk0, (SearchPhrase) AS __pk1 FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime, SearchPhrase",
    )
    ProfileCompare.appendOrderKeys(
      "SELECT n_name, sum(x) AS revenue FROM t GROUP BY n_name ORDER BY revenue DESC;",
    ) shouldBe
      Some(
        "SELECT n_name, sum(x) AS revenue, (sum(x)) AS __pk0 FROM t GROUP BY n_name ORDER BY revenue DESC",
      )
  }

  "tie status" should "return false when there is no order key column" in {
    val left = rows("b", "a")
    val right = rows("a", "b")
    ProfileCompare.keysAgree(left, right, None) shouldBe false
    ProfileCompare.orderKeyIndexes(
      "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 10",
      Vector("SearchPhrase"),
      1,
    ) shouldBe Option.empty[Vector[Int]]
  }

  it should "compare every projected sort key position by position" in {
    val sql = "SELECT t, p FROM hits ORDER BY t, p"
    val indexes = ProfileCompare.orderKeyIndexes(sql, Vector.empty, 2)
    indexes shouldBe Some(Vector(0, 1))
    ProfileCompare.keysAgree(rows("1|a", "1|b"), rows("1|b", "1|a"), indexes) shouldBe false
    ProfileCompare.keysAgree(rows("1|a", "1|a"), rows("1|a", "1|a"), indexes) shouldBe true
  }

  "hits path resolution" should "use the generated file when unset" in {
    val generated = Path.of("generated.parquet")
    ProfileCompare.resolveHitsPath(None, generated, _ => false) shouldBe Right[String, Path](
      generated,
    )
  }

  it should "use a set path that exists and fail cleanly when missing" in {
    val provided = Path.of("real-hits.parquet")
    ProfileCompare.resolveHitsPath(
      Some("real-hits.parquet"),
      Path.of("g"),
      _ => true,
    ) shouldBe Right[String, Path](provided)
    ProfileCompare.resolveHitsPath(Some("missing.parquet"), Path.of("g"), _ => false) match
      case Left(message) => message should include("PROFILE_HITS_PATH")
      case Right(_) => fail("expected a missing-file failure")
  }
