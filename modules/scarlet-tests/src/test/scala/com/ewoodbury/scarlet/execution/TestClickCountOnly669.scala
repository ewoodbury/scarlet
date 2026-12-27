package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A bare `count(*)` group reads no measure column, so a group key whose sum overflows a long does
 * not fail the count (assignment 669, ClickBench Q15-Q18 and Q40). A requested integer sum still
 * refuses overflow.
 */
class TestClickCountOnly669 extends AnyFlatSpec with Matchers with SqlBatch:

  private val big = Long.MaxValue - 3L
  private val top = Cell.Int64(big)

  // UserID-like keys: the key sum inside the `big` groups overflows a long.
  private def hits: Map[String, Dataset[Row]] =
    table(2)(
      WideInput.longs("u", Array(big, big, big, 7L, 7L, 9L, big, big)),
      WideInput.strings("p", Array("a", "a", "b", "a", "b", "a", "b", "b")),
      WideInput.ints("m", Array(1, 2, 1, 1, 2, 1, 1, 2)),
      WideInput.longs("d", Array(5L, 5L, 6L, 5L, 6L, 6L, 5L, 6L)),
    )

  /** Both paths, which must agree. */
  private def rows(sql: String): List[Vector[Cell]] =
    val columnar = run(sql, columnar = true)
    val plain = run(sql, columnar = false)
    columnar shouldBe plain
    columnar

  private def run(sql: String, columnar: Boolean): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, hits) match
      case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
      case QueryResult.Value(_, _) => fail(s"expected rows: $sql")

  private def overflow(sql: String): Unit =
    val failure = intercept[IllegalArgumentException] {
      val _ = run(sql, columnar = true)
    }
    withClue(sql)(failure.getMessage should include("sum overflows 64-bit integer"))

  "count(*) by one long key (Q15)" should "count without summing the key" in {
    rows("select u, count(*) from t group by u order by count(*) desc limit 10") shouldBe List(
      Vector(top, Cell.Int64(5L)),
      Vector(Cell.Int64(7L), Cell.Int64(2L)),
      Vector(Cell.Int64(9L), Cell.Int64(1L)),
    )
  }

  "count(*) by a long and a string key (Q16, Q17)" should "count without summing the key" in {
    val expected = Set(
      Vector(top, Cell.Utf8("a"), Cell.Int64(2L)),
      Vector(top, Cell.Utf8("b"), Cell.Int64(3L)),
      Vector(Cell.Int64(7L), Cell.Utf8("a"), Cell.Int64(1L)),
      Vector(Cell.Int64(7L), Cell.Utf8("b"), Cell.Int64(1L)),
      Vector(Cell.Int64(9L), Cell.Utf8("a"), Cell.Int64(1L)),
    )
    rows(
      "select u, p, count(*) from t group by u, p order by count(*) desc, u, p limit 10",
    ).toSet shouldBe expected
    rows("select u, p, count(*) from t group by u, p limit 10").toSet shouldBe expected
  }

  "count(*) by three keys (Q18)" should "count without summing the key" in {
    rows(
      "select u, m, p, count(*) from t group by u, m, p order by count(*) desc, u, m, p limit 10",
    ).toSet shouldBe Set(
      Vector(top, Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(1L)),
      Vector(top, Cell.Int32(2), Cell.Utf8("a"), Cell.Int64(1L)),
      Vector(top, Cell.Int32(1), Cell.Utf8("b"), Cell.Int64(2L)),
      Vector(top, Cell.Int32(2), Cell.Utf8("b"), Cell.Int64(1L)),
      Vector(Cell.Int64(7L), Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(1L)),
      Vector(Cell.Int64(7L), Cell.Int32(2), Cell.Utf8("b"), Cell.Int64(1L)),
      Vector(Cell.Int64(9L), Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(1L)),
    )
  }

  "count(*) by two long keys (Q40)" should "count without summing the key" in {
    rows(
      "select u, d, count(*) as c from t group by u, d order by c desc, u, d limit 10",
    ).toSet shouldBe Set(
      Vector(top, Cell.Int64(5L), Cell.Int64(3L)),
      Vector(top, Cell.Int64(6L), Cell.Int64(2L)),
      Vector(Cell.Int64(7L), Cell.Int64(5L), Cell.Int64(1L)),
      Vector(Cell.Int64(7L), Cell.Int64(6L), Cell.Int64(1L)),
      Vector(Cell.Int64(9L), Cell.Int64(6L), Cell.Int64(1L)),
    )
  }

  "count(*) with HAVING on the count" should "not sum the key" in {
    rows(
      "select u, count(*) as c from t group by u having count(*) > 1 order by c desc, u",
    ) shouldBe List(
      Vector(top, Cell.Int64(5L)),
      Vector(Cell.Int64(7L), Cell.Int64(2L)),
    )
    rows(
      "select u, p, count(*) as c from t group by u, p having count(*) >= 2 order by c, u, p",
    ) shouldBe List(
      Vector(top, Cell.Utf8("a"), Cell.Int64(2L)),
      Vector(top, Cell.Utf8("b"), Cell.Int64(3L)),
    )
  }

  it should "compute a min or max that only HAVING reads" in {
    rows(
      "select u, count(*) as c from t group by u having max(m) > 1 order by c desc, u",
    ) shouldBe List(
      Vector(top, Cell.Int64(5L)),
      Vector(Cell.Int64(7L), Cell.Int64(2L)),
    )
    rows(
      "select u, count(*) as c from t group by u having min(d) > 5 order by c desc, u",
    ) shouldBe List(
      Vector(Cell.Int64(9L), Cell.Int64(1L)),
    )
  }

  "a requested integer sum" should "still refuse overflow" in {
    overflow("select u, sum(u) from t group by u")
    overflow("select u, count(*), sum(u) from t group by u")
    overflow("select u, p, sum(u) from t group by u, p")
    overflow("select u, m, p, sum(u) from t group by u, m, p")
    overflow("select u, d, sum(u) from t group by u, d")
    overflow("select u, count(*) from t group by u having sum(u) > 1")
  }
