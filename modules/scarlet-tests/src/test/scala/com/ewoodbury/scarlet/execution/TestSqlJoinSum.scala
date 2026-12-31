package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * `sum(left + right)` over an int-key inner join. Each case checks the SQL value against the pairs
 * written out here: a null key or value drops the pair, a key with no match adds nothing, an int
 * add that overflows raises, and a divide runs only on rows the join keeps.
 */
class TestSqlJoinSum extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val rows = 3000
  private val leftKeys = Array.tabulate(rows)(row => (row * 37) % 101 - 5)
  private val leftKeyed = Array.tabulate(rows)(row => row % 17 != 0)
  private val leftValues = Array.tabulate(rows)(row => (row * 7919) % 2001 - 1000)
  private val leftValued = Array.tabulate(rows)(row => row % 19 != 0)
  private val rightKeys = Array.tabulate(400)(row => row % 90)
  private val rightKeyed = Array.tabulate(400)(row => row % 23 != 0)
  private val rightValues = Array.tabulate(400)(row => (row * 31) % 97 - 40)
  private val rightValued = Array.tabulate(400)(row => row % 29 != 0)

  private def pairs(f: (Int, Int) => Long): Long = matched(true, true)(f)

  /** Sum over key matches; a side whose value the expression reads must have it present. */
  private def matched(readsLeft: Boolean, readsRight: Boolean)(f: (Int, Int) => Long): Long =
    (for
      l <- 0 until rows
      r <- rightKeys.indices
      if leftKeyed(l) && rightKeyed(r) && (leftValued(l) || !readsLeft)
      if rightValued(r) || !readsRight
      if leftKeys(l) == rightKeys(r)
    yield f(leftValues(l), rightValues(r))).sum

  private def tables(left: Array[Int], right: Array[Int]): Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", leftKeys, leftKeyed),
          WideInput.nullableInts("v", left, leftValued),
        ),
        3,
      ),
      "s" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", rightKeys, rightKeyed),
          WideInput.nullableInts("w", right, rightValued),
        ),
        2,
      ),
    )

  private def value(sql: String, source: Map[String, Dataset[Row]]): String =
    Sql.run(sql, source) match
      case QueryResult.Value(Some(result), _) => result.toString
      case QueryResult.Value(None, _) => "null"
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")

  "an int join sum" should "add each side once per match on the other side" in {
    val source = tables(leftValues, rightValues)
    value("select sum(t.v * 31 + s.w) from t join s on t.k = s.k", source) shouldBe
      pairs((a, b) => (a * 31 + b).toLong).toString
    value("select sum(s.w + t.v) from s join t on s.k = t.k", source) shouldBe
      pairs((a, b) => (a + b).toLong).toString
  }

  it should "sum one side's expression once per match on the other side" in {
    val source = tables(leftValues, rightValues)
    value("select sum(t.v * 3) from t join s on t.k = s.k", source) shouldBe
      matched(true, false)((a, _) => (a * 3).toLong).toString
    value("select sum(s.w) from t join s on t.k = s.k", source) shouldBe
      matched(false, true)((_, b) => b.toLong).toString
    value("select count(*) from t join s on t.k = s.k", source) shouldBe
      matched(false, false)((_, _) => 1L).toString
  }

  it should "subtract the right side and keep filters on either side" in {
    val source = tables(leftValues, rightValues)
    value("select sum(t.v - s.w) from t join s on t.k = s.k", source) shouldBe
      pairs((a, b) => (a - b).toLong).toString
    value(
      "select sum(t.v + s.w) from t join s on t.k = s.k where s.w > 3 and t.v < 100",
      source,
    ) shouldBe
      (for
        l <- 0 until rows
        r <- rightKeys.indices
        if leftKeyed(l) && rightKeyed(r) && leftValued(l) && rightValued(r)
        if leftKeys(l) == rightKeys(r) && rightValues(r) > 3 && leftValues(l) < 100
      yield (leftValues(l) + rightValues(r)).toLong).sum.toString
  }

  it should "sum nothing when a side is empty or nothing matches" in {
    val none = Array.fill(rows)(false)
    val source = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", leftKeys, none),
          WideInput.nullableInts("v", leftValues, leftValued),
        ),
        3,
      ),
      "s" -> tables(leftValues, rightValues)("s"),
    )
    value("select sum(t.v * 31 + s.w) from t join s on t.k = s.k", source) shouldBe "null"
    value(
      "select sum(t.v * 31 + s.w) from t join s on t.k = s.k where t.v > 5000",
      tables(leftValues, rightValues),
    ) shouldBe "null"
  }

  it should "leave an outer join on the staged rows" in {
    val source = tables(leftValues, rightValues).updated(
      "t",
      DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", leftKeys),
          WideInput.nullableInts("v", leftValues, leftValued),
        ),
        3,
      ),
    )
    def hits(l: Int) = rightKeys.indices.count(r => rightKeyed(r) && rightKeys(r) == leftKeys(l))
    val expected =
      (0 until rows).filter(leftValued).map(l => leftValues(l) * math.max(hits(l), 1L))
    value("select sum(t.v) from t left join s on t.k = s.k", source) shouldBe expected.sum.toString
  }

  it should "raise on a per-pair int overflow, as DuckDB does" in {
    val big = leftValues.map(v => Int.MaxValue - 1000 + v)
    val thrown = the[IllegalArgumentException] thrownBy
      value("select sum(t.v + s.w) from t join s on t.k = s.k", tables(big, rightValues))
    thrown.getMessage should include("integer overflow")
  }

  it should "sum long sides in the long ring" in {
    val wide = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", leftKeys, leftKeyed),
          WideInput.nullableLongs("v", leftValues.map(v => v * 4000000000000L), leftValued),
        ),
        3,
      ),
      "s" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", rightKeys, rightKeyed),
          WideInput.nullableLongs("w", rightValues.map(_.toLong), rightValued),
        ),
        2,
      ),
    )
    value("select sum(t.v + s.w) from t join s on t.k = s.k", wide) shouldBe
      pairs((a, b) => a * 4000000000000L + b).toString
  }

  it should "not divide on a left row the join drops" in {
    val source = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 99)),
          WideInput.ints("v", Array(10, 20, 30)),
          WideInput.ints("d", Array(2, 5, 0)),
        ),
        2,
      ),
      "s" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", Array(1, 2, 2)), WideInput.ints("w", Array(1, 2, 3))),
        1,
      ),
    )
    value("select sum(t.v // t.d + s.w) from t join s on t.k = s.k", source) shouldBe
      (5 + 1 + 4 + 2 + 4 + 3).toString
  }
