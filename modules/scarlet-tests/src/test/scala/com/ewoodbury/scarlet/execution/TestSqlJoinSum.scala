package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * `sum(left + right)` over an int-key inner join is two per-key table products. Each case checks
 * the SQL value against the pairs written out here: a null key or value drops the pair, a key with
 * no match adds nothing, and an int add that could wrap keeps the per-pair wrap.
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

  private def pairs(f: (Int, Int) => Long): Long =
    (for
      l <- 0 until rows
      r <- rightKeys.indices
      if leftKeyed(l) && rightKeyed(r) && leftValued(l) && rightValued(r)
      if leftKeys(l) == rightKeys(r)
    yield f(leftValues(l), rightValues(r))).sum

  private def tables(left: Array[Int], right: Array[Int]): Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableInts("k", leftKeys, leftKeyed),
          WideInput.nullableInts("v", left, leftValued),
        ),
        3,
      ),
      "s" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableInts("k", rightKeys, rightKeyed),
          WideInput.nullableInts("w", right, rightValued),
        ),
        2,
      ),
    )

  private def value(sql: String, source: Map[String, DistCollection[WideRow]]): String =
    Sql.run(sql, source) match
      case SqlResult.Value(result, _) => result.toString
      case SqlResult.Rows(_) => fail(s"expected a value: $sql")

  "an int join sum" should "add each side once per match on the other side" in {
    val source = tables(leftValues, rightValues)
    value("select sum(t.v * 31 + s.w) from t join s on t.k = s.k", source) shouldBe
      pairs((a, b) => (a * 31 + b).toLong).toString
    value("select sum(s.w + t.v) from s join t on s.k = t.k", source) shouldBe
      pairs((a, b) => (a + b).toLong).toString
  }

  it should "keep the per-pair int wrap when the ranges could overflow" in {
    val big = leftValues.map(v => Int.MaxValue - 1000 + v)
    value("select sum(t.v + s.w) from t join s on t.k = s.k", tables(big, rightValues)) shouldBe
      pairs((a, b) => (Int.MaxValue - 1000 + a + b).toLong).toString
  }

  it should "sum long sides in the long ring" in {
    val wide = Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableInts("k", leftKeys, leftKeyed),
          WideInput.nullableLongs("v", leftValues.map(v => v * 4000000000000L), leftValued),
        ),
        3,
      ),
      "s" -> DistCollection.ofColumns(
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
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 99)),
          WideInput.ints("v", Array(10, 20, 30)),
          WideInput.ints("d", Array(2, 5, 0)),
        ),
        2,
      ),
      "s" -> DistCollection.ofColumns(
        Vector(WideInput.ints("k", Array(1, 2, 2)), WideInput.ints("w", Array(1, 2, 3))),
        1,
      ),
    )
    value("select sum(t.v / t.d + s.w) from t join s on t.k = s.k", source) shouldBe
      (5 + 1 + 4 + 2 + 4 + 3).toString
  }
