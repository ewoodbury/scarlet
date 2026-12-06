package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * SQL IS NULL and IS NOT NULL are a boolean compute that is never unknown. Results match optimize
 * off, the row path, and a small DuckDB oracle. A comparison with a missing value stays unknown;
 * IS NULL of that value is true.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlIsNull extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlQueryCheck:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "is null" should "flag a missing value and keep a present one false" in {
    val sql = "select k, q, q is null as missing from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Bool(true)),
      Vector(Cell.Int32(3), Cell.Int32(4), Cell.Bool(false)),
    )
    agreePaths(sql, expected, nums) should include("WideCompute")
  }

  "is not null" should "keep only present values" in {
    val sql = "select k, q from nums where q is not null order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(3), Cell.Int32(4)),
    )
    val _ = agreePaths(sql, expected, nums)
  }

  "where is null" should "keep only missing values" in {
    val sql = "select k from nums where q is null order by k"
    val expected = List(Vector(Cell.Int32(2)))
    val _ = agreePaths(sql, expected, nums)
  }

  "a searched case" should "take the else arm when the value is present" in {
    val sql =
      "select k, case when q is null then 0 else q end as filled from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(3), Cell.Int32(4)),
    )
    agreePaths(sql, expected, nums) should include("WideCompute")
  }

  "is null of an expression" should "be true when an input is missing" in {
    val sql = "select k, (q + 1) is null as missing from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Bool(true)),
      Vector(Cell.Int32(3), Cell.Bool(false)),
    )
    val _ = agreePaths(sql, expected, nums)
  }

  "not is null" should "agree with is not null" in {
    val sql = "select k from nums where not q is null order by k"
    val expected = List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)))
    val _ = agreePaths(sql, expected, nums)
  }

  private def nums: Map[String, DistCollection[WideRow]] =
    Map(
      "nums" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts("q", Array(10, 0, 4), Array(true, false, true)),
        ),
        1,
      ),
    )
