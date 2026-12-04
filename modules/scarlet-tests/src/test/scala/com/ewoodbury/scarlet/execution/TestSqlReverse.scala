package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * SQL REVERSE on both paths. Results match optimize off, the row path, and a small DuckDB oracle.
 * The reverse is by Unicode grapheme cluster, so a combining mark stays with its base. A null
 * string is null. A non-string argument names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlReverse extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlQueryCheck:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
    sqlRel = true,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "reverse" should "reverse a string, including empty, a combining mark, and a null" in {
    val sql = "select k, reverse(w) as r from flipped order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("olleh")),
      Vector(Cell.Int32(2), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("eßarts")),
      Vector(Cell.Int32(5), Cell.Utf8("e\u0301")),
      Vector(Cell.Int32(6), Cell.Utf8("ba\u0301")),
    )
    check(sql, expected, flipped)
  }

  "a folded literal" should "reverse in the select list" in {
    val sql =
      "select k, reverse('hello') as r, reverse('e\u0301') as combining, reverse(NULL) as missing from flipped"
    val (columnar, _) = rows(sql, flipped, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List(
      (Some(Cell.Utf8("olleh")), Some(Cell.Utf8("e\u0301")), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, flipped, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind or the function" in {
    refused("select reverse(k) from flipped", "reverse of Int32 is not supported", flipped)
    refused("select reverse(w, w) from flipped", "Function is not supported", flipped)
  }

  private def flipped: Map[String, DistCollection[WideRow]] =
    Map(
      "flipped" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6)),
          WideInput.nullableStrings(
            "w",
            Array("hello", "", "", "straße", "e\u0301", "a\u0301b"),
            Array(true, true, false, true, true, true),
          ),
        ),
        2,
      ),
    )
