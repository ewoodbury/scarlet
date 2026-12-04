package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * SQL REPLACE on both paths. Results match optimize off, the row path, and a small DuckDB oracle.
 * Replacements are non-overlapping and left-to-right. An empty search leaves the string. A null
 * side is null. A non-string argument names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlReplace extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlQueryCheck:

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

  "replace" should "substitute a search, including empty, overlapping, and a null" in {
    val sql = "select k, replace(w, f, t) as r from subs order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("heLLo")),
      Vector(Cell.Int32(2), Cell.Utf8("heLo")),
      Vector(Cell.Int32(3), Cell.Utf8("hello")),
      Vector(Cell.Int32(4), Cell.Utf8("hello")),
      Vector(Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Null),
      Vector(Cell.Int32(7), Cell.Null),
      Vector(Cell.Int32(8), Cell.Utf8("strasse")),
      Vector(Cell.Int32(9), Cell.Utf8("ba")),
      Vector(Cell.Int32(10), Cell.Utf8("ccc")),
    )
    check(sql, expected, subs)
  }

  "a folded literal" should "replace in the select list" in {
    val sql =
      "select k, replace('hello', 'll', 'L') as r, replace('hello', '', 'X') as empty, replace('hello', NULL, 'x') as missing from subs"
    val (columnar, _) = rows(sql, subs, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Utf8("heLo")), Some(Cell.Utf8("hello")), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, subs, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind or the function" in {
    refused("select replace(k, f, t) from subs", "replace of Int32 is not supported", subs)
    refused("select replace(w, k, t) from subs", "replace of Int32 is not supported", subs)
    refused("select replace(w, f) from subs", "Function is not supported", subs)
    refused("select replace(w) from subs", "Function is not supported", subs)
  }

  private def subs: Map[String, DistCollection[WideRow]] =
    Map(
      "subs" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)),
          WideInput.nullableStrings(
            "w",
            Array(
              "hello",
              "hello",
              "hello",
              "hello",
              "",
              "hello",
              "hello",
              "straße",
              "aaa",
              "ababab",
            ),
            Array(true, true, true, true, false, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "f",
            Array("l", "ll", "", "z", "l", "", "l", "ß", "aa", "ab"),
            Array(true, true, true, true, true, false, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "t",
            Array("L", "L", "X", "x", "L", "L", "", "ss", "b", "c"),
            Array(true, true, true, true, true, true, false, true, true, true),
          ),
        ),
        2,
      ),
    )
