package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * SQL TRANSLATE on both paths. Results match optimize off, the row path, and a small DuckDB
 * oracle. Mapping is by Unicode code point. A repeated from character keeps the first mapping. A
 * shorter to list deletes. A longer to list ignores the extra. An empty from leaves the string. A
 * null side is null. A non-string argument names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlTranslate
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with SqlQueryCheck:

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

  "translate" should "map code points, including a shorter to, a first-wins from, and a null" in {
    val sql = "select k, translate(w, f, t) as r from maps order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hXYYo")),
      Vector(Cell.Int32(2), Cell.Utf8("hXo")),
      Vector(Cell.Int32(3), Cell.Utf8("hXYYo")),
      Vector(Cell.Int32(4), Cell.Utf8("hello")),
      Vector(Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Null),
      Vector(Cell.Int32(7), Cell.Null),
      Vector(Cell.Int32(8), Cell.Utf8("strase")),
      Vector(Cell.Int32(9), Cell.Utf8("e!x")),
      Vector(Cell.Int32(10), Cell.Utf8("XXX")),
      Vector(Cell.Int32(11), Cell.Utf8("Yx")),
      Vector(Cell.Int32(12), Cell.Utf8("heXXo")),
    )
    check(sql, expected, maps)
  }

  "a folded literal" should "translate in the select list" in {
    val sql =
      "select k, translate('hello', 'el', 'XY') as r, translate('hello', '', 'X') as empty, translate('hello', NULL, 'x') as missing from maps"
    val (columnar, _) = rows(sql, maps, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List(
      (Some(Cell.Utf8("hXYYo")), Some(Cell.Utf8("hello")), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, maps, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind or the function" in {
    refused("select translate(k, f, t) from maps", "translate of Int32 is not supported", maps)
    refused("select translate(w, k, t) from maps", "translate of Int32 is not supported", maps)
    refused("select translate(w, f) from maps", "Function is not supported", maps)
    refused("select translate(w) from maps", "Function is not supported", maps)
  }

  private def maps: Map[String, DistCollection[WideRow]] =
    Map(
      "maps" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)),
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
              "e\u0301x",
              "aaa",
              "\uD83D\uDE00x",
              "hello",
            ),
            Array(true, true, true, true, false, true, true, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "f",
            Array("el", "el", "el", "", "el", "", "el", "ß", "\u0301", "aa", "\uD83D\uDE00", "ll"),
            Array(true, true, true, true, true, false, true, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "t",
            Array("XY", "X", "XYZ", "X", "XY", "XY", "", "ss", "!", "XY", "Y", "XY"),
            Array(true, true, true, true, true, true, false, true, true, true, true, true),
          ),
        ),
        2,
      ),
    )
