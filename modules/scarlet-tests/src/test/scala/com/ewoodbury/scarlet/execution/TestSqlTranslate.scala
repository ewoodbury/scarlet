package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL TRANSLATE on both paths. Results match optimize off, the row path, and a small DuckDB
 * oracle. Mapping is by Unicode code point. A repeated from character keeps the first mapping. A
 * shorter to list deletes. A longer to list ignores the extra. An empty from leaves the string. A
 * null side is null. A non-string argument names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlTranslate extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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
    check(sql, expected)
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
    refused("select translate(k, f, t) from maps", "translate of Int32 is not supported")
    refused("select translate(w, k, t) from maps", "translate of Int32 is not supported")
    refused("select translate(w, f) from maps", "Function is not supported")
    refused("select translate(w) from maps", "Function is not supported")
  }

  private def check(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, DistCollection[WideRow]] = maps,
  ): Unit =
    val (columnar, shape) = rows(sql, input, optimize = true)
    val (plain, _) = rows(sql, input, optimize = false)
    val (rowPath, _) = rows(sql, input, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, input, Set.empty)) shouldBe true
    shape should include("WideCompute")

  private def rows(
      sql: String,
      input: Map[String, DistCollection[WideRow]],
      optimize: Boolean,
      columnar: Boolean = true,
  ): (List[Vector[Cell]], String) =
    ScarletConf.set(base.copy(optimize = optimize, columnarExecution = columnar))
    Sql.run(sql, input) match
      case SqlResult.Rows(result) =>
        val lowered = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        (result.collect().toList.map(_.cells), lowered)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def refused(sql: String, node: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(sql, maps)
    }
    thrown.getMessage should include(node)

  private def sameRows(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameRow(a, b))

  private def sameRow(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameCell(a, b))

  private def sameCell(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Null, Cell.Null) => true
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case _ => left == right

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
