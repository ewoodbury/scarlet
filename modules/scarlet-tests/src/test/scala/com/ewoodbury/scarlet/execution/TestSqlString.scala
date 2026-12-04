package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL UPPER, LOWER, TRIM, LTRIM, and RTRIM on both paths. Results match optimize off, the row
 * path, and a small DuckDB oracle. A non-string argument names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlString extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "upper and lower" should "map a mixed string, an empty string, and a null" in {
    val sql = "select k, upper(w) as u, lower(w) as l from words order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("ABC"), Cell.Utf8("abc")),
      Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("STRA\u1e9eE"), Cell.Utf8("straße")),
    )
    check(sql, expected)
  }

  "trim" should "drop spaces from both ends and keep a tab" in {
    val sql =
      """select k,
        |  trim(w) as t,
        |  ltrim(w) as lt,
        |  rtrim(w) as rt
        |from pads order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hi"), Cell.Utf8("hi  "), Cell.Utf8("  hi")),
      Vector(Cell.Int32(2), Cell.Utf8("\thi\t"), Cell.Utf8("\thi\t"), Cell.Utf8("\thi\t")),
      Vector(Cell.Int32(3), Cell.Utf8("hi"), Cell.Utf8("hi\u00a0"), Cell.Utf8("\u00a0hi")),
      Vector(Cell.Int32(4), Cell.Null, Cell.Null, Cell.Null),
    )
    check(sql, expected)
  }

  "trim with a character list" should "drop those code points from the named ends" in {
    val sql =
      """select k,
        |  trim(w, 'xy') as t,
        |  ltrim(w, 'x') as lt,
        |  rtrim(w, 'y') as rt,
        |  trim(both 'x' from w) as bothx
        |from cuts order by k""".stripMargin
    val expected = List(
      Vector(
        Cell.Int32(1),
        Cell.Utf8("hi"),
        Cell.Utf8("hiyy"),
        Cell.Utf8("xxhi"),
        Cell.Utf8("hiyy"),
      ),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Null, Cell.Null),
    )
    check(sql, expected)
  }

  "trim leading and trailing" should "keep the other end" in {
    val sql =
      """select k,
        |  trim(leading from w) as leading_end,
        |  trim(trailing from w) as trailing_end,
        |  trim(both from w) as both_ends
        |from pads order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hi  "), Cell.Utf8("  hi"), Cell.Utf8("hi")),
      Vector(Cell.Int32(2), Cell.Utf8("\thi\t"), Cell.Utf8("\thi\t"), Cell.Utf8("\thi\t")),
      Vector(Cell.Int32(3), Cell.Utf8("hi\u00a0"), Cell.Utf8("\u00a0hi"), Cell.Utf8("hi")),
      Vector(Cell.Int32(4), Cell.Null, Cell.Null, Cell.Null),
    )
    check(sql, expected)
  }

  "a folded literal" should "upper and trim in the select list" in {
    val sql = "select k, upper('AbC') as u, trim('  hi  ') as t from words order by k"
    val (columnar, _) = rows(sql, words, optimize = true)
    columnar.map(row => row.lift(1) -> row.lift(2)).distinct shouldBe List(
      (Some(Cell.Utf8("ABC")), Some(Cell.Utf8("hi"))),
    )
    sameRows(columnar, DuckConformance.query(sql, words, Set.empty)) shouldBe true
  }

  "an int column" should "name the kind" in {
    refused("select upper(k) from words", "upper of Int32 is not supported")
    refused("select trim(k) from words", "trim of Int32 is not supported")
  }

  private def check(sql: String, expected: List[Vector[Cell]]): Unit =
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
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
      val _ = Sql.run(sql, tables)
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

  private def tables: Map[String, DistCollection[WideRow]] = words ++ pads ++ cuts

  private def words: Map[String, DistCollection[WideRow]] =
    Map(
      "words" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableStrings(
            "w",
            Array("AbC", "", "", "straße"),
            Array(true, true, false, true),
          ),
        ),
        2,
      ),
    )

  private def pads: Map[String, DistCollection[WideRow]] =
    Map(
      "pads" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableStrings(
            "w",
            Array("  hi  ", "\thi\t", "\u00a0hi\u00a0", ""),
            Array(true, true, true, false),
          ),
        ),
        2,
      ),
    )

  private def cuts: Map[String, DistCollection[WideRow]] =
    Map(
      "cuts" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.nullableStrings("w", Array("xxhiyy", ""), Array(true, false)),
        ),
        1,
      ),
    )
