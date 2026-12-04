package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL CONCAT_WS on both paths. Results match optimize off, the row path, and a small DuckDB
 * oracle. A null separator is null. Null values are skipped. When every value is null the result
 * is empty. An empty value is kept and still takes a separator. A non-string argument names the
 * kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlConcatWs extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "concat_ws" should "join present values with a separator and skip a null" in {
    val sql =
      """select k,
        |  concat_ws(s, a, b) as joined,
        |  concat_ws(s, a) as just_a,
        |  concat_ws(s, a, b, 'z') as tagged
        |from joined order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hi,there"), Cell.Utf8("hi"), Cell.Utf8("hi,there,z")),
      Vector(Cell.Int32(2), Cell.Utf8("hi"), Cell.Utf8("hi"), Cell.Utf8("hi,z")),
      Vector(Cell.Int32(3), Cell.Utf8("there"), Cell.Utf8(""), Cell.Utf8("there,z")),
      Vector(Cell.Int32(4), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("z")),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Utf8("a::"), Cell.Utf8("a"), Cell.Utf8("a::::z")),
      Vector(Cell.Int32(7), Cell.Utf8("xz"), Cell.Utf8("x"), Cell.Utf8("xzz")),
      Vector(Cell.Int32(8), Cell.Utf8(",z"), Cell.Utf8(""), Cell.Utf8(",z,z")),
    )
    check(sql, expected)
  }

  "a folded literal" should "concat_ws in the select list" in {
    val sql =
      "select k, concat_ws(',', 'a', 'b', NULL, 'c', '') as folded, concat_ws(NULL, a, b) as missing from joined"
    val (columnar, _) = rows(sql, joined, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2)))
      .distinct shouldBe List((Some(Cell.Utf8("a,b,c,")), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, joined, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind or the function" in {
    refused("select concat_ws() from joined", "Function is not supported")
    refused("select concat_ws(s) from joined", "Function is not supported")
    refused("select concat_ws(k, a, b) from joined", "concat_ws of Int32 is not supported")
    refused("select concat_ws(s, k, b) from joined", "concat_ws of Int32 is not supported")
  }

  private def check(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, DistCollection[WideRow]] = joined,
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
      Sql.run(sql, joined) match
        case SqlResult.Rows(result) =>
          val _ = result.collect()
        case SqlResult.Value(_, _) => fail("expected rows")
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

  private def joined: Map[String, DistCollection[WideRow]] =
    Map(
      "joined" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "s",
            Array(",", ",", ",", ",", "", "::", "", ","),
            Array(true, true, true, true, false, true, true, true),
          ),
          WideInput.nullableStrings(
            "a",
            Array("hi", "hi", "", "", "hi", "a", "x", ""),
            Array(true, true, false, false, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "b",
            Array("there", "", "there", "", "there", "", "z", "z"),
            Array(true, false, true, false, true, true, true, true),
          ),
        ),
        2,
      ),
    )
