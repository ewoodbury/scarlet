package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * SQL CONCAT_WS on both paths. Results match optimize off, the row path, and a small DuckDB
 * oracle. A null separator is null. Null values are skipped. When every value is null the result
 * is empty. An empty value is kept and still takes a separator. A non-string argument names the
 * kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlConcatWs extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlQueryCheck:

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
    check(sql, expected, joined)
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
    refusedAtCollect("select concat_ws() from joined", "Function is not supported", joined)
    refusedAtCollect("select concat_ws(s) from joined", "Function is not supported", joined)
    refusedAtCollect(
      "select concat_ws(k, a, b) from joined",
      "concat_ws of Int32 is not supported",
      joined,
    )
    refusedAtCollect(
      "select concat_ws(s, k, b) from joined",
      "concat_ws of Int32 is not supported",
      joined,
    )
  }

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
