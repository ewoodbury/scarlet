package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * SQL POSITION, STRPOS, and INSTR on both paths. Results match optimize off, the row path, and a
 * small DuckDB oracle. POSITION takes the needle first in the IN form. STRPOS and INSTR take the
 * haystack first. The result is the 1-based UTF-16 start, or 0 if the needle is missing. An empty
 * needle is 1. A null side is null. A non-string argument names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlPosition extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlQueryCheck:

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

  "position, strpos, and instr" should "find a needle, including empty, a miss, and a null" in {
    val sql =
      "select k, position(n in w) as p, strpos(w, n) as s, instr(w, n) as i from finds order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(3), Cell.Int32(3), Cell.Int32(3)),
      Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(3), Cell.Int32(0), Cell.Int32(0), Cell.Int32(0)),
      Vector(Cell.Int32(4), Cell.Int32(0), Cell.Int32(0), Cell.Int32(0)),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(7), Cell.Int32(5), Cell.Int32(5), Cell.Int32(5)),
      Vector(Cell.Int32(8), Cell.Int32(1), Cell.Int32(1), Cell.Int32(1)),
    )
    check(sql, expected, finds)
  }

  "a folded literal" should "position in the select list" in {
    val sql =
      "select k, position('ll' in 'hello') as p, strpos('hello', '') as empty, position(NULL in 'hello') as missing from finds"
    val (columnar, _) = rows(sql, finds, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Int32(3)), Some(Cell.Int32(1)), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, finds, Set.empty)) shouldBe true
  }

  "a filter" should "keep the rows where the needle is present" in {
    val sql = "select k, w from finds where position(n in w) > 0 order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hello")),
      Vector(Cell.Int32(2), Cell.Utf8("hello")),
      Vector(Cell.Int32(7), Cell.Utf8("straße")),
      Vector(Cell.Int32(8), Cell.Utf8("hello")),
    )
    check(sql, expected, finds)
  }

  "a bad argument" should "name the kind or the function" in {
    refused("select position(n, w) from finds", "Function is not supported", finds)
    refused("select position(k in w) from finds", "position of Int32 is not supported", finds)
    refused("select strpos(w, k) from finds", "strpos of Int32 is not supported", finds)
    refused("select instr(w) from finds", "Function is not supported", finds)
    refused("select locate(n, w) from finds", "Function is not supported", finds)
  }

  private def finds: Map[String, DistCollection[WideRow]] =
    Map(
      "finds" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "w",
            Array("hello", "hello", "hello", "hello", "", "hello", "straße", "hello"),
            Array(true, true, true, true, false, true, true, true),
          ),
          WideInput.nullableStrings(
            "n",
            Array("ll", "", "z", "HE", "h", "", "ß", "hello"),
            Array(true, true, true, true, true, false, true, true),
          ),
        ),
        2,
      ),
    )
