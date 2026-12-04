package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * SQL ASCII and CHR on both paths. Results match optimize off, the row path, and a small DuckDB
 * oracle. ASCII is the first Unicode code point, or 0 if the string is empty. CHR is Int32-only. A
 * code point outside 0..10FFFF or a UTF-16 surrogate is an error naming the code point. A null
 * side is null. A non-string or a non-int argument names the kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlAscii extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlQueryCheck:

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

  "ascii and chr" should "read or emit a Unicode code point, including empty, emoji, and a null" in {
    val sql = "select k, ascii(w) as a, chr(n) as c from codes order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(65), Cell.Utf8("A")),
      Vector(Cell.Int32(2), Cell.Int32(0), Cell.Utf8("\u0000")),
      Vector(Cell.Int32(3), Cell.Int32(65), Cell.Utf8("\n")),
      Vector(Cell.Int32(4), Cell.Null, Cell.Utf8("A")),
      Vector(Cell.Int32(5), Cell.Int32(115), Cell.Utf8("ß")),
      Vector(Cell.Int32(6), Cell.Int32(128512), Cell.Utf8("\uD83D\uDE00")),
      Vector(Cell.Int32(7), Cell.Int32(101), Cell.Utf8("\uDBFF\uDFFF")),
      Vector(Cell.Int32(8), Cell.Int32(120), Cell.Null),
    )
    check(sql, expected, codes)
  }

  "a folded literal" should "ascii and chr in the select list" in {
    val sql =
      "select k, ascii('AB') as a, chr(128512) as e, ascii(NULL) as missing, chr(NULL) as none from codes"
    val (columnar, _) = rows(sql, codes, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3), row.lift(4)))
      .distinct shouldBe List(
      (Some(Cell.Int32(65)), Some(Cell.Utf8("\uD83D\uDE00")), Some(Cell.Null), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, codes, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind, the function, or an invalid code point" in {
    refusedAtCollect(
      "select ascii(k) from codes",
      "ascii of Int32 is not supported",
      codes ++ longs,
    )
    refusedAtCollect("select chr(w) from codes", "chr of Utf8 is not supported", codes ++ longs)
    refusedAtCollect("select chr(b) from longs", "chr of Int64 is not supported", codes ++ longs)
    refusedAtCollect("select ascii(w, 1) from codes", "Function is not supported", codes ++ longs)
    refusedAtCollect("select chr(-1) from codes", "Invalid UTF8 Codepoint -1", codes ++ longs)
    refusedAtCollect(
      "select chr(1114112) from codes",
      "Invalid UTF8 Codepoint 1114112",
      codes ++ longs,
    )
    refusedAtCollect(
      "select chr(55296) from codes",
      "Invalid UTF8 Codepoint 55296",
      codes ++ longs,
    )
  }

  private def codes: Map[String, DistCollection[WideRow]] =
    Map(
      "codes" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "w",
            Array("A", "", "AB", "", "straße", "\uD83D\uDE00", "e\u0301", "xy"),
            Array(true, true, true, false, true, true, true, true),
          ),
          WideInput.nullableInts(
            "n",
            Array(65, 0, 10, 65, 223, 128512, 1114111, 0),
            Array(true, true, true, true, true, true, true, false),
          ),
        ),
        2,
      ),
    )

  private def longs: Map[String, DistCollection[WideRow]] =
    Map(
      "longs" -> DistCollection.ofColumns(
        Vector(WideInput.longs("b", Array(65L))),
        1,
      ),
    )
