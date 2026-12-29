package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * `POSITION`, `STRPOS`, and `INSTR` against the DuckDB oracle through [[SqlQueryCheck.duckPaths]]:
 * empty needle and empty haystack, multi-byte UTF-8 (positions count characters, not UTF-16
 * units), and null sides. The kernel lives in `TextRule.position`, shared by the columnar and row
 * paths; `SqlPosition` only binds it.
 */
final class TestPositionEdges895 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableStrings(
            "s",
            Array("hello", "héllo 😀x", "ab", "xyz"),
            Array(true, true, true, true),
          ),
          WideInput.nullableStrings(
            "n",
            Array("l", "x", "q", "z"),
            Array(true, true, true, false),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "POSITION" should "find an ordinary needle, or report 0 when absent" in {
    agree("select position('l' in 'hello') as at from w order by k")
    agree("select position('q' in 'hello') as at from w order by k")
    agree("select position('hello' in 'hello') as at from w order by k")
  }

  it should "return 1 for an empty needle, and 0 for a needle in an empty haystack" in {
    agree("select position('' in 'hello') as at from w order by k")
    agree("select position('l' in '') as at from w order by k")
    agree("select position('' in '') as at from w order by k")
  }

  it should "count characters, not UTF-16 units, past multi-byte characters" in {
    agree("select position('x' in 'héllo 😀x') as at from w order by k")
    agree("select position('😀' in 'a😀b') as at from w order by k")
    agree("select position('é' in 'héllo') as at from w order by k")
  }

  "STRPOS" should "agree with POSITION on literals and on columns" in {
    agree("select strpos('héllo 😀x', 'x') as at from w order by k")
    agree("select strpos('hello', '') as at from w order by k")
    agree("select strpos(s, n) as at from w order by k")
  }

  "INSTR" should "agree with POSITION on literals and on columns" in {
    agree("select instr('héllo 😀x', 'x') as at from w order by k")
    agree("select instr('hello', 'l') as at from w order by k")
    agree("select instr(s, n) as at from w order by k")
  }

  "a null side" should "stay null, on every form" in {
    agree("select position('l' in null) as at from w order by k")
    agree("select position(null in 'hello') as at from w order by k")
    agree("select strpos(null, 'l') as at from w order by k")
    agree("select strpos(s, null) as at from w order by k")
    agree("select instr(null, 'l') as at from w order by k")
  }
