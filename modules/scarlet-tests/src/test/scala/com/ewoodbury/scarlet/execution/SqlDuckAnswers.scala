package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*

/**
 * One statement against DuckDB on every path: the rewrites on and off, over columns and over rows.
 * Row order counts only when the statement ends in an ORDER BY, not one in an OVER.
 */
trait SqlDuckAnswers extends SqlQueryCheck:

  protected def duckAnswers(sql: String, input: Map[String, Dataset[Row]]): Unit =
    val expected = shown(sql, DuckConformance.query(sql, input))
    for
      optimize <- List(true, false)
      columnar <- List(true, false)
    do
      withClue(s"optimize=$optimize columnar=$columnar $sql: ") {
        shown(sql, rows(sql, input, optimize, columnar)._1) shouldBe expected
      }

  private def shown(sql: String, found: List[Vector[Cell]]): List[String] =
    val lines = found.map(_.map(show).mkString("|"))
    if sql.lastIndexOf("order by") > sql.lastIndexOf(")") then lines else lines.sorted

  /** DuckDB widens some results, and its dates are read as days, so values compare as text. */
  private def show(cell: Cell): String = cell match
    case Cell.Int32(value) => plain(BigDecimal(value))
    case Cell.Int64(value) => plain(BigDecimal(value))
    case Cell.Float64(value) => plain(BigDecimal(value))
    case Cell.Decimal(_, scale, unscaled) => plain(BigDecimal(unscaled, scale))
    case Cell.WideDecimal(_, scale, unscaled) => plain(BigDecimal(BigInt(unscaled), scale))
    case Cell.Date(days) => plain(BigDecimal(days))
    case other => String.valueOf(other)

  private def plain(value: BigDecimal): String =
    value.bigDecimal.stripTrailingZeros.toPlainString
