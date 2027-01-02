package com.ewoodbury.scarlet.conformance

import java.math.BigDecimal
import java.util.regex.Pattern

import scala.collection.mutable
import scala.util.control.NonFatal

import com.ewoodbury.scarlet.conformance.SqllogicModel.*
import com.ewoodbury.scarlet.core.{Cell, Row}

/** Comparison against a sqllogictest query's expected values or hash. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
object SqllogicCompare:

  enum MatchResult:
    case Agrees
    case Differs(detail: String)
    case Skipped(reason: String)

  private val HashPattern = Pattern.compile("^(\\d+) values hashing to ([0-9a-fA-F]+)$")

  def compare(
      block: TestBlock,
      rows: Vector[Row],
      labels: mutable.Map[String, String],
      substitute: String => String,
      hashThreshold: Int,
  ): MatchResult =
    val _ = hashThreshold
    val rendered = rows.map(row => row.cells.map(SqllogicValue.top))
    val cells = rows.map(_.cells)
    val sortedRendered = sortRows(block.sort, rendered)
    val flatValues = sortedRendered.flatten
    val sortedCells = sortCellTable(block.sort, rendered, cells)
    val flatCells = sortedCells.flatten
    val hashText = SqllogicValue.md5Hex(flatValues)

    val expected = block.expected.map(substitute)
    val ncols = block.types.length
    val widthProblem = rows.headOption.collect {
      case first if first.cells.size != ncols =>
        MatchResult.Differs(s"expected $ncols columns, got ${first.cells.size}")
    }
    if widthProblem.isDefined then return widthProblem.get

    block.label match
      case Some(label) =>
        labels.get(label) match
          case Some(previous) =>
            if previous != hashText then
              return MatchResult.Differs(s"label $label hash changed: $previous -> $hashText")
          case None => labels(label) = hashText
        if expected.isEmpty then return MatchResult.Agrees
      case None => ()

    if expected.isEmpty then
      if rows.isEmpty then MatchResult.Agrees
      else MatchResult.Differs(s"expected 0 rows, got ${rows.size}")
    else if expected.size == 1 then
      val matcher = HashPattern.matcher(expected.head.trim)
      if matcher.matches then
        val count = matcher.group(1).toLong
        if count != flatValues.size.toLong then
          MatchResult.Differs(s"hash count $count, got ${flatValues.size}")
        else if !matcher.group(2).equalsIgnoreCase(hashText) then
          MatchResult.Differs(s"hash ${matcher.group(2)}, got $hashText")
        else MatchResult.Agrees
      else if expected.head.startsWith("<FILE>:") then MatchResult.Skipped("expected result file")
      else compareValues(expected, ncols, rows.size, flatValues, flatCells, block, rows)
    else compareValues(expected, ncols, rows.size, flatValues, flatCells, block, rows)

  private def compareValues(
      expected: Vector[String],
      ncols: Int,
      rowCount: Int,
      flatValues: Vector[String],
      flatCells: Vector[Cell],
      block: TestBlock,
      rows: Vector[Row],
  ): MatchResult =
    if ncols <= 0 then return MatchResult.Differs(s"query has no type string: '${block.types}'")
    val rowWise =
      (ncols > 1 && expected.size == rowCount) ||
        (expected.nonEmpty && expected.forall(_.contains('\t')))
    val expectedFlat =
      if rowWise then
        val parts = expected.map(_.split("\t", -1).toVector)
        if parts.exists(_.size != ncols) then
          return MatchResult.Differs(
            s"row-wise expected has ${parts.map(_.size).distinct.mkString(",")} columns, want $ncols",
          )
        parts.flatten
      else
        if expected.size % ncols != 0 then
          return MatchResult.Differs(
            s"expected ${expected.size} values not divisible by $ncols columns",
          )
        expected
    val expectedRows = expectedFlat.size / ncols
    if expectedRows != rowCount then
      return MatchResult.Differs(s"expected $expectedRows rows, got $rowCount")
    if flatValues.size != expectedFlat.size then
      return MatchResult.Differs(s"expected ${expectedFlat.size} values, got ${flatValues.size}")
    var index = 0
    while index < expectedFlat.size do
      val col = index % ncols
      val actualText = flatValues(index)
      val actualCell = flatCells(index)
      val wanted = expectedFlat(index)
      if !valueMatches(actualCell, actualText, wanted) then
        val row = index / ncols
        val gotRow = rows.lift(row).map(_.cells.map(SqllogicValue.top).mkString(" | "))
        return MatchResult.Differs(
          s"row ${row + 1} col ${col + 1}: expected '${clip(wanted)}' got '${clip(actualText)}'" +
            gotRow.fold("")(text => s" (row: ${clip(text)})"),
        )
      index += 1
    MatchResult.Agrees

  private def sortRows(
      mode: SortMode,
      rendered: Vector[Vector[String]],
  ): Vector[Vector[String]] =
    mode match
      case SortMode.NoSort => rendered
      case SortMode.RowSort => rendered.sortWith((a, b) => SqllogicValue.rowCompare(a, b) < 0)
      case SortMode.ValueSort =>
        Vector(rendered.flatten.sortWith((a, b) => SqllogicValue.compareBytes(a, b) < 0))

  private def sortCellTable(
      mode: SortMode,
      rendered: Vector[Vector[String]],
      cells: Vector[Vector[Cell]],
  ): Vector[Vector[Cell]] =
    mode match
      case SortMode.NoSort => cells
      case SortMode.RowSort =>
        val combined =
          cells.zip(rendered).sortWith((a, b) => SqllogicValue.rowCompare(a._2, b._2) < 0)
        combined.map(_._1)
      case SortMode.ValueSort =>
        val combined = cells.flatten
          .zip(rendered.flatten)
          .sortWith((a, b) => SqllogicValue.compareBytes(a._2, b._2) < 0)
        Vector(combined.map(_._1))

  private def valueMatches(
      cell: Cell,
      actual: String,
      expected: String,
  ): Boolean =
    if actual == expected then true
    else if expected.startsWith("<REGEX>:") || expected.startsWith("<!REGEX>:") then
      regexMatches(actual, expected)
    else
      cell match
        case Cell.Null => expected == "NULL"
        case _: Cell.Bool =>
          val value = cell.asInstanceOf[Cell.Bool].value
          expected.trim.toLowerCase match
            case "true" | "1" => value
            case "false" | "0" => !value
            case _ => false
        case _: Cell.Float32 =>
          val value = cell.asInstanceOf[Cell.Float32].value
          parseDouble(expected).exists(r => approxEqualFloat(value, r.toFloat))
        case _: Cell.Float64 =>
          val value = cell.asInstanceOf[Cell.Float64].value
          parseDouble(expected).exists(r => approxEqualDouble(value, r))
        case _: Cell.Int32 | _: Cell.Int64 | _: Cell.Decimal | _: Cell.WideDecimal =>
          numericValue(cell)
            .flatMap(l => parseDecimal(expected).map(r => l.compareTo(r) == 0))
            .getOrElse(false)
        case _: Cell.Utf8 =>
          val left = actual.reverse.dropWhile(_ == ' ').reverse
          val right = expected.reverse.dropWhile(_ == ' ').reverse
          left == right
        case _ =>
          actual == expected

  private def regexMatches(actual: String, expected: String): Boolean =
    val wantMatch = expected.startsWith("<REGEX>:")
    val pattern = expected.replace("<REGEX>:", "").replace("<!REGEX>:", "")
    try
      val matched = Pattern.compile(pattern, Pattern.DOTALL).matcher(actual).matches()
      matched == wantMatch
    catch case NonFatal(_) => false

  private def numericValue(cell: Cell): Option[BigDecimal] = cell match
    case Cell.Int32(value) => Some(BigDecimal.valueOf(value.toLong))
    case Cell.Int64(value) => Some(BigDecimal.valueOf(value))
    case Cell.Decimal(_, scale, value) => Some(BigDecimal.valueOf(value, scale))
    case Cell.WideDecimal(_, scale, value) => Some(new BigDecimal(value, scale))
    case _ => None

  private def parseDecimal(text: String): Option[BigDecimal] =
    val trimmed = text.trim
    try
      val lower = trimmed.toLowerCase
      if lower == "nan" || lower.endsWith("inf") then None
      else Some(new BigDecimal(trimmed))
    catch case _: NumberFormatException => None

  private def parseDouble(text: String): Option[Double] =
    val trimmed = text.trim.toLowerCase
    trimmed match
      case "nan" => Some(Double.NaN)
      case "inf" | "+inf" | "infinity" | "+infinity" => Some(Double.PositiveInfinity)
      case "-inf" | "-infinity" => Some(Double.NegativeInfinity)
      case "null" => None
      case _ =>
        try Some(java.lang.Double.parseDouble(trimmed))
        catch case _: NumberFormatException => None

  private def approxEqualFloat(left: Float, right: Float): Boolean =
    if left.isNaN && right.isNaN then true
    else if !java.lang.Float.isFinite(left) || !java.lang.Float.isFinite(right) then left == right
    else
      val epsilon = (Math.abs(right) * 0.01f + 0.00000001f).toFloat
      Math.abs(left - right) <= epsilon

  private def approxEqualDouble(left: Double, right: Double): Boolean =
    if left.isNaN && right.isNaN then true
    else if !java.lang.Double.isFinite(left) || !java.lang.Double.isFinite(right) then
      left == right
    else
      val epsilon = Math.abs(right) * 0.01 + 0.00000001
      Math.abs(left - right) <= epsilon

  private def clip(text: String, limit: Int = 160): String =
    val oneLine = text.replace("\n", "\\n").replace("\t", "\\t")
    if oneLine.length <= limit then oneLine else oneLine.take(limit) + "..."

end SqllogicCompare
