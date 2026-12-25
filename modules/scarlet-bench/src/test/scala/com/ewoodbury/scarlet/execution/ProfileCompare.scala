package com.ewoodbury.scarlet.execution

import java.nio.file.Path
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import scala.util.Try

/**
 * Pure result-comparison rules for [[DuckDbProfile]].
 *
 * Cell equality is exact after normalization, except floating-point and decimal cells, which
 * also agree within a relative tolerance of `1e-9`. Integer literals, strings, booleans,
 * dates, timestamps, binary/UUID markers, and `null` keep exact equality, and NaN/Infinity
 * only agree with themselves. `tieLimit` validates an `ORDER BY ... LIMIT N` result whose
 * cutoff order key is tied: rows before the cutoff must agree as multisets, and every row at
 * the cutoff must appear in an authoritative tie-inclusive reference.
 */
private[execution] object ProfileCompare:

  private val Tolerance: BigDecimal = BigDecimal("1E-9")

  def normalizeCell(text: String): String =
    Try(LocalDate.parse(text)).toOption match
      case Some(day) => day.toEpochDay.toString
      case None =>
        Try(BigDecimal(text)).toOption match
          case Some(number) => number.bigDecimal.stripTrailingZeros.toPlainString
          case None => timestampMicros(text).getOrElse(text)

  private def timestampMicros(text: String): Option[String] =
    val iso = text.trim.replace(' ', 'T')
    val trimmed = if iso.endsWith("Z") then iso.dropRight(1) else iso
    Try(LocalDateTime.parse(trimmed)).toOption.map { moment =>
      val seconds = moment.toEpochSecond(ZoneOffset.UTC)
      (seconds * 1000000L + moment.getNano.toLong / 1000L).toString
    }

  /** True when both cells are the same after normalization, or within float tolerance. */
  def cellsAgree(left: String, right: String): Boolean =
    if normalizeCell(left) == normalizeCell(right) then true
    else
      (parseNumber(left), parseNumber(right)) match
        case (Some(a), Some(b)) if !isIntegerLiteral(left) || !isIntegerLiteral(right) =>
          val largest = if a.abs > b.abs then a.abs else b.abs
          val bound = Tolerance * (if largest > BigDecimal(1) then largest else BigDecimal(1))
          (a - b).abs <= bound
        case _ => false

  private def isIntegerLiteral(text: String): Boolean =
    val trimmed = text.trim
    trimmed.nonEmpty && trimmed.forall(ch => ch.isDigit || ch == '+' || ch == '-')

  private def parseNumber(text: String): Option[BigDecimal] =
    val trimmed = text.trim
    if trimmed.equalsIgnoreCase("nan") || trimmed.equalsIgnoreCase("inf") ||
      trimmed.equalsIgnoreCase("infinity") || trimmed.equalsIgnoreCase("+inf") ||
      trimmed.equalsIgnoreCase("-inf") || trimmed.equalsIgnoreCase("+infinity") ||
      trimmed.equalsIgnoreCase("-infinity") then None
    else if Try(LocalDate.parse(trimmed)).isSuccess then None
    else Try(BigDecimal(trimmed)).toOption

  def rowAgree(left: Vector[String], right: Vector[String]): Boolean =
    left.length == right.length && left.zip(right).forall((a, b) => cellsAgree(a, b))

  /** Ordered agreement, or unordered multiset agreement when `ordered` is false. */
  def rowsAgree(left: Vector[Vector[String]], right: Vector[Vector[String]], ordered: Boolean): Boolean =
    if left.length != right.length then false
    else if ordered then left.zip(right).forall((a, b) => rowAgree(a, b))
    else
      val used = Array.fill(right.length)(false)
      left.forall { row =>
        val at = right.indices.find(index => !used(index) && right.lift(index).exists(ref => rowAgree(row, ref)))
        at match
          case Some(found) =>
            used(found) = true
            true
          case None => false
      }

  /** The `LIMIT` count of a top-level `LIMIT n` clause, if present. */
  def limitOf(sql: String): Option[Int] =
    val found = """(?i)\blimit\s+(\d+)""".r.findFirstMatchIn(sql)
    found.flatMap(m => m.group(1).toIntOption)

  /** True when the statement has an `OFFSET` clause, which tie-limit validation skips. */
  def hasOffset(sql: String): Boolean =
    """(?i)\boffset\s+\d+""".r.findFirstIn(sql).isDefined

  /** Removes a trailing `LIMIT n`, giving the full result as a tie-inclusive reference. */
  def tieReferenceSql(sql: String): Option[String] =
    limitOf(sql).flatMap { _ =>
      val replaced = """(?i)\blimit\s+\d+""".r.replaceFirstIn(sql, "")
      Option.when(replaced != sql)(replaced.trim)
    }

  /**
   * Validates a `LIMIT` result against a tie-inclusive reference. Both results must have
   * `limit` rows, be sorted by the order key, agree as multisets before the cutoff key, and
   * every row at the cutoff key must occur in `reference`.
   */
  def tieLimit(
      left: Vector[Vector[String]],
      right: Vector[Vector[String]],
      reference: Vector[Vector[String]],
      limit: Int,
      keyIndex: Int,
      descending: Boolean,
  ): Boolean =
    if limit <= 0 || left.length != limit || right.length != limit then false
    else if left.exists(_.length <= keyIndex) || right.exists(_.length <= keyIndex) then false
    else
      val cutoff = right.lastOption.map(_.lift(keyIndex).getOrElse(""))
      val sortedLeft = isSorted(left, keyIndex, descending)
      val sortedRight = isSorted(right, keyIndex, descending)
      sortedLeft && sortedRight && cutoff.exists { cut =>
        cellsAgree(left.lastOption.map(_.lift(keyIndex).getOrElse("")).getOrElse(""), cut) &&
        rowsAgree(
          left.filter(row => strictlyBefore(row.lift(keyIndex).getOrElse(""), cut, descending)),
          right.filter(row => strictlyBefore(row.lift(keyIndex).getOrElse(""), cut, descending)),
          ordered = false,
        ) &&
        left
          .filter(row => cellsAgree(row.lift(keyIndex).getOrElse(""), cut))
          .forall(row => reference.exists(ref => rowAgree(row, ref)))
      }

  /** A `LIMIT` result with no `ORDER BY`: any rows from the full result are legal. */
  def unorderedLimit(
      left: Vector[Vector[String]],
      right: Vector[Vector[String]],
      reference: Vector[Vector[String]],
      limit: Int,
  ): Boolean =
    limit > 0 && left.length == limit && right.length == limit &&
      left.forall(row => reference.exists(ref => rowAgree(row, ref)))

  private def isSorted(rows: Vector[Vector[String]], keyIndex: Int, descending: Boolean): Boolean =
    rows.sliding(2).forall { pair =>
      pair.lift(0).flatMap(_.lift(keyIndex)).zip(pair.lift(1).flatMap(_.lift(keyIndex))).forall {
        case (a, b) =>
          val cmp = compareKeys(a, b)
          if descending then cmp >= 0 else cmp <= 0
      }
    }

  private def strictlyBefore(key: String, cutoff: String, descending: Boolean): Boolean =
    if descending then compareKeys(key, cutoff) > 0 else compareKeys(key, cutoff) < 0

  /** Numeric comparison when both keys parse as numbers, else lexicographic. */
  private def compareKeys(left: String, right: String): Int =
    (parseNumber(left), parseNumber(right)) match
      case (Some(a), Some(b)) => a.compare(b)
      case _ => normalizeCell(left).compareTo(normalizeCell(right))

  /**
   * Resolves the ClickBench `hits` source. An empty `PROFILE_HITS_PATH` uses the generated
   * file; a set value must exist, or the profile fails loudly instead of silently generating.
   */
  def resolveHitsPath(
      envValue: Option[String],
      generated: Path,
      exists: Path => Boolean,
  ): Either[String, Path] =
    envValue.filter(_.trim.nonEmpty) match
      case None => Right[String, Path](generated)
      case Some(raw) =>
        val path = Path.of(raw.trim)
        if exists(path) then Right[String, Path](path)
        else Left[String, Path](s"PROFILE_HITS_PATH is set to '$raw' but no file exists at that path")
