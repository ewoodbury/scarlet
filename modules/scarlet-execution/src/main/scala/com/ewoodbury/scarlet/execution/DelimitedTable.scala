package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{DateRule, DecimalRules, WideInput, WideRow}

/**
 * Loads delimiter-separated text into wide columns.
 *
 * There is no header and no quoting. A final newline does not add a row. One trailing carriage
 * return on a line is removed. `\N` is null. An empty field is null except text, which is `""`. A
 * day is an int, days since 1970-01-01. An epoch is a long, seconds since that midnight. A scaled
 * value is a decimal at precision 18 and that scale: the fraction is padded with zeros up to the
 * scale and is not rounded. A 19th digit is refused. Scale is 0 through 9. The result is the
 * `keep` columns in that order, or every field when `keep` is empty. One empty field after the
 * last column is dropped, which is the trailing delimiter dbgen writes.
 *
 * A file or a string is read in character chunks, not as one string. Lines still split on `\n`
 * only. The projected columns are held in memory when the load finishes.
 */
enum LoadKind:
  case Int32
  case Int64
  case Float64
  case Bool
  case Utf8
  case Day
  case Epoch
  case Scaled(scale: Int)

/** One file column, in file order. */
final case class LoadField(name: String, kind: LoadKind)

@SuppressWarnings(Array("org.wartremover.warts.Var"))
object DelimitedTable:

  private val NullToken = "\\N"

  private val MaxScale = 9

  private[execution] val DefaultReadChunk: Int = 8192

  /**
   * Reads a UTF-8 file in character chunks. The projected columns are still held in memory when
   * the load finishes.
   */
  def readFile(
      path: String,
      fields: Vector[LoadField],
      delimiter: Char,
      keep: Vector[String],
      partitions: Int,
  ): DistCollection[WideRow] =
    readFile(path, fields, delimiter, keep, partitions, DefaultReadChunk)

  private[execution] def readFile(
      path: String,
      fields: Vector[LoadField],
      delimiter: Char,
      keep: Vector[String],
      partitions: Int,
      chunkChars: Int,
  ): DistCollection[WideRow] =
    val reader = new java.io.InputStreamReader(
      new java.io.FileInputStream(path),
      java.nio.charset.StandardCharsets.UTF_8,
    )
    try load(reader, fields, delimiter, keep, partitions, chunkChars)
    finally reader.close()

  /**
   * Materializes the projected columns from a string, also in character chunks. `fields` is the
   * file schema. `partitions` must be positive and is passed to [[DistCollection.ofColumns]].
   */
  def read(
      text: String,
      fields: Vector[LoadField],
      delimiter: Char,
      keep: Vector[String],
      partitions: Int,
  ): DistCollection[WideRow] =
    read(text, fields, delimiter, keep, partitions, DefaultReadChunk)

  private[execution] def read(
      text: String,
      fields: Vector[LoadField],
      delimiter: Char,
      keep: Vector[String],
      partitions: Int,
      chunkChars: Int,
  ): DistCollection[WideRow] =
    load(new java.io.StringReader(text), fields, delimiter, keep, partitions, chunkChars)

  private def load(
      reader: java.io.Reader,
      fields: Vector[LoadField],
      delimiter: Char,
      keep: Vector[String],
      partitions: Int,
      chunkChars: Int,
  ): DistCollection[WideRow] =
    require(chunkChars > 0, "read chunk must be positive")
    val chosen = checked(fields, keep, partitions)
    val builders = chosen.map(_ => Vector.newBuilder[Value])
    eachLine(reader, chunkChars) { (line, lineNumber) =>
      val tokens = lineTokens(line, lineNumber, fields.size, delimiter)
      var i = 0
      while (i < chosen.size) {
        val (field, index) = chosen(i)
        builders(i) += parseToken(at(tokens, index, lineNumber), field.kind, lineNumber)
        i += 1
      }
    }
    val columns = chosen.zip(builders).map { (pair, builder) =>
      val (field, _) = pair
      toInput(field.name, field.kind, builder.result())
    }
    DistCollection.ofColumns(columns, partitions)

  private def checked(
      fields: Vector[LoadField],
      keep: Vector[String],
      partitions: Int,
  ): Vector[(LoadField, Int)] =
    require(partitions > 0, "Number of partitions must be positive.")
    require(fields.nonEmpty, "a delimited table needs a column")
    require(fields.forall(_.name.nonEmpty), "column name must not be empty")
    require(fields.map(_.name).distinct.size == fields.size, "column names must be unique")
    fields.foreach(checkScale)
    project(fields, keep)

  private def checkScale(field: LoadField): Unit =
    field.kind match
      case LoadKind.Scaled(scale) =>
        require(scale >= 0 && scale <= MaxScale, s"scale $scale is outside 0 through 9")
      case _ => ()

  private def project(fields: Vector[LoadField], keep: Vector[String]): Vector[(LoadField, Int)] =
    if (keep.isEmpty) then fields.zipWithIndex
    else
      require(keep.distinct.size == keep.size, "output names must be unique")
      keep.map { name =>
        val index = fields.indexWhere(_.name == name)
        if (index < 0) then throw new IllegalArgumentException(s"unknown column $name")
        else (fields(index), index)
      }

  /** Lines split on `\n` only. A final newline ends the last row and is not itself a row. */
  private def eachLine(reader: java.io.Reader, chunkChars: Int)(fn: (String, Int) => Unit): Unit =
    val buf = new Array[Char](chunkChars)
    val carry = new java.lang.StringBuilder()
    var lineNumber = 1
    var n = reader.read(buf)
    while (n >= 0) {
      var i = 0
      while (i < n) {
        if (buf(i) == '\n') then
          fn(stripCarriage(carry.toString), lineNumber)
          carry.setLength(0)
          lineNumber += 1
        else carry.append(buf(i))
        i += 1
      }
      n = reader.read(buf)
    }
    if (carry.length() > 0) then fn(stripCarriage(carry.toString), lineNumber)

  private def stripCarriage(line: String): String =
    if (line.nonEmpty && line.charAt(line.length - 1) == '\r') then
      line.substring(0, line.length - 1)
    else line

  @tailrec
  private def splitFrom(
      text: String,
      delimiter: Char,
      start: Int,
      acc: List[String],
  ): List[String] =
    val cut = text.indexOf(String.valueOf(delimiter), start)
    if (cut < 0) then (text.substring(start) :: acc).reverse
    else splitFrom(text, delimiter, cut + 1, text.substring(start, cut) :: acc)

  private def lineTokens(
      line: String,
      lineNumber: Int,
      width: Int,
      delimiter: Char,
  ): Vector[String] =
    if (line.isEmpty) then throw new IllegalArgumentException(s"blank line $lineNumber")
    else
      val tokens = withoutTrailing(splitFrom(line, delimiter, 0, Nil).toVector, width)
      if (tokens.size != width) then
        throw new IllegalArgumentException(
          s"line $lineNumber has ${tokens.size} fields, expected $width",
        )
      else tokens

  /** dbgen ends a line with the delimiter, so the split has one empty field past the schema. */
  private def withoutTrailing(tokens: Vector[String], width: Int): Vector[String] =
    if tokens.size == width + 1 && tokens.lastOption.contains("") then tokens.dropRight(1)
    else tokens

  private def parseToken(token: String, kind: LoadKind, line: Int): Value =
    if (token == NullToken || (token.isEmpty && kind != LoadKind.Utf8)) then Value.Absent
    else
      kind match
        case LoadKind.Int32 => Value.I32(int32(token, line))
        case LoadKind.Int64 => Value.I64(int64(token, line))
        case LoadKind.Float64 => Value.F64(float64(token, line))
        case LoadKind.Bool => Value.Bit(bool(token, line))
        case LoadKind.Utf8 => Value.Text(token)
        case LoadKind.Day => Value.I32(day(token, line))
        case LoadKind.Epoch => Value.I64(epoch(token, line))
        case LoadKind.Scaled(scale) => Value.I64(scaled(token, scale, line))

  private def int32(token: String, line: Int): Int =
    val value = int64(token, line)
    if (value < Int.MinValue.toLong || value > Int.MaxValue.toLong) then
      bad(line, token, "out of range")
    else value.toInt

  private def int64(token: String, line: Int): Long =
    val negative = token.startsWith("-")
    val digits = if (negative) then token.substring(1) else token
    if (digits.isEmpty || !allDigits(digits)) then bad(line, token, "not an integer")
    else longValue(negative, digits, line, token)

  private def float64(token: String, line: Int): Double =
    val value =
      try java.lang.Double.parseDouble(token)
      catch case _: NumberFormatException => bad(line, token, "not a finite float")
    if (java.lang.Double.isFinite(value)) then value else bad(line, token, "not a finite float")

  private def bool(token: String, line: Int): Boolean =
    token match
      case "0" => false
      case "1" => true
      case _ => bad(line, token, "not a bool")

  private def day(token: String, line: Int): Int =
    DateRule.parseDay(token).getOrElse(bad(line, token, "not a date"))

  private def epoch(token: String, line: Int): Long =
    DateRule.parseEpoch(token).getOrElse(bad(line, token, "not a timestamp"))

  private def scaled(token: String, scale: Int, line: Int): Long =
    val negative = token.startsWith("-")
    val body = if (negative) then token.substring(1) else token
    val dot = body.indexOf('.')
    val whole = if (dot < 0) then body else body.substring(0, dot)
    val fraction = if (dot < 0) then "" else body.substring(dot + 1)
    if (
        whole.isEmpty || !allDigits(whole) || !allDigits(fraction) ||
        (dot >= 0 && fraction.isEmpty) || fraction.length > scale
      )
    then bad(line, token, "not a scaled integer")
    else
      val unscaled =
        longValue(negative, whole + fraction + ("0" * (scale - fraction.length)), line, token)
      if (!DecimalRules.fits(unscaled, DecimalRules.MaxPrecision)) then
        bad(line, token, "past 18 digits of precision")
      else unscaled

  private def longValue(negative: Boolean, digitsText: String, line: Int, token: String): Long =
    val significant = digitsText.dropWhile(_ == '0')
    val body = if (significant.isEmpty) then "0" else significant
    if (body.length > 19) then bad(line, token, "out of range")
    else body.foldLeft(0L)((acc, ch) => appendDigit(acc, ch - '0', negative, line, token))

  private def appendDigit(
      acc: Long,
      digit: Int,
      negative: Boolean,
      line: Int,
      token: String,
  ): Long =
    if (negative) then appendNegative(acc, digit.toLong, line, token)
    else appendPositive(acc, digit.toLong, line, token)

  private def appendPositive(acc: Long, digit: Long, line: Int, token: String): Long =
    if (acc > Long.MaxValue / 10L || (acc == Long.MaxValue / 10L && digit > 7L)) then
      bad(line, token, "out of range")
    else acc * 10L + digit

  private def appendNegative(acc: Long, digit: Long, line: Int, token: String): Long =
    if (acc < Long.MinValue / 10L || (acc == Long.MinValue / 10L && digit > 8L)) then
      bad(line, token, "out of range")
    else acc * 10L - digit

  private def allDigits(text: String): Boolean =
    text.forall(ch => ch >= '0' && ch <= '9')

  private def toInput(name: String, kind: LoadKind, values: Vector[Value]): WideInput =
    kind match
      case LoadKind.Int32 | LoadKind.Day =>
        val (stored, present) = intColumns(values, name)
        WideInput.nullableInts(name, stored, present)
      case LoadKind.Int64 | LoadKind.Epoch =>
        val (stored, present) = longColumns(values, name)
        WideInput.nullableLongs(name, stored, present)
      case LoadKind.Scaled(scale) =>
        val (stored, present) = longColumns(values, name)
        WideInput.nullableDecimals(name, DecimalRules.MaxPrecision, scale, stored, present)
      case LoadKind.Float64 =>
        val (stored, present) = doubleColumns(values, name)
        WideInput.nullableDoubles(name, stored, present)
      case LoadKind.Bool =>
        val (stored, present) = boolColumns(values, name)
        WideInput.nullableBools(name, stored, present)
      case LoadKind.Utf8 =>
        val (stored, present) = textColumns(values, name)
        WideInput.nullableStrings(name, stored, present)

  private def intColumns(values: Vector[Value], name: String): (Array[Int], Array[Boolean]) =
    val paired = values.map {
      case Value.I32(number) => (number, true)
      case Value.Absent => (0, false)
      case other => mismatch(name, other)
    }
    (paired.map(_._1).toArray, paired.map(_._2).toArray)

  private def longColumns(values: Vector[Value], name: String): (Array[Long], Array[Boolean]) =
    val paired = values.map {
      case Value.I64(number) => (number, true)
      case Value.Absent => (0L, false)
      case other => mismatch(name, other)
    }
    (paired.map(_._1).toArray, paired.map(_._2).toArray)

  private def doubleColumns(
      values: Vector[Value],
      name: String,
  ): (Array[Double], Array[Boolean]) =
    val paired = values.map {
      case Value.F64(number) => (number, true)
      case Value.Absent => (0.0, false)
      case other => mismatch(name, other)
    }
    (paired.map(_._1).toArray, paired.map(_._2).toArray)

  private def boolColumns(
      values: Vector[Value],
      name: String,
  ): (Array[Boolean], Array[Boolean]) =
    val paired = values.map {
      case Value.Bit(bit) => (bit, true)
      case Value.Absent => (false, false)
      case other => mismatch(name, other)
    }
    (paired.map(_._1).toArray, paired.map(_._2).toArray)

  private def textColumns(values: Vector[Value], name: String): (Array[String], Array[Boolean]) =
    val paired = values.map {
      case Value.Text(text) => (text, true)
      case Value.Absent => ("", false)
      case other => mismatch(name, other)
    }
    (paired.map(_._1).toArray, paired.map(_._2).toArray)

  private def at(tokens: Vector[String], index: Int, lineNumber: Int): String =
    tokens
      .lift(index)
      .getOrElse(throw new IllegalArgumentException(s"line $lineNumber missing field $index"))

  private def bad(line: Int, token: String, reason: String): Nothing =
    throw new IllegalArgumentException(s"line $line: '$token' is $reason")

  private def mismatch(name: String, value: Value): Nothing =
    throw new IllegalArgumentException(s"column $name found $value")

  private enum Value:
    case Absent
    case I32(value: Int)
    case I64(value: Long)
    case F64(value: Double)
    case Bit(value: Boolean)
    case Text(value: String)
