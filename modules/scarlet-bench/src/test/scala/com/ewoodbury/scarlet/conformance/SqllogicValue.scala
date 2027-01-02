package com.ewoodbury.scarlet.conformance

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.LocalDate
import java.util.Arrays

import com.ewoodbury.scarlet.core.{Cell, Row}

/** DuckDB sqllogictest rendering of cells, plus the hash and sort helpers. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
object SqllogicValue:

  def top(cell: Cell): String = cell match
    case Cell.Null => "NULL"
    case Cell.Bool(value) => if value then "1" else "0"
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float32(value) => formatFloat(value)
    case Cell.Float64(value) => formatDouble(value)
    case Cell.Utf8(value) =>
      if value.isEmpty then "(empty)" else replaceNul(value)
    case Cell.Decimal(_, scale, value) =>
      java.math.BigDecimal.valueOf(value, scale).toPlainString
    case Cell.WideDecimal(_, scale, value) =>
      new java.math.BigDecimal(value, scale).toPlainString
    case Cell.Date(days) => formatDate(days)
    case Cell.Timestamp(micros) => formatTimestamp(micros)
    case Cell.Time(micros) => formatTime(micros)
    case Cell.Binary(value) => formatBinary(value.toArray)
    case Cell.Uuid(msb, lsb) => java.util.UUID(msb, lsb).toString
    case Cell.List(_) | Cell.Struct(_) | Cell.Map(_) => nested(cell)

  def nested(cell: Cell): String = cell match
    case Cell.Null => "NULL"
    case Cell.Bool(value) => value.toString
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float32(value) => formatFloat(value)
    case Cell.Float64(value) => formatDouble(value)
    case Cell.Utf8(value) => nestedString(value)
    case Cell.Decimal(_, scale, value) =>
      java.math.BigDecimal.valueOf(value, scale).toPlainString
    case Cell.WideDecimal(_, scale, value) =>
      new java.math.BigDecimal(value, scale).toPlainString
    case Cell.Date(days) => formatDate(days)
    case Cell.Timestamp(micros) => "'" + formatTimestamp(micros) + "'"
    case Cell.Time(micros) => "'" + formatTime(micros) + "'"
    case Cell.Binary(value) => nestedString(formatBinary(value.toArray))
    case Cell.Uuid(msb, lsb) => java.util.UUID(msb, lsb).toString
    case Cell.List(values) => values.map(nested).mkString("[", ", ", "]")
    case Cell.Struct(row) =>
      row.fields
        .zip(row.cells)
        .map { (field, value) =>
          val name = "'" + field.name.replace("\\", "\\\\").replace("'", "\\'") + "'"
          s"$name: ${nested(value)}"
        }
        .mkString("{", ", ", "}")
    case Cell.Map(entries) =>
      entries.map { (key, value) => s"${nested(key)}=${nested(value)}" }.mkString("{", ", ", "}")

  private def replaceNul(value: String): String =
    if value.indexOf('\u0000') < 0 then value
    else value.replace("\u0000", "\\0")

  private def nestedString(value: String): String =
    val needsQuote =
      value.isEmpty || value.exists { ch =>
        ch == ',' || ch == '[' || ch == ']' || ch == '{' || ch == '}' || ch == '(' ||
        ch == ')' || ch == '=' || ch == '\'' || ch == '\\' || ch == '\n' || ch == '\r' ||
        ch == '\t' || ch < ' '
      }
    if !needsQuote then replaceNul(value)
    else
      val escaped = value
        .replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\u0000", "\\0")
      "'" + escaped + "'"

  def formatDouble(value: Double): String =
    if value.isNaN then "nan"
    else if value == Double.PositiveInfinity then "inf"
    else if value == Double.NegativeInfinity then "-inf"
    else if value == 0.0 then if 1.0 / value < 0.0 then "-0.0" else "0.0"
    else
      val text = java.lang.Double.toString(value)
      val e = text.indexOf('E')
      if e < 0 then text
      else
        val mantissa = text.substring(0, e)
        val trimmed = if mantissa.endsWith(".0") then mantissa.dropRight(2) else mantissa
        val exponent = text.substring(e + 1)
        val exp =
          if exponent.startsWith("-") || exponent.startsWith("+") then exponent
          else "+" + exponent
        trimmed + "e" + exp

  def formatFloat(value: Float): String =
    if value.isNaN then "nan"
    else if value == Float.PositiveInfinity then "inf"
    else if value == Float.NegativeInfinity then "-inf"
    else if value == 0.0f then if 1.0f / value < 0.0f then "-0.0" else "0.0"
    else
      val text = java.lang.Float.toString(value)
      val e = text.indexOf('E')
      if e < 0 then text
      else
        val mantissa = text.substring(0, e)
        val trimmed = if mantissa.endsWith(".0") then mantissa.dropRight(2) else mantissa
        val exponent = text.substring(e + 1)
        val exp =
          if exponent.startsWith("-") || exponent.startsWith("+") then exponent
          else "+" + exponent
        trimmed + "e" + exp

  def formatDate(days: Int): String =
    val date = LocalDate.ofEpochDay(days.toLong)
    val year = date.getYear
    val yearText =
      if year < 0 then "-" + f"${-year}%04d"
      else if year > 9999 then year.toString
      else f"$year%04d"
    f"$yearText-${date.getMonthValue}%02d-${date.getDayOfMonth}%02d"

  def formatTimestamp(micros: Long): String =
    val seconds = Math.floorDiv(micros, 1000000L)
    val frac = Math.floorMod(micros, 1000000L).toInt
    val date = LocalDate.ofEpochDay(Math.floorDiv(seconds, 86400L))
    val secondOfDay = Math.floorMod(seconds, 86400L).toInt
    val time = formatClock(secondOfDay, frac)
    s"${formatDate(date.toEpochDay.toInt)} $time"

  def formatTime(micros: Long): String =
    if micros == 86400000000L then "24:00:00"
    else
      val total = Math.floorMod(micros, 86400000000L)
      formatClock((total / 1000000L).toInt, (total % 1000000L).toInt)

  private def formatClock(secondOfDay: Int, frac: Int): String =
    val hour = secondOfDay / 3600
    val minute = (secondOfDay % 3600) / 60
    val second = secondOfDay % 60
    val base = f"$hour%02d:$minute%02d:$second%02d"
    if frac == 0 then base
    else
      val digits = f"$frac%06d".reverse.dropWhile(_ == '0').reverse
      s"$base.$digits"

  def formatBinary(bytes: Array[Byte]): String =
    val out = new StringBuilder(bytes.length)
    var i = 0
    while i < bytes.length do
      val b = bytes(i) & 0xff
      if b >= 0x20 && b <= 0x7e && b != '\\' then out.append(b.toChar)
      else out.append(f"\\x$b%02X")
      i += 1
    out.result()

  def md5Hex(values: Vector[String]): String =
    val digest = MessageDigest.getInstance("MD5")
    values.foreach { value =>
      digest.update(value.getBytes(StandardCharsets.UTF_8))
      digest.update('\n'.toByte)
    }
    digest.digest().map(b => f"${b & 0xff}%02x").mkString

  def compareBytes(left: String, right: String): Int =
    Arrays.compareUnsigned(
      left.getBytes(StandardCharsets.UTF_8),
      right.getBytes(StandardCharsets.UTF_8),
    )

  def rowCompare(left: Vector[String], right: Vector[String]): Int =
    var i = 0
    while i < left.length && i < right.length do
      val c = compareBytes(left(i), right(i))
      if c != 0 then return c
      i += 1
    Integer.compare(left.length, right.length)

  def flat(rows: Vector[Row]): Vector[String] =
    rows.flatMap(row => row.cells.map(top))

end SqllogicValue
