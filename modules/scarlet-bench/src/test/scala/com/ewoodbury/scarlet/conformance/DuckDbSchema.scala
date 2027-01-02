package com.ewoodbury.scarlet.conformance

import java.math.{BigDecimal as JBigDecimal, BigInteger}
import java.sql.Blob
import java.time.{LocalDate, LocalDateTime, LocalTime, OffsetDateTime, ZoneOffset}
import java.util.UUID

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.core.internal.DecimalRules

/** Maps DuckDB JDBC type names and values into Scarlet column kinds and cells. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
object DuckDbSchema:

  def parseKind(typeName: String): Option[ColumnKind] =
    val t = typeName.trim
    if t.endsWith("[]") then parseKind(t.dropRight(2)).map(ColumnKind.List.apply)
    else if t.startsWith("LIST(") && t.endsWith(")") then
      parseKind(inside(t, "LIST(")).map(ColumnKind.List.apply)
    else if t.startsWith("STRUCT(") && t.endsWith(")") then parseStruct(inside(t, "STRUCT("))
    else if t.startsWith("MAP(") && t.endsWith(")") then
      splitTopLevel(inside(t, "MAP(")) match
        case Vector(key, value) =>
          for
            k <- parseKind(key)
            v <- parseKind(value)
          yield ColumnKind.Map(k, v)
        case _ => None
    else if t.startsWith("DECIMAL(") || t.startsWith("NUMERIC(") then
      val body = if t.startsWith("DECIMAL(") then inside(t, "DECIMAL(") else inside(t, "NUMERIC(")
      splitTopLevel(body) match
        case Vector(p, s) =>
          for
            precision <- p.toIntOption
            scale <- s.toIntOption
            if precision >= 1 && precision <= 38 && scale >= 0 && scale <= precision
          yield ColumnKind.Decimal(precision, scale)
        case _ => None
    else
      t.toUpperCase match
        case "BOOLEAN" | "BOOL" => Some(ColumnKind.Bool)
        case "TINYINT" | "SMALLINT" | "INTEGER" | "INT" | "INT1" | "INT2" | "INT4" | "UTINYINT" |
            "USMALLINT" =>
          Some(ColumnKind.Int32)
        case "BIGINT" | "INT8" | "UINTEGER" | "UBIGINT" => Some(ColumnKind.Int64)
        case "HUGEINT" | "UHUGEINT" => Some(ColumnKind.Decimal(38, 0))
        case "FLOAT" | "REAL" | "FLOAT4" => Some(ColumnKind.Float32)
        case "DOUBLE" | "DOUBLE PRECISION" | "FLOAT8" => Some(ColumnKind.Float64)
        case "VARCHAR" | "TEXT" | "STRING" | "CHAR" | "BPCHAR" | "ENUM" => Some(ColumnKind.Utf8)
        case other if other.startsWith("ENUM") => Some(ColumnKind.Utf8)
        case "DATE" => Some(ColumnKind.Date)
        case "TIMESTAMP" | "DATETIME" | "TIMESTAMP WITHOUT TIME ZONE" =>
          Some(ColumnKind.Timestamp)
        case "TIME" | "TIME WITHOUT TIME ZONE" => Some(ColumnKind.Time)
        case "UUID" => Some(ColumnKind.Uuid)
        case "BLOB" | "BYTEA" | "BINARY" | "VARBINARY" => Some(ColumnKind.Binary)
        case _ => None

  private def inside(text: String, prefix: String): String =
    val start = prefix.length
    val end = text.length - 1
    text.substring(start, end).trim

  private def parseStruct(body: String): Option[ColumnKind] =
    val entries = splitTopLevel(body)
    val parsed = entries.map { entry =>
      val trimmed = entry.trim
      val splitAt = firstWhitespaceOutsideQuotes(trimmed)
      if splitAt < 0 then None
      else
        val rawName = trimmed.substring(0, splitAt).trim
        val rawType = trimmed.substring(splitAt).trim
        val name =
          if rawName.length >= 2 && rawName.startsWith("\"") && rawName.endsWith("\"") then
            rawName.substring(1, rawName.length - 1).replace("\"\"", "\"")
          else rawName
        parseKind(rawType).map(kind => ColumnField(name, kind))
    }
    if parsed.exists(_.isEmpty) then None
    else Some(ColumnKind.Struct(parsed.flatten))

  private def firstWhitespaceOutsideQuotes(text: String): Int =
    var quoted = false
    var i = 0
    while i < text.length do
      val ch = text.charAt(i)
      if ch == '"' then quoted = !quoted
      else if !quoted && Character.isWhitespace(ch) then return i
      i += 1
    -1

  private def splitTopLevel(text: String): Vector[String] =
    if text.trim.isEmpty then Vector.empty
    else
      val out = ArrayBuffer.empty[String]
      var depth = 0
      var quoted = false
      var start = 0
      var i = 0
      while i < text.length do
        val ch = text.charAt(i)
        if ch == '"' then quoted = !quoted
        else if !quoted then
          if ch == '(' || ch == '[' then depth += 1
          else if ch == ')' || ch == ']' then depth -= 1
          else if ch == ',' && depth == 0 then
            out += text.substring(start, i).trim
            start = i + 1
        i += 1
      out += text.substring(start).trim
      out.toVector

  def toCell(raw: Any, kind: ColumnKind): Cell =
    if raw == null then Cell.Null
    else
      kind match
        case ColumnKind.Int32 =>
          Cell.Int32(
            raw match
              case value: BigInteger => value.intValueExact
              case value: Number => value.intValue
              case value: String => value.toInt
              case other => throw new IllegalArgumentException(s"not an integer: $other"),
          )
        case ColumnKind.Int64 =>
          Cell.Int64(
            raw match
              case value: BigInteger => value.longValueExact
              case value: Number => value.longValue
              case value: String => value.toLong
              case other => throw new IllegalArgumentException(s"not a long: $other"),
          )
        case ColumnKind.Float32 =>
          Cell.Float32(
            raw match
              case value: Number => value.floatValue
              case value: String => value.toFloat
              case other => throw new IllegalArgumentException(s"not a float: $other"),
          )
        case ColumnKind.Float64 =>
          Cell.Float64(
            raw match
              case value: Number => value.doubleValue
              case value: String => value.toDouble
              case other => throw new IllegalArgumentException(s"not a double: $other"),
          )
        case ColumnKind.Bool =>
          raw match
            case value: Boolean => Cell.Bool(value)
            case value: Number => Cell.Bool(value.intValue != 0)
            case value: String => Cell.Bool(value.equalsIgnoreCase("true") || value == "1")
            case other => throw new IllegalArgumentException(s"not a boolean: $other")
        case ColumnKind.Utf8 => Cell.Utf8(raw.toString)
        case ColumnKind.Decimal(precision, scale) =>
          val number = raw match
            case value: JBigDecimal => value
            case value: BigInteger => new JBigDecimal(value)
            case value: Number => new JBigDecimal(value.toString)
            case value: String => new JBigDecimal(value)
            case other => throw new IllegalArgumentException(s"not a decimal: $other")
          val unscaled = number.movePointRight(scale).toBigIntegerExact
          if precision <= DecimalRules.MaxPrecision then
            Cell.Decimal(precision, scale, unscaled.longValueExact)
          else Cell.WideDecimal(precision, scale, unscaled)
        case ColumnKind.Date =>
          val days = raw match
            case value: LocalDate => value.toEpochDay.toInt
            case value: java.sql.Date => value.toLocalDate.toEpochDay.toInt
            case value: String => LocalDate.parse(value).toEpochDay.toInt
            case other => throw new IllegalArgumentException(s"not a date: $other")
          Cell.Date(days)
        case ColumnKind.Timestamp =>
          val micros = raw match
            case value: java.sql.Timestamp =>
              localMicros(value.toLocalDateTime)
            case value: LocalDateTime => localMicros(value)
            case value: OffsetDateTime =>
              val instant = value.toInstant
              instant.getEpochSecond * 1000000L + instant.getNano / 1000L
            case value: java.time.Instant =>
              value.getEpochSecond * 1000000L + value.getNano / 1000L
            case value: String =>
              val normalized = value.replace(' ', 'T')
              localMicros(LocalDateTime.parse(normalized))
            case other => throw new IllegalArgumentException(s"not a timestamp: $other")
          Cell.Timestamp(micros)
        case ColumnKind.Time =>
          val micros = raw match
            case value: LocalTime => value.toNanoOfDay / 1000L
            case value: java.sql.Time => value.toLocalTime.toNanoOfDay / 1000L
            case value: String =>
              if value == "24:00:00" then 86400000000L
              else LocalTime.parse(value).toNanoOfDay / 1000L
            case other => throw new IllegalArgumentException(s"not a time: $other")
          Cell.Time(micros)
        case ColumnKind.Binary =>
          val bytes = raw match
            case value: Array[Byte] => value
            case value: Blob =>
              val length = value.length
              if length > Int.MaxValue then throw new IllegalArgumentException("blob too large")
              value.getBytes(1L, length.toInt)
            case value: java.nio.ByteBuffer =>
              val copy = new Array[Byte](value.remaining())
              value.duplicate().get(copy)
              copy
            case other => throw new IllegalArgumentException(s"not binary: $other")
          Cell.Binary(BinaryBytes(bytes))
        case ColumnKind.Uuid =>
          val uuid = raw match
            case value: UUID => value
            case value: String => UUID.fromString(value)
            case other => throw new IllegalArgumentException(s"not a uuid: $other")
          Cell.Uuid(uuid.getMostSignificantBits, uuid.getLeastSignificantBits)
        case ColumnKind.List(element) =>
          val values = raw match
            case value: java.sql.Array =>
              value.getArray match
                case items: Array[?] => items.toVector
                case items: java.util.Collection[?] => items.asScala.toVector
                case other => throw new IllegalArgumentException(s"not a list: $other")
            case items: java.util.Collection[?] => items.asScala.toVector
            case other => throw new IllegalArgumentException(s"not a list: $other")
          Cell.List(values.map(item => toCell(item, element)))
        case ColumnKind.Struct(fields) =>
          val values = raw match
            case value: java.sql.Struct => value.getAttributes.toVector
            case value: java.util.Map[?, ?] =>
              fields.map(field => value.asInstanceOf[java.util.Map[String, Any]].get(field.name))
            case other => throw new IllegalArgumentException(s"not a struct: $other")
          val cells = fields.zipWithIndex.map { (field, index) =>
            toCell(values.lift(index).orNull, field.kind)
          }
          Cell.Struct(Row(fields, cells))
        case ColumnKind.Map(keyKind, valueKind) =>
          val entries = raw match
            case value: java.util.Map[?, ?] =>
              value.entrySet.asScala.toVector.map { entry =>
                (toCell(entry.getKey, keyKind), toCell(entry.getValue, valueKind))
              }
            case other => throw new IllegalArgumentException(s"not a map: $other")
          Cell.Map(entries)
        case other => throw new IllegalArgumentException(s"unsupported column kind $other")

  private def localMicros(value: LocalDateTime): Long =
    value.toEpochSecond(ZoneOffset.UTC) * 1000000L + value.getNano / 1000L

end DuckDbSchema
