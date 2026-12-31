package com.ewoodbury.scarlet.io.internal

import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, UuidRule}

/**
 * One NDJSON line's worth of parsing. A line must be exactly one JSON object; each key is looked
 * up in the schema once, a projected key's scalar value is parsed straight into its column
 * builder, an unprojected or unknown key's value is skipped (nested objects and arrays included),
 * and a projected key that never appears is a null. A nested value under a projected key is
 * refused with a clear message, as is a scalar of the wrong kind, a duplicate projected key, or
 * trailing text.
 *
 * Strings unescape `\"`, `\\`, `\/`, `\b`, `\f`, `\n`, `\r`, `\t`, and `\uXXXX` (two of the latter
 * form a surrogate pair). Numbers follow the strict JSON shape: no leading `+`, no leading zeros,
 * digits on both sides of a point, an exponent with digits. A raw control character inside a
 * string is refused. A DATE or TIMESTAMP column reads its JSON string in the text form the writers
 * emit; a number there is refused as the wrong kind.
 *
 * The mutable state is the scan itself: the current line, its position, and the record number for
 * error text.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[io] final class NdjsonParser(
    schema: Vector[ColumnField],
    builders: Array[Option[ColumnBuilder]],
):
  private val ordinals: Map[String, Int] =
    schema.zipWithIndex.map { (field, index) => (field.name, index) }.toMap

  private val names: Array[String] = schema.map(_.name).toArray

  private var line: String = ""
  private var at = 0
  private var lineNo = 0
  private val seen = new Array[Boolean](schema.size)

  def parse(next: String, number: Int): Unit =
    line = next
    lineNo = number
    java.util.Arrays.fill(seen, false)
    at = 0
    skipSpaces()
    if charAt() != '{' then fail("a record must be one JSON object")
    at += 1
    var done = false
    var afterValue = false
    var afterComma = false
    while !done do
      skipSpaces()
      charAt() match
        case '}' =>
          if afterComma then fail("trailing comma in the JSON object")
          at += 1
          done = true
        case ',' if afterValue =>
          at += 1
          afterValue = false
          afterComma = true
        case '"' if !afterValue =>
          afterComma = false
          val key = scanKey()
          skipSpaces()
          if charAt() != ':' then fail(s"expected ':' after key '${key.name}'")
          at += 1
          valueOf(key)
          afterValue = true
        case other => fail(s"expected a key or the end of the object, found '$other'")
    skipSpaces()
    if at < line.length then fail("trailing text after the JSON object")
    schema.indices.foreach { index =>
      builders(index) match
        case Some(builder) if !seen(index) => builder.addAbsent()
        case _ => ()
    }

  private def valueOf(key: KeyRef): Unit =
    key.ordinal match
      case None => skipValue()
      case Some(ordinal) =>
        builders(ordinal) match
          case None => skipValue()
          case Some(builder) =>
            if seen(ordinal) then fail(s"duplicate key '${key.name}'")
            seen(ordinal) = true
            scalarValue(key.name, builder)

  /** A key's lookup result; the name materializes only for an error message. */
  private class KeyRef(nameThunk: () => String, val ordinal: Option[Int]):
    def name: String = nameThunk()

  /** Scans a quoted key without building a `String` when it has no escape. */
  private def scanKey(): KeyRef =
    if charAt() != '"' then fail("expected a quoted string")
    val start = at
    at += 1
    var stop = -1
    while stop < 0 do
      val c = charAt()
      at += 1
      c match
        case '"' => stop = at - 1
        case '\\' =>
          at = start
          val key = parseString()
          return KeyRef(() => key, ordinals.get(key))
        case other =>
          if other < ' ' then fail(s"control character ${other.toInt} inside a string")
    KeyRef(() => line.substring(start + 1, stop), lookupRaw(start + 1, stop))

  private def lookupRaw(start: Int, stop: Int): Option[Int] =
    var index = 0
    var found = -1
    while index < names.length && found < 0 do
      val name = names(index)
      if stop - start == name.length && line.regionMatches(start, name, 0, name.length) then
        found = index
      index += 1
    if found < 0 then None else Some(found)

  /** The value of a projected key, parsed into its builder for the column's kind. */
  private def scalarValue(key: => String, builder: ColumnBuilder): Unit =
    charAt() match
      case 'n' =>
        word("null")
        builder.addAbsent()
      case 't' =>
        word("true")
        boolValue(key, builder, true)
      case 'f' =>
        word("false")
        boolValue(key, builder, false)
      case '"' =>
        val text = parseString()
        builder match
          case utf8: Utf8Builder => utf8.add(text)
          case typed: DateBuilder => typed.add(decodeText(key, text)(TemporalCodec.day(text)))
          case typed: TimestampBuilder =>
            typed.add(decodeText(key, text)(TemporalCodec.micros(text)))
          case typed: TimeBuilder => typed.add(decodeText(key, text)(TemporalCodec.time(text)))
          case binary: BinaryBuilder =>
            binary.add(decodeText(key, text)(BinaryCodec.decodeText(text)))
          case typed: UuidBuilder =>
            val (msb, lsb) = decodeText(key, text)(UuidRule.parse(text))
            typed.add(msb, lsb)
          case _ => refuse(key, "a string", builder)
      case '{' | '[' =>
        fail(s"column '$key' is nested JSON, which Scarlet does not read")
      case c if c == '-' || c.isDigit =>
        val start = at
        while at < line.length && isNumberChar(line.charAt(at)) do at += 1
        val stop = at
        if !NumberCodecs.jsonNumberShape(line, start, stop) then
          fail(s"column '$key' is not a JSON number: ${line.substring(start, stop)}")
        numberValue(key, builder, start, stop)
      case other => fail(s"unexpected value '${escapeFor(other)}' for key '$key'")

  private def boolValue(key: => String, builder: ColumnBuilder, value: Boolean): Unit =
    builder match
      case typed: BoolBuilder => typed.add(value)
      case _ => refuse(key, "a boolean", builder)

  private def numberValue(
      key: => String,
      builder: ColumnBuilder,
      start: Int,
      stop: Int,
  ): Unit =
    builder match
      case typed: Int32Builder =>
        typed.add(decodeNumber(key, start, stop)(NumberCodecs.int32(line, start, stop)))
      case typed: Int64Builder =>
        typed.add(decodeNumber(key, start, stop)(NumberCodecs.int64(line, start, stop)))
      case typed: Float64Builder =>
        typed.add(decodeNumber(key, start, stop)(NumberCodecs.double(line, start, stop)))
      case typed: Float32Builder =>
        typed.add(decodeNumber(key, start, stop)(NumberCodecs.float(line, start, stop)))
      case typed: DecimalBuilder =>
        typed.add(
          decodeNumber(key, start, stop)(
            NumberCodecs.decimal(line, start, stop, typed.precision, typed.scale),
          ),
        )
      case _ => refuse(key, "a number", builder)

  // NumberCodecs throws bare messages ("outside the Int32 range"); the CSV reader's
  // FieldConverter wraps them with the line and the column, and this makes the NDJSON reader
  // report the same shape. The codec messages themselves stay unchanged.
  private def decodeNumber[T](key: => String, start: Int, stop: Int)(thunk: => T): T =
    try thunk
    catch
      case error: IllegalArgumentException =>
        throw ScarletFailure.user(
          s"line $lineNo, column '$key': ${preview(line.substring(start, stop), quoted = false)}: ${error.getMessage}",
          error,
        )

  /** The offending text, capped so one huge value cannot bury the message. */
  private def preview(text: String, quoted: Boolean): String =
    val shown = if text.length <= 64 then text else text.take(64) + "..."
    if quoted then s"'$shown'" else shown

  // The text codecs throw bare messages ("not a DATE, expected YYYY-MM-DD"); the CSV reader's
  // FieldConverter wraps them with the line and the column, and this makes the NDJSON reader
  // report the same shape for a temporal, uuid, or binary string.
  private def decodeText[T](key: => String, text: String)(thunk: => T): T =
    try thunk
    catch
      case error: IllegalArgumentException =>
        throw ScarletFailure.user(
          s"line $lineNo, column '$key': ${preview(text, quoted = true)}: ${error.getMessage}",
          error,
        )

  private def refuse(key: => String, found: String, builder: ColumnBuilder): Unit =
    fail(s"column '$key' is ${builder.field.kind}, found $found")

  /** Skips one value of any shape, including nested objects and arrays. */
  private def skipValue(): Unit =
    charAt() match
      case '"' => skipString()
      case '{' | '[' =>
        var depth = 1
        at += 1
        while depth > 0 do
          val c = charAt()
          at += 1
          c match
            case '{' | '[' => depth += 1
            case '}' | ']' => depth -= 1
            case '"' =>
              var done = false
              while !done do
                val inner = charAt()
                at += 1
                inner match
                  case '"' => done = true
                  case '\\' => at += 1
                  case _ => ()
            case _ => ()
      case 't' => word("true")
      case 'f' => word("false")
      case 'n' => word("null")
      case c if c.isDigit || c == '-' || c == '+' =>
        val start = at
        while at < line.length && isNumberChar(line.charAt(at)) do at += 1
        if !NumberCodecs.jsonNumberShape(line, start, at) then
          fail(s"not a JSON number: ${line.substring(start, at)}")
      case other => fail(s"unexpected value '${escapeFor(other)}'")

  /** Skips a top-level string, validating escapes and control characters as `parseString` does. */
  private def skipString(): Unit =
    at += 1
    var done = false
    while !done do
      val c = charAt()
      at += 1
      c match
        case '"' => done = true
        case '\\' =>
          val escaped = charAt()
          at += 1
          escaped match
            case '"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't' => ()
            case 'u' =>
              var index = 0
              while index < 4 do
                val digit = charAt()
                at += 1
                if !isHexDigit(digit) then fail(s"invalid unicode escape '$digit'")
                index += 1
            case other => fail(s"invalid escape '\\$other'")
        case other =>
          if other < ' ' then fail(s"control character ${other.toInt} inside a string")

  private def word(expected: String): Unit =
    if line.startsWith(expected, at) then at += expected.length
    else fail(s"expected '$expected'")

  // Unescaping needs one growable buffer per string; the result is copied out at the end.
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def parseString(): String =
    if charAt() != '"' then fail("expected a quoted string")
    at += 1
    val out = StringBuilder()
    var done = false
    while !done do
      val c = charAt()
      at += 1
      c match
        case '"' => done = true
        case '\\' => unescape(out)
        case other =>
          if other < ' ' then fail(s"control character ${other.toInt} inside a string")
          out += other
    out.toString

  // The unescaped characters go into the caller's buffer, built under parseString's suppression.
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def unescape(out: StringBuilder): Unit =
    val c = charAt()
    at += 1
    c match
      case '"' => out += '"'
      case '\\' => out += '\\'
      case '/' => out += '/'
      case 'b' => out += '\b'
      case 'f' => out += '\f'
      case 'n' => out += '\n'
      case 'r' => out += '\r'
      case 't' => out += '\t'
      case 'u' =>
        var code = 0
        var index = 0
        while index < 4 do
          val digit = charAt()
          at += 1
          if !isHexDigit(digit) then fail(s"invalid unicode escape '$digit'")
          code = code * 16 + Character.digit(digit, 16)
          index += 1
        out += code.toChar
      case other => fail(s"invalid escape '\\$other'")

  private def isHexDigit(c: Char): Boolean =
    (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')

  private def isNumberChar(c: Char): Boolean =
    c.isDigit || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E'

  private def skipSpaces(): Unit =
    while at < line.length && isSpace(line.charAt(at)) do at += 1

  private def isSpace(c: Char): Boolean = c == ' ' || c == '\t' || c == '\r' || c == '\n'

  private def charAt(): Char =
    if at >= line.length then fail("unexpected end of the record")
    line.charAt(at)

  private def escapeFor(c: Char): String =
    if c == '"' || c == '\\' || c < ' ' then
      val code = c.toInt
      val high = Character.forDigit((code >> 4) & 0x0f, 16)
      val low = Character.forDigit(code & 0x0f, 16)
      "\\u00" + high + low
    else c.toString

  private def fail(message: String): Nothing =
    throw ScarletFailure.user(s"line $lineNo: $message")
