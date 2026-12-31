package com.ewoodbury.scarlet.io.internal

import java.io.InputStream
import java.nio.charset.StandardCharsets
import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.{ScarletFailure, TextBytes}

/**
 * The RFC 4180 byte scanner behind [[CsvReader]]. It reads the stream in fixed-size buffers, so
 * memory is bounded by the buffer and the longest field, never by the file. Records end at LF or
 * CRLF; a lone CR ends a record too. Inside a quoted field, doubled quotes are one quote and
 * newlines are content; a quote is special only at the field start, and anywhere else it is a
 * literal character. Empty records are skipped. A UTF-8 byte order mark at the start of the stream
 * is dropped.
 *
 * `readRecord` feeds one record's fields to the column converters in order and refuses a record
 * wider than the schema; `readRecordStrings` collects the fields as strings for the header and the
 * inference sample. Both return false (or `None`) at the end of the stream, and the last record
 * needs no trailing line ending. A malformed value throws with the record number and the column
 * name; the record number counts records, so a quoted newline shifts it from the physical line.
 *
 * The mutable state is the parse itself: buffer positions, the reused field buffer, the quote and
 * line-ending state, and the record counter.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[io] final class CsvScanner(
    in: InputStream,
    converters: Array[FieldConverter],
    delimiter: Int,
    bufferBytes: Int,
):
  require(bufferBytes >= 16, s"buffer size $bufferBytes is too small")

  private val buffer = new Array[Byte](bufferBytes)
  private var pos = 0
  private var end = 0
  private var eof = false
  private var bomChecked = false

  private var field = new Array[Byte](256)
  private var fieldLen = 0
  private var fieldQuoted = false

  /** Records completed so far. The record being parsed is `line + 1`. */
  private var line = 0
  private var fieldIndex = 0
  private var collectingStrings = false

  def readRecord(): Boolean =
    fieldIndex = 0
    val found = parseRecord(emitField)
    if found && fieldIndex != converters.length then
      throw ScarletFailure.user(
        s"line $line: record has $fieldIndex fields, the schema has " + converters.length,
      )
    found

  // The string mode collects one record's fields as they parse; the buffer is local to the call.
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  def readRecordStrings(): Option[Vector[String]] =
    val collected = scala.collection.mutable.ArrayBuffer.empty[String]
    collectingStrings = true
    try
      val found =
        parseRecord((length, _) =>
          if !TextBytes.wellFormed(field, 0, length) then
            throw ScarletFailure.user(
              s"line $currentLine, field ${collected.size + 1}: invalid UTF-8",
            )
          collected += new String(field, 0, length, StandardCharsets.UTF_8),
        )
      if found then Some(collected.toVector) else None
    finally collectingStrings = false

  /** The typed record path: one converter per field, in order, with the schema width checked. */
  private def emitField(length: Int, quoted: Boolean): Unit =
    if fieldIndex >= converters.length then
      throw ScarletFailure.user(
        s"line $currentLine: record has more than ${converters.length} fields",
      )
    converters(fieldIndex).convert(field, length, currentLine, quoted)
    fieldIndex += 1

  def close(): Unit = in.close()

  private def currentLine: Int = line + 1

  /**
   * One record per call; the sink sees each field's length, valid against the field buffer, and
   * whether the field was written quoted.
   */
  private def parseRecord(sink: (Int, Boolean) => Unit): Boolean =
    fieldLen = 0
    fieldQuoted = false
    var quoted = false
    var afterQuote = false
    var fieldPending = false
    var anyContent = false
    var recordDone = false
    while !recordDone do
      if eof then
        if anyContent then
          if quoted then throw ScarletFailure.user(s"line $currentLine: unterminated quoted field")
          // A record that ends at a delimiter still owes its final empty field.
          endField(sink)
          fieldPending = false
          line += 1
          recordDone = true
        else return false
      else
        val b = nextByte()
        if b == -1 then ()
        else if quoted then
          if b == '"' then
            if peekByte() == '"' then
              val _ = nextByte()
              append('"'.toInt)
            else
              quoted = false
              afterQuote = true
          else
            append(b)
            anyContent = true
        else if b == delimiter then
          endField(sink)
          fieldPending = false
          afterQuote = false
          anyContent = true
        else if b == '\n' then
          if anyContent then
            // A record that ends at a delimiter still owes its final empty field.
            endField(sink)
            fieldPending = false
            line += 1
            recordDone = true
        else if b == '\r' then
          if peekByte() == '\n' then { val _ = nextByte() }
          if anyContent then
            // A record that ends at a delimiter still owes its final empty field.
            endField(sink)
            fieldPending = false
            line += 1
            recordDone = true
        else if afterQuote then
          // Only a delimiter, CR, LF, or end of input may follow a closing quote; anything
          // else — text, whitespace, another quote — is a parse error, not field content.
          throw ScarletFailure.user(
            s"line $currentLine: unexpected text after the closing quote",
          )
        else if b == '"' && !fieldPending ||
          b == '"' && fieldLen > 0 && whitespacePrefix
        then
          // A quote opens a field at its start, or after only spaces or tabs, which are dropped.
          fieldLen = 0
          quoted = true
          fieldQuoted = true
          fieldPending = true
          anyContent = true
        else
          append(b)
          fieldPending = true
          anyContent = true
    true

  /** One field ends: hand its span to the sink and reset the buffer for the next. */
  private def endField(sink: (Int, Boolean) => Unit): Unit =
    sink(fieldLen, fieldQuoted)
    fieldLen = 0
    fieldQuoted = false

  /** True when the field so far holds only spaces, so a quote still opens the field. */
  private def whitespacePrefix: Boolean =
    var i = 0
    while i < fieldLen do
      if field(i) != ' '.toByte then return false
      i += 1
    true

  private def nextByte(): Int =
    if pos < end then
      val b = buffer(pos) & 0xff
      pos += 1
      b
    else if fill() then
      val b = buffer(pos) & 0xff
      pos += 1
      b
    else
      eof = true
      -1

  private def peekByte(): Int =
    if pos < end then buffer(pos) & 0xff
    else if fill() then buffer(pos) & 0xff
    else -1

  private def fill(): Boolean =
    val read = in.read(buffer, 0, buffer.length)
    if read <= 0 then false
    else
      pos = 0
      end = read
      if !bomChecked then
        bomChecked = true
        if read >= 3 && (buffer(0) & 0xff) == 0xef && (buffer(1) & 0xff) == 0xbb
          && (buffer(2) & 0xff) == 0xbf
        then pos = 3
      true

  /** True when the current field's converter ignores the bytes (an unprojected column). */
  private def skippingField: Boolean =
    !collectingStrings && fieldIndex < converters.length &&
      (converters(fieldIndex) eq SkipConverter)

  private def append(b: Int): Unit =
    if !skippingField then
      if fieldLen == field.length then field = Arrays.copyOf(field, field.length * 2)
      field(fieldLen) = b.toByte
      fieldLen += 1
