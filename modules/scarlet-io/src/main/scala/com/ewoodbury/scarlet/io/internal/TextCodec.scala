package com.ewoodbury.scarlet.io.internal

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * Field quoting and escaping shared by the writers. CSV quotes minimally: a field is quoted only
 * when it holds the delimiter, a quote, a carriage return, or a line feed, and an embedded quote
 * doubles. NDJSON escapes only what JSON requires: the quote, the backslash, and the control
 * characters, with the three common ones as short escapes and the rest as `\uXXXX`.
 */
private[io] object TextCodec:

  /** One CSV field, quoted and escaped when it needs it. */
  def csvField(text: String, delimiter: Char): String =
    if needsCsvQuoting(text, delimiter) then "\"" + text.replace("\"", "\"\"") + "\""
    else text

  private def needsCsvQuoting(text: String, delimiter: Char): Boolean =
    text.exists(char => char == delimiter || char == '"' || char == '\r' || char == '\n')

  /**
   * The delimiter rule every CSV entry point and the writer enforce: one ASCII character that is
   * not the quote, a carriage return, or a line feed, so quoting stays unambiguous.
   */
  def requireCsvDelimiter(delimiter: Char): Unit =
    if delimiter >= 0x80 then
      throw ScarletFailure.user(
        s"requirement failed: delimiter '$delimiter' must be a single ASCII character",
      )
    if delimiter == '"' || delimiter == '\r' || delimiter == '\n' then
      throw ScarletFailure.user(
        s"requirement failed: delimiter '$delimiter' cannot be a quote, CR, or LF",
      )

  // Escaping walks the text once through a growable buffer; the result is copied out at the end.
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  def jsonString(text: String): String =
    val builder = StringBuilder(text.length + 8)
    builder += '"'
    text.foreach(char =>
      char match
        case '"' =>
          builder += '\\'
          builder += '"'
        case '\\' =>
          builder += '\\'
          builder += '\\'
        case '\n' =>
          builder += '\\'
          builder += 'n'
        case '\r' =>
          builder += '\\'
          builder += 'r'
        case '\t' =>
          builder += '\\'
          builder += 't'
        case other =>
          if other < ' ' then
            builder += '\\'
            builder += 'u'
            builder += '0'
            builder += '0'
            val code = other.toInt
            builder += Character.forDigit((code >> 4) & 0x0f, 16).toUpper
            builder += Character.forDigit(code & 0x0f, 16).toUpper
          else builder += other,
    )
    builder += '"'
    builder.toString
