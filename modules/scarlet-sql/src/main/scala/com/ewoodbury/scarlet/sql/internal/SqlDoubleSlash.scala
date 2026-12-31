package com.ewoodbury.scarlet.sql.internal

/**
 * Writes `//` as `DIV`, which JSqlParser reads as whole-number division. It would take `//` for a
 * line comment and silently drop the rest of the line. Skips single-quoted strings (including
 * doubled quotes), double-quoted and backtick-quoted identifiers, `--` line comments and block
 * comments.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[sql] object SqlDoubleSlash:

  private val None = '\u0000'

  def rewrite(text: String): String =
    val found = places(text)
    if found.isEmpty then text
    else
      val starts = 0 +: found.map(_ + 2)
      val ends = found :+ text.length
      starts.zip(ends).map((from, until) => text.substring(from, until)).mkString(" DIV ")

  /** Where each operator starts, in order. */
  private def places(text: String): Vector[Int] =
    var found = Vector.empty[Int]
    val length = text.length
    var at = 0
    var quote = None
    var lineComment = false
    var blockDepth = 0
    while at < length do
      val c = text.charAt(at)
      val next = if at + 1 < length then text.charAt(at + 1) else None
      if lineComment then
        if c == '\n' then lineComment = false
        at += 1
      else if blockDepth > 0 then
        if c == '/' && next == '*' then
          blockDepth += 1
          at += 2
        else if c == '*' && next == '/' then
          blockDepth -= 1
          at += 2
        else at += 1
      else if quote != None then
        if c == quote then
          if next == quote then at += 2
          else
            quote = None
            at += 1
        else at += 1
      else if c == '\'' || c == '"' || c == '`' then
        quote = c
        at += 1
      else if c == '-' && next == '-' then
        lineComment = true
        at += 2
      else if c == '/' && next == '*' then
        blockDepth = 1
        at += 2
      else if c == '/' && next == '/' then
        found = found :+ at
        at += 2
      else at += 1
    found
