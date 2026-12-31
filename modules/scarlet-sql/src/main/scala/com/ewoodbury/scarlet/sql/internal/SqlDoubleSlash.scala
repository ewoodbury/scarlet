package com.ewoodbury.scarlet.sql.internal

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * Refuses `//` as an operator before JSqlParser reads it as a line comment and silently drops the
 * rest of the line. Skips single-quoted strings (including doubled quotes), double-quoted and
 * backtick-quoted identifiers, `--` line comments and `/* */` block comments.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[sql] object SqlDoubleSlash:

  private val None = '\u0000'

  def check(text: String): Unit =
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
        throw ScarletFailure.unsupported("the // operator is not supported")
      else at += 1
