package com.ewoodbury.scarlet.core.internal

/**
 * SQL `LIKE` against one JVM string.
 *
 * `%` in the pattern is any sequence, including empty. A `%` in the text is an ordinary character.
 * `_` is one UTF-16 code unit. There is no escape. Matching is case sensitive. `"é"` and
 * `"e\u0301"` do not match each other.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object LikeMatch:

  /**
   * A reusable matcher for `pattern`. A pattern without `_` is split once on `%` and matched by
   * sequential `String.indexOf` calls; a pattern with `_` falls back to [[matches]].
   */
  def matcher(pattern: String): String => Boolean =
    if pattern.indexOf('_') >= 0 then (text: String) => matches(text, pattern)
    else
      var segments = 0
      var start = 0
      var at = 0
      while at <= pattern.length do
        if at == pattern.length || pattern.charAt(at) == '%' then
          if at > start then segments += 1
          start = at + 1
        at += 1
      val parts = new Array[String](segments)
      var index = 0
      start = 0
      at = 0
      while at <= pattern.length do
        if at == pattern.length || pattern.charAt(at) == '%' then
          if at > start then
            parts(index) = pattern.substring(start, at)
            index += 1
          start = at + 1
        at += 1
      val hasPercent = pattern.indexOf('%') >= 0
      val anchoredStart = pattern.nonEmpty && pattern.charAt(0) != '%'
      val anchoredEnd = pattern.nonEmpty && pattern.charAt(pattern.length - 1) != '%'
      (text: String) => simpleMatches(text, parts, hasPercent, anchoredStart, anchoredEnd)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def simpleMatches(
      text: String,
      parts: Array[String],
      hasPercent: Boolean,
      anchoredStart: Boolean,
      anchoredEnd: Boolean,
  ): Boolean =
    if parts.isEmpty then hasPercent
    else if !hasPercent then text == parts(0)
    else
      var textAt = 0
      var first = 0
      var last = parts.length
      if anchoredStart then
        if !text.startsWith(parts(0)) then return false
        textAt = parts(0).length
        first = 1
      var limit = text.length
      if anchoredEnd then
        val tail = parts(parts.length - 1)
        if !text.endsWith(tail) then return false
        limit = text.length - tail.length
        last = parts.length - 1
      if textAt > limit then return false
      var index = first
      while index < last do
        val part = parts(index)
        val found = text.indexOf(part, textAt)
        if found < 0 || found + part.length > limit then return false
        textAt = found + part.length
        index += 1
      true

  def matches(text: String, pattern: String): Boolean =
    val textLength = text.length
    val patternLength = pattern.length
    var textAt = 0
    var patternAt = 0
    var star = -1
    var mark = -1
    var failed = false
    while textAt < textLength && !failed do
      if patternAt < patternLength && pattern.charAt(patternAt) == '%' then
        star = patternAt
        mark = textAt
        patternAt += 1
      else if patternAt < patternLength && one(pattern.charAt(patternAt), text.charAt(textAt)) then
        textAt += 1
        patternAt += 1
      else if star >= 0 then
        patternAt = star + 1
        mark += 1
        textAt = mark
      else failed = true
    if failed then false
    else
      while patternAt < patternLength && pattern.charAt(patternAt) == '%' do patternAt += 1
      patternAt == patternLength

  private def one(pattern: Char, text: Char): Boolean =
    pattern == '_' || pattern == text
