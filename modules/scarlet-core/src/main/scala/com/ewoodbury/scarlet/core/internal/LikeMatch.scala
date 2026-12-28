package com.ewoodbury.scarlet.core.internal

import java.nio.charset.StandardCharsets

/**
 * SQL `LIKE` against one JVM string.
 *
 * `%` in the pattern is any sequence, including empty. A `%` in the text is an ordinary character.
 * `_` is one UTF-16 code unit. There is no escape. Matching is case sensitive. `"é"` and
 * `"e\u0301"` do not match each other.
 *
 * [[matchesUtf8]] is the same predicate on PLAIN UTF-8 bytes, so a scan can reject a value before
 * it builds a `String`. It agrees with [[matches]] on `new String(bytes, UTF_8)`, including
 * invalid UTF-8.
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
    if parts.isEmpty then hasPercent || text.isEmpty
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
    if pattern.indexOf('_') < 0 then simpleNoUnderscore(text, pattern)
    else genericMatches(text, pattern)

  /**
   * A pattern with no `_` matches by literal segments between `%` wildcards: anchored prefix and
   * suffix use `regionMatches`, and each middle segment is searched with `regionMatches` from the
   * previous match. No per-call segment array is allocated.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def simpleNoUnderscore(text: String, pattern: String): Boolean =
    val patternLength = pattern.length
    if patternLength == 0 then return text.isEmpty
    val firstPercent = pattern.indexOf('%')
    if firstPercent < 0 then return text == pattern
    val anchoredStart = firstPercent != 0
    val anchoredEnd = pattern.charAt(patternLength - 1) != '%'
    var textAt = 0
    var patternAt = 0
    if anchoredStart then
      if firstPercent > text.length then return false
      if !text.regionMatches(0, pattern, 0, firstPercent) then return false
      textAt = firstPercent
      patternAt = firstPercent + 1
    var limit = text.length
    val middleEnd =
      if anchoredEnd then
        val lastPercent = pattern.lastIndexOf('%')
        val tailStart = lastPercent + 1
        val tailLength = patternLength - tailStart
        if tailLength > text.length then return false
        if !text.regionMatches(text.length - tailLength, pattern, tailStart, tailLength) then
          return false
        limit = text.length - tailLength
        lastPercent
      else patternLength
    if textAt > limit then return false
    var at = patternAt
    while at < middleEnd do
      val nextPercent = pattern.indexOf('%', at)
      val end = if nextPercent < 0 || nextPercent > middleEnd then middleEnd else nextPercent
      val length = end - at
      if length > 0 then
        var from = textAt
        val last = limit - length
        var found = -1
        while found < 0 && from <= last do
          if text.regionMatches(from, pattern, at, length) then found = from
          else from += 1
        if found < 0 then return false
        textAt = found + length
      at = if nextPercent < 0 || nextPercent > middleEnd then middleEnd else nextPercent + 1
    true

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def genericMatches(text: String, pattern: String): Boolean =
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

  /**
   * `matches(new String(bytes, offset, length, UTF_8), pattern)`. An ASCII pattern with no `_`
   * searches the raw bytes: an ASCII byte is never consumed by a multibyte or invalid sequence, so
   * the literal segments line up with the decoded string. Any other pattern decodes one string.
   */
  def matchesUtf8(bytes: Array[Byte], offset: Int, length: Int, pattern: String): Boolean =
    if asciiNoUnderscore(pattern) then matchesAsciiUtf8(bytes, offset, length, pattern)
    else matches(new String(bytes, offset, length, StandardCharsets.UTF_8), pattern)

  /** True when every character is ASCII and the pattern has no `_`. `%` is allowed. */
  def asciiNoUnderscore(pattern: String): Boolean =
    var i = 0
    var ok = true
    while i < pattern.length && ok do
      val c = pattern.charAt(i)
      if c == '_' || c > 127 then ok = false
      i += 1
    ok

  /**
   * [[simpleNoUnderscore]] on a byte window. `pattern` must be ASCII and contain no `_`. Offsets
   * are into the decoded window of `length` bytes starting at `offset`.
   */
  def matchesAsciiUtf8(bytes: Array[Byte], offset: Int, length: Int, pattern: String): Boolean =
    val patternLength = pattern.length
    if patternLength == 0 then return length == 0
    val firstPercent = pattern.indexOf('%')
    if firstPercent < 0 then
      return length == patternLength && regionBytes(bytes, offset, pattern, 0, patternLength)
    val anchoredStart = firstPercent != 0
    val anchoredEnd = pattern.charAt(patternLength - 1) != '%'
    var textAt = 0
    var patternAt = 0
    if anchoredStart then
      if firstPercent > length then return false
      if !regionBytes(bytes, offset, pattern, 0, firstPercent) then return false
      textAt = firstPercent
      patternAt = firstPercent + 1
    var limit = length
    val middleEnd =
      if anchoredEnd then
        val lastPercent = pattern.lastIndexOf('%')
        val tailStart = lastPercent + 1
        val tailLength = patternLength - tailStart
        if tailLength > length then return false
        val tailAt = offset + length - tailLength
        if !regionBytes(bytes, tailAt, pattern, tailStart, tailLength) then return false
        limit = length - tailLength
        lastPercent
      else patternLength
    if textAt > limit then return false
    var at = patternAt
    while at < middleEnd do
      val nextPercent = pattern.indexOf('%', at)
      val end = if nextPercent < 0 || nextPercent > middleEnd then middleEnd else nextPercent
      val seg = end - at
      if seg > 0 then
        var from = textAt
        val last = limit - seg
        var found = -1
        while found < 0 && from <= last do
          if regionBytes(bytes, offset + from, pattern, at, seg) then found = from
          else from += 1
        if found < 0 then return false
        textAt = found + seg
      at = if nextPercent < 0 || nextPercent > middleEnd then middleEnd else nextPercent + 1
    true

  private def regionBytes(
      bytes: Array[Byte],
      textFrom: Int,
      pattern: String,
      patternFrom: Int,
      n: Int,
  ): Boolean =
    var i = 0
    var same = true
    while i < n && same do
      same = (bytes(textFrom + i) & 0xff) == pattern.charAt(patternFrom + i)
      i += 1
    same
