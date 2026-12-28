package com.ewoodbury.scarlet.core.internal

/**
 * One SQL `LIKE` pattern matched against UTF-8 bytes. The pattern must pass
 * [[LikeMatch.asciiNoUnderscore]]: its literal parts then line up with those of the decoded text.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class ByteLike(pattern: String):

  private val parts: Array[ByteSearch] =
    pattern.split('%').filter(_.nonEmpty).map(new ByteSearch(_))
  private val wild = pattern.indexOf('%') >= 0
  private val startsFixed = pattern.nonEmpty && pattern.charAt(0) != '%'
  private val endsFixed = pattern.nonEmpty && pattern.charAt(pattern.length - 1) != '%'

  /** The text a match must contain, when the pattern starts with `%` and has any text. */
  val first: Option[ByteSearch] = if startsFixed then None else parts.headOption

  def matches(bytes: Array[Byte], offset: Int, length: Int): Boolean =
    if parts.length == 0 then wild || length == 0
    else if !wild then length == parts(0).length && parts(0).isAt(bytes, offset)
    else
      var from = offset
      var end = offset + length
      var part = 0
      var until = parts.length
      if startsFixed then
        if parts(0).length > length || !parts(0).isAt(bytes, offset) then return false
        from += parts(0).length
        part = 1
      if endsFixed then
        until -= 1
        end -= parts(until).length
        if end < from || !parts(until).isAt(bytes, end) then return false
      while part < until do
        val last = end - parts(part).length
        val found = if from > last then -1 else parts(part).indexOf(bytes, from, last)
        if found < 0 then return false
        from = found + parts(part).length
        part += 1
      true
