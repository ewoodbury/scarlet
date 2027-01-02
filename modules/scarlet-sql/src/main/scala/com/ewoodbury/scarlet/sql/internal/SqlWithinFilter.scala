package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

/**
 * Rewrites `percentile_cont(p) WITHIN GROUP (ORDER BY x [DESC]) FILTER (WHERE p)` into the
 * equivalent ordered-set aggregate over `CASE WHEN p THEN x ELSE NULL END`, because the SQL parser
 * accepts FILTER only before the ordered-set tail. Quantiles skip NULLs, so the excluded rows
 * disappear and the direction/NULLS suffix stays on the CASE expression.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[sql] object SqlWithinFilter:

  private final case class Edit(start: Int, end: Int, text: String)

  def rewrite(text: String): String =
    if !containsWord(text, "within") || !containsWord(text, "filter") then text
    else
      val edits = scan(text)
      if edits.isEmpty then text
      else
        val out = new java.lang.StringBuilder(text.length)
        var last = 0
        edits.foreach { edit =>
          out.append(text, last, edit.start)
          out.append(edit.text)
          last = edit.end
        }
        out.append(text, last, text.length)
        out.toString

  private def containsWord(text: String, word: String): Boolean =
    text.toLowerCase(Locale.ROOT).contains(word)

  private def scan(text: String): Vector[Edit] =
    var edits = Vector.empty[Edit]
    val length = text.length
    var at = 0
    var quote = '\u0000'
    var lineComment = false
    var blockDepth = 0
    while at < length do
      val c = text.charAt(at)
      val next = if at + 1 < length then text.charAt(at + 1) else '\u0000'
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
      else if quote != '\u0000' then
        if c == quote then
          if next == quote then at += 2
          else
            quote = '\u0000'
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
      else if wordAt(text, at, "within") then
        rewriteAt(text, at) match
          case Some(edit) =>
            edits = edits :+ edit
            at = edit.end
          case None => at += 1
      else at += 1
    edits

  private def rewriteAt(text: String, start: Int): Option[Edit] =
    val afterWithin = skipSpace(text, start + "within".length)
    if !wordAt(text, afterWithin, "group") then None
    else
      val open = skipSpace(text, afterWithin + "group".length)
      if open >= text.length || text.charAt(open) != '(' then None
      else
        closing(text, open).flatMap { close =>
          val afterGroup = skipSpace(text, close + 1)
          if !wordAt(text, afterGroup, "filter") then None
          else
            val filterOpen = skipSpace(text, afterGroup + "filter".length)
            if filterOpen >= text.length || text.charAt(filterOpen) != '(' then None
            else
              closing(text, filterOpen).flatMap { filterClose =>
                val order = text.substring(open + 1, close).trim
                val orderLower = order.toLowerCase(Locale.ROOT)
                if !orderLower.startsWith("order") then None
                else
                  val afterOrder = order.substring("order".length).trim
                  if !afterOrder.toLowerCase(Locale.ROOT).startsWith("by") then None
                  else
                    val rest = afterOrder.substring("by".length).trim
                    val condition = text.substring(filterOpen + 1, filterClose).trim
                    val condLower = condition.toLowerCase(Locale.ROOT)
                    if !condLower.startsWith("where") then None
                    else
                      val predicate = condition.substring("where".length).trim
                      val (body, suffix) = splitOrder(rest)
                      val replacement =
                        text.substring(start, open + 1) +
                          "ORDER BY CASE WHEN " + predicate + " THEN " + body +
                          " ELSE NULL END" + suffix + ")"
                      Some(Edit(start, filterClose + 1, replacement))
              }
        }

  private def splitOrder(content: String): (String, String) =
    var body = content.trim
    var suffix = ""
    val nulls = """(?is)^(.*?)(\s+nulls\s+(?:first|last))\s*$""".r
    body match
      case nulls(rest, tail) =>
        suffix = tail + suffix
        body = rest
      case _ => ()
    val direction = """(?is)^(.*?)(\s+(?:asc|desc))\s*$""".r
    body match
      case direction(rest, tail) =>
        suffix = tail + suffix
        body = rest
      case _ => ()
    (body.trim, suffix)

  private def wordAt(text: String, at: Int, word: String): Boolean =
    at >= 0 && at + word.length <= text.length &&
      text.regionMatches(true, at, word, 0, word.length) &&
      (at == 0 || !identifier(text.charAt(at - 1))) &&
      (at + word.length == text.length || !identifier(text.charAt(at + word.length)))

  private def identifier(c: Char): Boolean =
    Character.isLetterOrDigit(c) || c == '_' || c == '$'

  private def skipSpace(text: String, at: Int): Int =
    var found = at
    while found < text.length && Character.isWhitespace(text.charAt(found)) do found += 1
    found

  private def closing(text: String, open: Int): Option[Int] =
    var at = open
    var depth = 0
    var quote = '\u0000'
    var lineComment = false
    var blockDepth = 0
    while at < text.length do
      val c = text.charAt(at)
      val next = if at + 1 < text.length then text.charAt(at + 1) else '\u0000'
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
      else if quote != '\u0000' then
        if c == quote then
          if next == quote then at += 2
          else
            quote = '\u0000'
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
      else if c == '(' then
        depth += 1
        at += 1
      else if c == ')' then
        depth -= 1
        if depth == 0 then return Some(at)
        at += 1
      else at += 1
    None
