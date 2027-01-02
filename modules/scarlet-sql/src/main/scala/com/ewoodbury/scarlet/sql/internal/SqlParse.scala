package com.ewoodbury.scarlet.sql.internal

import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import net.sf.jsqlparser.JSQLParserException
import net.sf.jsqlparser.parser.feature.Feature
import net.sf.jsqlparser.parser.{CCJSqlParser, CCJSqlParserConstants, CCJSqlParserUtil}
import net.sf.jsqlparser.statement.Statement

import com.ewoodbury.scarlet.core.internal.{DecimalRules, ScarletFailure}

/**
 * SQL text to the parsed statement, through one bounded cache. A hit does not call the parser.
 * Entries are read only: callers synchronize on the statement while they walk it, and nothing in
 * this module writes back into a parsed node.
 */
private[sql] object SqlParse:

  Preload.start()

  private[sql] val Capacity: Int = 256

  private val calls = new AtomicLong

  private val cache = new Cache(parse(_))

  /** How many times this process called the parser. Tests use it to see a cache hit. */
  private[sql] def parserCalls: Long = calls.get

  /**
   * The statement for `text`, parsed on the first request. A second request for the same text
   * returns the same instance.
   */
  def load(text: String): Statement = cache.load(text)

  /**
   * One statement, or a refusal. The parser stops at the first semicolon, so what it left unread
   * is checked here. `timeoutMillis` overrides the parser's own limit.
   */
  private[sql] def parse(text: String, timeoutMillis: Option[Long] = None): Statement =
    val _ = calls.incrementAndGet()
    val used = new AtomicReference[Option[CCJSqlParser]](None)
    val parsed =
      try
        CCJSqlParserUtil.parse(
          rewriteIntegers(SqlDoubleSlash.rewrite(text)),
          parser =>
            timeoutMillis.foreach(millis => parser.withTimeOut(millis))
            used.set(Some(parser)),
        )
      catch
        case failed: JSQLParserException =>
          failed.getCause match
            case _: TimeoutException =>
              val limit = used.get.map(_.getAsLong(Feature.timeOut).longValue).getOrElse(0L)
              throw ScarletFailure.user(s"the statement did not parse within $limit ms", failed)
            case _ => throw ScarletFailure.user(oneLine(failed.getMessage), failed)
        case failed: NumberFormatException =>
          // A number token past every supported type: name the refusal, never leak the raw error.
          throw ScarletFailure.user("a number literal does not fit a supported type", failed)
    if used.get.exists(parser => !onlySemicolons(parser, 1)) then
      throw ScarletFailure.unsupported("more than one statement is not supported")
    SqlClauses.check(parsed)
    parsed

  /**
   * Writes an integer token a long does not hold as a fractional token with a trailing `.0`, so
   * the parser reads it as a decimal and [[DecimalLiteral]] sizes it. Skips single-quoted strings
   * (including doubled quotes), double-quoted and backtick-quoted identifiers, `--` line comments
   * and block comments, and digit runs that belong to a name, a fraction or an exponent.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def rewriteIntegers(text: String): String =
    val length = text.length
    val out = new java.lang.StringBuilder(length)
    var at = 0
    var quote = '\u0000'
    var lineComment = false
    var blockDepth = 0
    while at < length do
      val c = text.charAt(at)
      val next = if at + 1 < length then text.charAt(at + 1) else '\u0000'
      if lineComment then
        if c == '\n' then lineComment = false
        out.append(c)
        at += 1
      else if blockDepth > 0 then
        out.append(c)
        if c == '/' && next == '*' then
          blockDepth += 1
          at += 2
          val _ = out.append(next)
        else if c == '*' && next == '/' then
          blockDepth -= 1
          at += 2
          val _ = out.append(next)
        else at += 1
      else if quote != '\u0000' then
        out.append(c)
        if c == quote then
          if next == quote then
            val _ = out.append(next)
            at += 2
          else
            quote = '\u0000'
            at += 1
        else at += 1
      else if c == '\'' || c == '"' || c == '`' then
        quote = c
        out.append(c)
        at += 1
      else if c == '-' && next == '-' then
        lineComment = true
        out.append(c)
        val _ = out.append(next)
        at += 2
      else if c == '/' && next == '*' then
        blockDepth = 1
        out.append(c)
        val _ = out.append(next)
        at += 2
      else if c >= '0' && c <= '9' then
        val start = at
        while at < length && text.charAt(at) >= '0' && text.charAt(at) <= '9' do at += 1
        val run = text.substring(start, at)
        val before = if start > 0 then text.charAt(start - 1) else '\u0000'
        val after = if at < length then text.charAt(at) else '\u0000'
        val bare =
          !isWord(before) && before != '.' && !isWord(after) && after != '.'
        if bare && run.length > DecimalRules.MaxPrecision
          && new java.math.BigInteger(run)
            .compareTo(java.math.BigInteger.valueOf(Long.MaxValue)) > 0
        then
          out.append(run)
          val _ = out.append(".0")
        else
          val _ = out.append(run)
      else
        out.append(c)
        at += 1
    out.toString

  /**
   * One line for a parser failure: the word the parser met, its line and column, and a short hint.
   * The parser's own dump lists every token it expected; the user needs the first one.
   */
  private def oneLine(raw: String): String =
    val word = """Encountered unexpected token:\s*"?([^\s"]*)"?\s*(?:< |["\n])""".r
      .findFirstMatchIn(raw)
      .map(_.group(1))
      .filter(_.nonEmpty)
      .getOrElse("end of input")
      .replace("<EOF>", "end of input")
    val place = """at line (\d+), column (\d+)""".r
      .findFirstMatchIn(raw)
      .map { found =>
        s" at line ${found.group(1)}, column ${found.group(2)}"
      }
      .getOrElse("")
    val hint =
      if word == "end of input" || word == "<EOF>" then
        "the statement ends here; add the missing value or clause"
      else s"check the clause before \"$word\""
    s"""unexpected "$word"$place. $hint"""

  private def isWord(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '$'

  /** Trailing semicolons only: the parser stops at the first one, and the rest must be more. */
  private def onlySemicolons(parser: CCJSqlParser, index: Int): Boolean =
    parser.getToken(index).kind match
      case CCJSqlParserConstants.ST_SEMICOLON => onlySemicolons(parser, index + 1)
      case CCJSqlParserConstants.EOF => true
      case _ => false

  /**
   * At most [[Capacity]] statements, least recently used out first. The lock is held to look up
   * and to store, never to parse, so a slow statement does not hold up another one. Two threads
   * that miss on the same text both parse it and share the one stored first.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.MutableDataStructures",
      "org.wartremover.warts.Null",
    ),
  )
  private[sql] final class Cache(parse: String => Statement):

    private val stored =
      new java.util.LinkedHashMap[String, Statement](Capacity, 0.75f, true):
        override protected def removeEldestEntry(
            eldest: java.util.Map.Entry[String, Statement],
        ): Boolean =
          size > Capacity

    def count: Int = stored.synchronized(stored.size)

    def load(text: String): Statement =
      stored.synchronized(Option(stored.get(text))).getOrElse {
        val parsed = parse(text)
        stored.synchronized {
          Option(stored.putIfAbsent(text, parsed)).getOrElse(parsed)
        }
      }
