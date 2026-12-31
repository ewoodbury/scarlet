package com.ewoodbury.scarlet.sql.internal

import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import net.sf.jsqlparser.JSQLParserException
import net.sf.jsqlparser.parser.feature.Feature
import net.sf.jsqlparser.parser.{CCJSqlParser, CCJSqlParserConstants, CCJSqlParserUtil}
import net.sf.jsqlparser.statement.Statement

import com.ewoodbury.scarlet.core.internal.ScarletFailure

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
    SqlDoubleSlash.check(text)
    val _ = calls.incrementAndGet()
    val used = new AtomicReference[Option[CCJSqlParser]](None)
    val parsed =
      try
        CCJSqlParserUtil.parse(
          text,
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
            case _ => throw failed
    if used.get.exists(parser => !onlySemicolons(parser, 1)) then
      throw ScarletFailure.unsupported("more than one statement is not supported")
    SqlClauses.check(parsed)
    parsed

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
