package com.ewoodbury.scarlet.sql.internal

import java.util.concurrent.atomic.AtomicLong

import net.sf.jsqlparser.parser.CCJSqlParserUtil
import net.sf.jsqlparser.statement.Statement

/**
 * A bounded cache from SQL text to the parsed statement. A hit does not call the parser. Entries
 * are read only: callers synchronize on the statement while they walk it, and nothing in this
 * module writes back into a parsed node.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Null",
  ),
)
private[sql] object SqlParse:

  private[sql] val Capacity: Int = 256

  private val calls = new AtomicLong

  private val stored =
    new java.util.LinkedHashMap[String, Statement](Capacity, 0.75f, true):
      override protected def removeEldestEntry(
          eldest: java.util.Map.Entry[String, Statement],
      ): Boolean =
        size > Capacity

  /** How many times this process called the parser. Tests use it to see a cache hit. */
  private[sql] def parserCalls: Long = calls.get

  /**
   * The statement for `text`, parsed on the first request. A second request for the same text
   * returns the same instance.
   */
  def load(text: String): Statement =
    stored.synchronized {
      val found = stored.get(text)
      if found != null then found
      else
        val parsed = parseNew(text)
        val _ = stored.put(text, parsed)
        parsed
    }

  private def parseNew(text: String): Statement =
    val _ = calls.incrementAndGet()
    CCJSqlParserUtil.parse(text)
