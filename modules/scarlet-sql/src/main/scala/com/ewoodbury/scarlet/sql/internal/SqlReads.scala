package com.ewoodbury.scarlet.sql.internal

import java.util.regex.Pattern

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.statement.select.{AllColumns, Join, PlainSelect}

/**
 * Whether one select reads the right key of a left join.
 *
 * The join drops that key, and the left key does not stand in for it: an unmatched row has a left
 * key and no right key. A select that names the right key carries a second copy through the join.
 * The search reads the select's text, so it can ask for a copy nobody reads, and never misses one.
 */
private[sql] final class SqlReads private (plain: Option[PlainSelect]):

  private lazy val text: String = plain.fold("")(select => SqlReads.bare(select.toString))

  private lazy val star: Boolean = plain.exists { select =>
    SqlConvert.itemsOf(select).exists(item => item.getExpression.isInstanceOf[AllColumns])
  }

  /** Whether the select lists a plain `*`, so a dropped join key would silently vanish. */
  def usesStar: Boolean = star

  /** The join's own ON clause reads its inputs before the join, so it needs no copy. */
  def rightKey(side: String, name: String, join: Join): Boolean =
    plain.isEmpty || star || {
      val named = SqlReads.mention(SqlReads.bare(side), SqlReads.bare(name))
      val own = Option(join.getOnExpressions).toList.flatMap(_.asScala.toList)
      val inOn = own.map(part => SqlReads.count(named, SqlReads.bare(String.valueOf(part)))).sum
      SqlReads.count(named, text) > inOn
    }

private[sql] object SqlReads:

  /** For a caller that does not hold the select. Every right key is kept. */
  val all: SqlReads = new SqlReads(None)

  def of(plain: PlainSelect): SqlReads = new SqlReads(Some(plain))

  /** Quotes around a name do not change which column it is. */
  private def bare(text: String): String = text.replaceAll("[\"`]", "")

  /** `side.name`, or `name` with no qualifier. A name after another qualifier is not this one. */
  private def mention(side: String, name: String): Pattern =
    val qualified = s"""(?:${Pattern.quote(side)}\\s*\\.\\s*)?${Pattern.quote(name)}"""
    Pattern.compile(s"""(?<![\\w.])$qualified(?!\\w)""", Pattern.CASE_INSENSITIVE)

  private def count(pattern: Pattern, text: String): Int =
    pattern.matcher(text).results().count().toInt
