package com.ewoodbury.scarlet.sql.internal

import com.ewoodbury.scarlet.core.ColumnField

/**
 * Near-name hints for unknown columns and tables. A name within edit distance two of a known one,
 * or a prefix of it, is probably a typo; the message says so, and lists the columns when there are
 * ten or fewer. Distant names keep the plain message.
 */
private[sql] object SqlNear:

  /** The `missingColumn` message for a name looked up in a row shape. */
  def missingColumn(name: String, fields: Vector[ColumnField]): String =
    missingColumn(name, fields.map(_.name))

  def missingColumn(name: String, candidates: Seq[String]): String =
    near(name, candidates) match
      case Some(suggestion) =>
        val list =
          if candidates.size <= 10 then s" The table has columns: ${candidates.mkString(", ")}."
          else ""
        s"column $name is not in the table. Did you mean $suggestion?$list"
      case None => s"column $name is not in the table"

  def missingTable(name: String, candidates: Seq[String]): String =
    near(name, candidates) match
      case Some(suggestion) => s"table $name is not registered. Did you mean $suggestion?"
      case None => s"table $name is not registered"

  private def near(name: String, candidates: Seq[String]): Option[String] =
    val lower = name.toLowerCase(java.util.Locale.ROOT)
    candidates
      .map(candidate => (distance(lower, candidate.toLowerCase(java.util.Locale.ROOT)), candidate))
      .filter { case (d, candidate) =>
        d <= (if lower.length <= 2 then 1 else 2) ||
        candidate.toLowerCase(java.util.Locale.ROOT).startsWith(lower)
      }
      .minByOption(_._1)
      .map(_._2)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def distance(left: String, right: String): Int =
    var previous = (0 to right.length).toVector
    var first = 0
    var last = 0
    left.foreach { ch =>
      first += 1
      var current = Vector(first)
      last = first
      right.indices.foreach { index =>
        val cost = if ch == right.charAt(index) then 0 else 1
        last = Math.min(
          Math.min(last + 1, previous.lift(index + 1).getOrElse(0) + 1),
          previous.lift(index).getOrElse(0) + cost,
        )
        current = current :+ last
      }
      previous = current
    }
    last
