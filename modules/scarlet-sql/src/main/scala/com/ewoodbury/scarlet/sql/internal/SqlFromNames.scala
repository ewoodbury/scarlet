package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.schema.Column

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * The left key that remains after an inner join drops the matching right key.
 */
private[sql] object SqlFromNames:

  def keptHit(
      frame: SqlConvert.Frame,
      column: Column,
      name: String,
  ): Option[Int] =
    val wanted = SqlFrom.qualifier(column)
    val hits = frame.keptKeys.flatMap { (side, columnName, ordinal) =>
      val named = columnName.equalsIgnoreCase(name)
      val sided = wanted.forall(label => side.equalsIgnoreCase(label))
      if named && sided then Some(ordinal) else None
    }
    hits match
      case Vector(ordinal) => Some(ordinal)
      case many if many.size > 1 =>
        throw ScarletFailure.user(s"column $name is on both sides of the join")
      case _ => None

  def keptNames(frame: SqlConvert.Frame, name: String): Vector[Int] =
    frame.keptKeys.flatMap { (_, columnName, ordinal) =>
      if columnName.equalsIgnoreCase(name) then Some(ordinal) else None
    }
