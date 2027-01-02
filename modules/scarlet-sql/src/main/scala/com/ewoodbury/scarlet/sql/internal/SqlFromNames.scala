package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.schema.Column

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * A join or an alias makes each input's columns distinct. An unqualified tie names the join. A
 * column this binder computed belongs to no input.
 */
private[sql] object SqlFromNames:

  def scoped(
      frame: SqlConvert.Frame,
      column: Column,
      name: String,
  ): Option[Int] =
    val fields = SqlConvert.schema(frame)
    def at(ordinals: Vector[Int]): Option[Int] =
      ordinals.find { ordinal =>
        fields.lift(ordinal).exists(field => field.name.equalsIgnoreCase(name))
      }
    SqlFrom.qualifier(column) match
      case Some(qualifier) =>
        frame.scopes.find((side, _) => side.equalsIgnoreCase(qualifier)) match
          case Some((_, ordinals)) => at(ordinals).orElse(keptHit(frame, column, name))
          case None => None
      case None =>
        val hits =
          (frame.scopes.flatMap((_, ordinals) => at(ordinals)) ++ keptNames(frame, name)).distinct
        hits match
          case Vector(one) => Some(one)
          case more if more.size > 1 =>
            throw ScarletFailure.user(s"column $name is on both sides of the join")
          case _ =>
            val inputs = frame.scopes.flatMap(_._2).toSet
            fields.indices.find { ordinal =>
              !inputs.contains(ordinal) &&
              fields.lift(ordinal).exists(field => field.name.equalsIgnoreCase(name))
            }

  /** The surviving left key for an inner join's dropped right key. */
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

  private def keptNames(frame: SqlConvert.Frame, name: String): Vector[Int] =
    frame.keptKeys.flatMap { (_, columnName, ordinal) =>
      if columnName.equalsIgnoreCase(name) then Some(ordinal) else None
    }
