package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.{Alias, Expression}
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.{FromItem, LateralSubSelect, PlainSelect, TableFunction}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{ColumnField, Row}
import com.ewoodbury.scarlet.sql.internal.SqlConvert.Frame

/**
 * Accesses such as `s.a` and `l[1]` that a join or a subquery reads.
 *
 * A join key is a column of one table. So an access is computed on the table that it reads, which
 * then stands in for the table in the select. [[SqlNested]] does the same for all other clauses.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
private[sql] object SqlNestedFrom:

  /** Ends the name of a column that a table has only for a join. It has no width in a message. */
  private[internal] val Hidden = "\u200b"

  def hidden(field: ColumnField): Boolean = field.name.endsWith(Hidden)

  /** A select with a join, where ON and WHERE have no access to one table alone. */
  def joined(
      plain: PlainSelect,
      tables: Map[String, Dataset[Row]],
  ): (PlainSelect, Map[String, Dataset[Row]]) =
    val asIs = !SqlFrom.hasJoins(plain) ||
      !suspect(plain, links(plain)) && !plain.getJoins.asScala.exists(SqlUnnest.called)
    if asIs then (plain, tables)
    else
      val own = SqlNested.copy(plain)
      (own, compute(own, links(own), tables))

  /** The frame without the columns that only a join read. */
  def shown(frame: Frame): Frame =
    val fields = SqlConvert.schema(frame)
    if !fields.exists(hidden) then frame
    else
      val kept = fields.zipWithIndex.filterNot((field, _) => hidden(field))
      val places = kept.zipWithIndex.map { case ((_, from), to) => from -> to }.toMap
      frame.copy(
        rows = SqlRel.project(frame.rows, kept.map((field, from) => (from, field.name))),
        scopes = frame.scopes.map((name, ordinals) => (name, ordinals.flatMap(places.get))),
        keptKeys = frame.keptKeys.flatMap { (side, name, at) =>
          places.get(at).map(to => (side, name, to))
        },
        userMask = frame.userMask.flatMap(places.get),
      )

  /** Whether a subquery has an access to one of its own tables. */
  def needed(body: PlainSelect, tables: Map[String, Dataset[Row]]): Boolean =
    val exprs = all(body)
    suspect(body, exprs) && {
      val frames = open(body, tables).map(_._2)
      SqlNestedReads.in(exprs).columns.exists(column => place(column, frames).isDefined)
    } || SqlNestedReads.in(exprs).subqueries.exists(inner => needed(inner.body, tables))

  /** Computes each access of a subquery, and of those in it, to one of its own tables. */
  def computed(
      body: PlainSelect,
      tables: Map[String, Dataset[Row]],
  ): Map[String, Dataset[Row]] =
    val exprs = all(body)
    val inner = SqlNestedReads.in(exprs).subqueries.foldLeft(tables) { (known, sub) =>
      if sub.star then known else computed(sub.body, known)
    }
    if suspect(body, exprs) then compute(body, exprs, inner) else inner

  /** Every expression of a select, but for those in derived tables. */
  def all(plain: PlainSelect): Vector[Expression] = SqlNested.partsOf(plain) ++ links(plain)

  private def links(plain: PlainSelect): Vector[Expression] =
    Option(plain.getJoins).toVector
      .flatMap(_.asScala)
      .flatMap(join => Option(join.getOnExpressions).toVector.flatMap(_.asScala)) ++
      Option(plain.getWhere)

  private def items(plain: PlainSelect): Vector[FromItem] =
    (Option(plain.getFromItem) ++
      Option(plain.getJoins).toVector
        .flatMap(_.asScala)
        .flatMap(j => Option(j.getRightItem))).toVector

  /** The names of the tables of a select. */
  def names(plain: PlainSelect): Vector[String] = items(plain).flatMap { item =>
    Option(item.getAlias).flatMap(alias => Option(SqlNames.alias(alias))).orElse {
      item match
        case table: Table => Option(SqlNames.table(table))
        case _ => None
    }
  }

  /** Whether a column does not look like one of a table. Most selects stop here. */
  private def suspect(plain: PlainSelect, exprs: Vector[Expression]): Boolean =
    val known = names(plain)
    SqlNestedReads.in(exprs).columns.exists { column =>
      SqlNested.marked(column) || SqlNested.qualifiers(column).headOption.exists { name =>
        !known.exists(_.equalsIgnoreCase(name))
      }
    }

  /** Each table that can be read alone, with its place in FROM. */
  private def open(
      plain: PlainSelect,
      tables: Map[String, Dataset[Row]],
  ): Vector[(Int, Frame)] =
    // The tables of its own WITH are not known here.
    if Option(plain.getWithItemsList).exists(!_.isEmpty) && !SqlFrom.hasJoins(plain) then
      Vector.empty
    else
      items(plain).zipWithIndex.flatMap {
        case (_: LateralSubSelect | _: TableFunction, _) => None
        case (item, at) =>
          val (name, rows, _) = SqlFrom.opened(item, tables)
          Some((at, Frame(rows, 0, Set(name), tables)))
      }

  /** The one table that has all an access reads. */
  private def place(column: Column, frames: Vector[Frame]): Option[(Int, SqlNested.Access)] =
    val table = SqlNested.qualifiers(column).headOption
    val named =
      frames.filter(frame => table.exists(t => frame.names.exists(_.equalsIgnoreCase(t))))
    val found = frames.zipWithIndex.flatMap { (frame, at) =>
      if named.nonEmpty && !named.exists(_ eq frame) then None
      else
        SqlNested
          .resolve(frame, column)
          .filter { access =>
            SqlNestedReads.in(SqlNested.indexExprs(access.index)).columns.forall { key =>
              SqlFrom.owned(frame, key).isDefined
            }
          }
          .map((at, _))
    }
    found match
      case Vector(one) => Some(one)
      case _ => None

  /** Puts tables with the computed columns in FROM, and names the columns in `exprs`. */
  private def compute(
      plain: PlainSelect,
      exprs: Vector[Expression],
      tables: Map[String, Dataset[Row]],
  ): Map[String, Dataset[Row]] =
    val opened = open(plain, tables)
    val before = opened.map(_._2)
    val after = SqlNestedReads.in(exprs).columns.foldLeft(before) { (frames, column) =>
      place(column, frames).fold(frames) { (at, access) =>
        frames.lift(at).fold(frames) { frame =>
          val (ready, name) = SqlNested.compute(frame, column, access, Hidden)
          column.setArrayConstructor(null)
          column.setColumnName(name)
          column.setTable(new Table(frame.names.headOption.getOrElse("")))
          frames.patch(at, Vector(ready), 1)
        }
      }
    }
    opened.map(_._1).zip(before.zip(after)).foldLeft(tables) { case (known, (at, (old, frame))) =>
      if old eq frame then known
      else
        val name = frame.names.headOption.getOrElse("")
        val stored = s"$name$Hidden${known.size}"
        val table = new Table(stored)
        table.setAlias(new Alias(name))
        if at == 0 then plain.setFromItem(table)
        else plain.getJoins.get(at - 1).setRightItem(table)
        known + (stored -> hide(frame, SqlConvert.schema(old).size))
    }

  /** The rows, where every column after the first `width` has a hidden name. */
  private[internal] def hide(frame: Frame, width: Int): Dataset[Row] =
    val fields = SqlConvert.schema(frame)
    if fields.drop(width).forall(hidden) then frame.rows
    else
      SqlRel.project(
        frame.rows,
        fields.zipWithIndex.map { (field, at) =>
          (at, if at < width || hidden(field) then field.name else field.name + Hidden)
        },
      )
