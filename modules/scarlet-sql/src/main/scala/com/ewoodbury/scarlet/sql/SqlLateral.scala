package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.Expression
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.{AllColumns, LateralSubSelect, PlainSelect}

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * A `LATERAL` subquery in `FROM`.
 *
 * An uncorrelated body is the same derived table. One equality to the outer row joins that key and
 * keeps every matching inner row. The right key is dropped. A non-equality stays rejected.
 */
private[sql] object SqlLateral:

  final case class Joined(
      rows: DistCollection[WideRow],
      rightName: String,
      rightOrdinals: Vector[Int],
      kept: Option[(String, String, Int)],
  )

  /** True when the body reads the outer row. A derived inner from stays on the old path. */
  def seesOuter(outer: SqlConvert.Frame, lateral: LateralSubSelect): Boolean =
    body(outer, lateral).isDefined

  /** The joined rows. The caller has already seen an outer column. */
  def rewrite(outer: SqlConvert.Frame, lateral: LateralSubSelect): Joined =
    val (plain, inner) = body(outer, lateral).getOrElse(refuse())
    val (outerKey, innerKey, local) = links(plain.getWhere, outer, inner)
    if !SqlCorrelate.sameKind(
        SqlConvert.kindAt(outer, outerKey),
        SqlConvert.kindAt(inner, innerKey),
      )
    then throw new IllegalArgumentException("correlation needs the same int, long, or decimal")
    val filtered = local.foldLeft(inner)((current, part) => SqlPred.predicate(part, current))
    val (rows, keyAt, keyName, selectedKey) = project(filtered, plain, innerKey, outer, inner)
    val name = aliasOf(lateral)
    val width = SqlConvert.schema(outer).size
    val joined = outer.rows.joinColumns(rows, outerKey, keyAt)
    val ordinals = rightOrdinals(width, fieldsOf(rows).size, keyAt)
    val kept = if selectedKey then Some((name, keyName, outerKey)) else None
    Joined(joined, name, ordinals, kept)

  private def body(
      outer: SqlConvert.Frame,
      lateral: LateralSubSelect,
  ): Option[(PlainSelect, SqlConvert.Frame)] =
    val plain = lateral.getPlainSelect
    if plain == null || plain.getFromItem == null || joined(plain) then None
    else
      plain.getFromItem match
        case _: Table =>
          val inner = SqlConvert.bind(outer.tables, plain.getFromItem)
          val selected = SqlConvert.itemsOf(plain).map(SqlConvert.expressionOf)
          val where = Option(plain.getWhere).toList
          val seen = (selected ++ where).exists(expr => SqlFrom.mentionsOuter(expr, outer, inner))
          if seen then Some((plain, inner)) else None
        case _ => None

  private def links(
      where: Expression,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (Int, Int, Vector[Expression]) =
    val parts = if where == null then Nil else SqlFrom.conjuncts(where)
    val (link, local) =
      parts.foldLeft((Option.empty[(Int, Int)], Vector.empty[Expression])) {
        case ((found, rest), part) =>
          SqlFrom.equiLink(part, outer, inner) match
            case Some(pair) =>
              if found.isDefined then refuse()
              (Some(pair), rest)
            case None if SqlFrom.mentionsOuter(part, outer, inner) =>
              refuse()
            case None =>
              (found, rest :+ part)
      }
    link match
      case Some(pair) => (pair._1, pair._2, local)
      case None => refuse()

  private def project(
      frame: SqlConvert.Frame,
      plain: PlainSelect,
      key: Int,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (DistCollection[WideRow], Int, String, Boolean) =
    val chosen = SqlConvert.itemsOf(plain).flatMap { item =>
      SqlConvert.unwrap(SqlConvert.expressionOf(item)) match
        case _: AllColumns => SqlConvert.schema(frame).indices.toList
        case column: Column =>
          if SqlFrom.mentionsOuter(column, outer, inner) then refuse()
          List(SqlFrom.owned(inner, column).getOrElse(SqlConvert.unsupported(item)))
        case _ => SqlConvert.unsupported(item)
    }
    if chosen.isEmpty then SqlConvert.unsupported(plain)
    val selectedKey = chosen.contains(key)
    val ordered = if selectedKey then chosen else key :: chosen
    val spec = ordered.map { ordinal =>
      val name = SqlConvert.schema(frame).lift(ordinal).map(_.name).getOrElse("k")
      (ordinal, name)
    }.toVector
    val keyName = spec.find((ordinal, _) => ordinal == key).map(_._2).getOrElse("k")
    val rows = frame.rows.projectColumns(spec)
    (rows, ordered.indexOf(key), keyName, selectedKey)

  private def aliasOf(lateral: LateralSubSelect): String =
    val alias = lateral.getAlias
    val name = if alias == null then null else alias.getName
    if name == null || name.isEmpty then SqlConvert.unsupported(lateral)
    else if alias.getAliasColumns != null && !alias.getAliasColumns.isEmpty then
      SqlConvert.unsupported(alias)
    else name

  private def rightOrdinals(width: Int, count: Int, keyAt: Int): Vector[Int] =
    (0 until count)
      .foldLeft((width, Vector.empty[Int])) { case ((cursor, found), index) =>
        if index == keyAt then (cursor, found) else (cursor + 1, found :+ cursor)
      }
      ._2

  private def fieldsOf(rows: DistCollection[WideRow]): Vector[ColumnField] =
    WideFields
      .known(rows.plan)
      .getOrElse(throw new IllegalArgumentException("the table has no wide schema"))

  private def joined(plain: PlainSelect): Boolean =
    val joins = plain.getJoins
    joins != null && !joins.isEmpty

  private def refuse(): Nothing =
    throw new IllegalArgumentException("a correlated subquery is not supported")
