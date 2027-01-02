package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.Function
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.{AllColumns, LateralSubSelect, PlainSelect}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * A `LATERAL` subquery in `FROM`.
 *
 * An uncorrelated body is the same derived table. One equality to the outer row joins that key and
 * keeps every matching inner row. The right key is dropped. A non-equality stays rejected.
 */
private[sql] object SqlLateral:

  final case class Joined(
      rows: Dataset[Row],
      rightName: String,
      rightOrdinals: Vector[Int],
      kept: Option[(String, String, Int)],
  )

  /** True when the body reads the outer row. A derived inner from stays on the old path. */
  def seesOuter(outer: SqlConvert.Frame, lateral: LateralSubSelect): Boolean =
    body(outer, lateral).isDefined

  /** The joined rows. The caller has already seen an outer column. */
  def rewrite(outer: SqlConvert.Frame, lateral: LateralSubSelect): Joined =
    val (plain, inner) = body(outer, lateral).getOrElse(SqlCorrelate.refuse())
    if plain.getDistinct != null then SqlConvert.unsupported(plain.getDistinct)
    val (outerKey, innerKey, local) = SqlFrom.correlationLink(plain.getWhere, outer, inner)
    if !SqlCorrelate.sameKind(
        SqlConvert.kindAt(outer, outerKey),
        SqlConvert.kindAt(inner, innerKey),
      )
    then throw ScarletFailure.user("correlation needs the same int, long, decimal, or text")
    val filtered = local.foldLeft(inner)((current, part) => SqlPred.predicate(part, current))
    val (rows, keyAt, keyName, selectedKey) = project(filtered, plain, innerKey, outer, inner)
    SqlClauses.refuseGroupedTail(plain)
    val name = aliasOf(lateral)
    val width = SqlConvert.schema(outer).size
    val joined = SqlRel.join(outer.rows, rows, outerKey, keyAt)
    val ordinals = rightOrdinals(width, SqlConvert.fieldsOf(rows).size, keyAt)
    val kept = if selectedKey then Some((name, keyName, outerKey)) else None
    Joined(joined, name, ordinals, kept)

  private def body(
      outer: SqlConvert.Frame,
      lateral: LateralSubSelect,
  ): Option[(PlainSelect, SqlConvert.Frame)] =
    val plain = lateral.getPlainSelect
    if plain == null || plain.getFromItem == null || SqlFrom.hasJoins(plain) then None
    else
      plain.getFromItem match
        case _: Table =>
          val inner = SqlConvert.bind(outer.tables, plain.getFromItem)
          val selected = SqlConvert.itemsOf(plain).map(SqlConvert.expressionOf)
          val where = Option(plain.getWhere).toList
          val seen = (selected ++ where).exists(expr => SqlFrom.mentionsOuter(expr, outer, inner))
          if seen then Some((plain, inner)) else None
        case _ => None

  private def project(
      frame: SqlConvert.Frame,
      plain: PlainSelect,
      key: Int,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (Dataset[Row], Int, String, Boolean) =
    if Option(plain.getGroupBy).isDefined || SqlConvert.itemsOf(plain).exists { item =>
        SqlConvert.unwrap(SqlConvert.expressionOf(item)).isInstanceOf[Function]
      }
    then throw ScarletFailure.unsupported("an aggregate in a LATERAL body is not supported")
    val chosen = SqlConvert.itemsOf(plain).flatMap { item =>
      SqlConvert.unwrap(SqlConvert.expressionOf(item)) match
        case _: AllColumns => SqlConvert.schema(frame).indices.toList
        case column: Column =>
          if SqlFrom.mentionsOuter(column, outer, inner) then SqlCorrelate.refuse()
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
    val alias = Option(lateral.getAlias).getOrElse(SqlConvert.unsupported(lateral))
    val name =
      Option(SqlNames.alias(alias)).filter(_.nonEmpty).getOrElse(SqlConvert.unsupported(lateral))
    if Option(alias.getAliasColumns).exists(!_.isEmpty) then SqlConvert.unsupported(alias)
    else name

  private def rightOrdinals(width: Int, count: Int, keyAt: Int): Vector[Int] =
    (0 until count)
      .foldLeft((width, Vector.empty[Int])) { case ((cursor, found), index) =>
        if index == keyAt then (cursor, found) else (cursor + 1, found :+ cursor)
      }
      ._2
