package com.ewoodbury.scarlet.sql

import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * One recursive `WITH` name.
 *
 * The seed runs once. Each later step reads only the previous step, under the seed's column names.
 * An empty step stops. `UNION` distinct, a missing reference, and a second reference stay
 * rejected.
 */
private[sql] object SqlRecursive:

  def rows(
      item: WithItem[?],
      tables: Map[String, DistCollection[WideRow]],
  ): DistCollection[WideRow] =
    val name = nameOf(item)
    val set = operation(item)
    val selects = Option(set.getSelects).map(_.asScala.toVector).getOrElse(Vector.empty)
    val ops = Option(set.getOperations).map(_.asScala.toVector).getOrElse(Vector.empty)
    if selects.size != 2 || ops.size != 1 then
      throw new IllegalArgumentException("a recursive with must be union all")
    ops.head match
      case union: UnionOp if union.isAll && !union.isDistinct => ()
      case _: UnionOp =>
        throw new IllegalArgumentException("a recursive with must be union all")
      case _ => SqlConvert.unsupported(set)
    val seedSelect = selects(0)
    val stepSelect = selects(1)
    if references(seedSelect, name) != 0 then
      throw new IllegalArgumentException("a recursive seed must not reference its name")
    references(stepSelect, name) match
      case 1 => ()
      case 0 =>
        throw new IllegalArgumentException("a recursive term must reference the name")
      case _ =>
        throw new IllegalArgumentException("a recursive term must reference the name once")
    val produced = read(seedSelect, tables)
    val seed = align(produced, namesOf(item, produced))
    val names = schemaOf(seed).map(_.name)
    iterate(seed, seed, name, names, stepSelect, tables)

  @tailrec
  private def iterate(
      previous: DistCollection[WideRow],
      accumulated: DistCollection[WideRow],
      name: String,
      names: Vector[String],
      step: Select,
      tables: Map[String, DistCollection[WideRow]],
  ): DistCollection[WideRow] =
    val next = align(read(step, tables + (name -> previous)), names)
    if next.count() == 0 then accumulated
    else iterate(next, accumulated.union(next), name, names, step, tables)

  private def operation(item: WithItem[?]): SetOperationList =
    val select = item.getSelect
    if select == null then SqlConvert.unsupported(item)
    else
      val listed = select.getSetOperationList
      if listed != null then listed
      else
        select.getSelect match
          case set: SetOperationList => set
          case _ =>
            throw new IllegalArgumentException("a recursive with must be union all")

  private def read(
      select: Select,
      tables: Map[String, DistCollection[WideRow]],
  ): DistCollection[WideRow] =
    val plain = select match
      case body: PlainSelect => body
      case wrapped: ParenthesedSelect if wrapped.getPlainSelect != null => wrapped.getPlainSelect
      case other => SqlConvert.unsupported(other)
    SqlConvert.convert(plain, tables) match
      case SqlResult.Rows(rows) => rows
      case SqlResult.Value(_, _) => SqlConvert.unsupported(select)

  private def namesOf(item: WithItem[?], seed: DistCollection[WideRow]): Vector[String] =
    val listed = Option(item.getWithItemList)
      .map(_.asScala.toVector)
      .getOrElse(Vector.empty[net.sf.jsqlparser.statement.select.SelectItem[?]])
    val fields = schemaOf(seed)
    if listed.isEmpty then fields.map(_.name)
    else if listed.size != fields.size then
      throw new IllegalArgumentException("CTE columns disagree")
    else listed.map(entry => aliasName(entry, item))

  private def aliasName(
      entry: net.sf.jsqlparser.statement.select.SelectItem[?],
      node: WithItem[?],
  ): String =
    val alias = entry.getAlias
    val fromAlias = Option(alias).flatMap(value => Option(value.getName)).filter(_.nonEmpty)
    fromAlias.getOrElse {
      SqlConvert.unwrap(entry.getExpression) match
        case column: Column if column.getColumnName != null && column.getColumnName.nonEmpty =>
          column.getColumnName
        case _ => SqlConvert.unsupported(node)
    }

  private def align(
      rows: DistCollection[WideRow],
      names: Vector[String],
  ): DistCollection[WideRow] =
    val fields = schemaOf(rows)
    if fields.size != names.size then throw new IllegalArgumentException("CTE columns disagree")
    else if fields.zip(names).forall((field, name) => field.name.equalsIgnoreCase(name)) then rows
    else rows.projectColumns(names.zipWithIndex.map((name, ordinal) => (ordinal, name)).toVector)

  private def references(select: Select, name: String): Int = select match
    case plain: PlainSelect =>
      fromItem(plain.getFromItem, name) + joins(plain, name) + nested(plain, name)
    case wrapped: ParenthesedSelect =>
      val inner = if wrapped.getSelect != null then wrapped.getSelect else wrapped.getPlainSelect
      if inner == null then 0 else references(inner, name)
    case set: SetOperationList =>
      Option(set.getSelects).map(_.asScala.map(arm => references(arm, name)).sum).getOrElse(0)
    case _ => 0

  private def joins(plain: PlainSelect, name: String): Int =
    val listed = plain.getJoins
    if listed == null then 0
    else listed.asScala.map(join => fromItem(join.getRightItem, name)).sum

  private def fromItem(item: FromItem, name: String): Int = item match
    case null => 0
    case table: Table if table.getName != null && table.getName.equalsIgnoreCase(name) => 1
    case wrapped: ParenthesedSelect => references(wrapped, name)
    case _ => 0

  private def nested(plain: PlainSelect, name: String): Int =
    val where = Option(plain.getWhere).map(countSelects(_, name)).getOrElse(0)
    val selected = SqlConvert
      .itemsOf(plain)
      .map { item =>
        countSelects(SqlConvert.expressionOf(item), name)
      }
      .sum
    where + selected

  private def countSelects(expr: net.sf.jsqlparser.expression.Expression, name: String): Int =
    SqlConvert.unwrap(expr) match
      case select: ParenthesedSelect => references(select, name)
      case _ => 0

  private def nameOf(item: WithItem[?]): String =
    val raw =
      Option(item.getUnquotedAliasName).filter(_.nonEmpty).orElse(Option(item.getAliasName))
    raw.filter(_.nonEmpty).getOrElse(SqlConvert.unsupported(item))

  private def schemaOf(rows: DistCollection[WideRow]): Vector[ColumnField] =
    WideFields
      .known(rows.plan)
      .getOrElse(throw new IllegalArgumentException("the table has no wide schema"))
