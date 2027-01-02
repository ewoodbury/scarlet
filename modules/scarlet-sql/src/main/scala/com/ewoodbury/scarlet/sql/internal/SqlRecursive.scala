package com.ewoodbury.scarlet.sql.internal

import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.sql.QueryResult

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
      tables: Map[String, Dataset[Row]],
  ): Dataset[Row] =
    val name = SqlCte.nameOf(item)
    val set = operation(item)
    SqlClauses.refuseSetTail(set)
    val selects = Option(set.getSelects).map(_.asScala.toVector).getOrElse(Vector.empty[Select])
    val ops =
      Option(set.getOperations).map(_.asScala.toVector).getOrElse(Vector.empty[SetOperation])
    val (seedSelect, stepSelect, op) = (selects, ops) match
      case (Vector(seed, step), Vector(onlyOp)) => (seed, step, onlyOp)
      case _ => throw ScarletFailure.unsupported("a recursive with must be union all")
    op match
      case union: UnionOp if union.isAll && !union.isDistinct => ()
      case _: UnionOp =>
        throw ScarletFailure.unsupported("a recursive with must be union all")
      case _ => SqlConvert.unsupported(set)
    if SqlCte.references(seedSelect, name) != 0 then
      throw ScarletFailure.user("a recursive seed must not reference its name")
    SqlCte.references(stepSelect, name) match
      case 1 => ()
      case 0 =>
        throw ScarletFailure.user("a recursive term must reference the name")
      case _ =>
        throw ScarletFailure.user("a recursive term must reference the name once")
    val produced = read(seedSelect, tables)
    val seed = align(produced, namesOf(item, produced))
    val seedFields = SqlConvert.fieldsOf(seed)
    val names = seedFields.map(_.name)
    val width = 8L * seedFields.size + 16L
    val seedRows = seed.count()
    checkBound(seedRows, width)
    iterate(seed, seed, seedRows, width, name, names, stepSelect, tables)

  /** Fails when the retained accumulation's estimate passes the query memory limit. */
  private def checkBound(rows: Long, width: Long): Unit =
    QueryOptions.current.memoryLimitBytes.foreach { limit =>
      val estimate = rows * width
      if estimate > limit then throw new MemoryLimitExceededException(limit, estimate)
    }

  @tailrec
  private def iterate(
      previous: Dataset[Row],
      accumulated: Dataset[Row],
      accumulatedRows: Long,
      width: Long,
      name: String,
      names: Vector[String],
      step: Select,
      tables: Map[String, Dataset[Row]],
  ): Dataset[Row] =
    val next = align(read(step, tables + (name -> previous)), names)
    val nextRows = next.count()
    if nextRows == 0 then accumulated
    else
      val total = accumulatedRows + nextRows
      checkBound(total, width)
      iterate(next, accumulated.union(next), total, width, name, names, step, tables)

  @tailrec
  private def unwrap(select: Select): Select =
    select match
      case wrapped: ParenthesedSelect if wrapped.getSelect != null => unwrap(wrapped.getSelect)
      case other => other

  /** True when the item's body, under any parentheses, is a set operation. */
  def isSetOperation(item: WithItem[?]): Boolean =
    val select = item.getSelect
    select != null && (unwrap(select) match
      case _: SetOperationList => true
      case _ => false)

  private def operation(item: WithItem[?]): SetOperationList =
    val select = item.getSelect
    if select == null then SqlConvert.unsupported(item)
    else
      unwrap(select) match
        case set: SetOperationList => set
        case _ =>
          throw ScarletFailure.unsupported("a recursive with must be union all")

  private def read(
      select: Select,
      tables: Map[String, Dataset[Row]],
  ): Dataset[Row] =
    val plain = unwrap(select) match
      case body: PlainSelect => body
      case other => SqlConvert.unsupported(other)
    SqlClauses.refuseArmTail(plain)
    SqlConvert.convert(plain, tables, explainOnly = SqlConvert.explaining.value) match
      case QueryResult.Rows(rows) => rows
      case QueryResult.Value(_, _) => SqlConvert.unsupported(select)

  private def namesOf(item: WithItem[?], seed: Dataset[Row]): Vector[String] =
    SqlCte.cteNames(item, SqlConvert.fieldsOf(seed))

  private def align(
      rows: Dataset[Row],
      names: Vector[String],
  ): Dataset[Row] =
    val fields = SqlConvert.fieldsOf(rows)
    if fields.size != names.size then throw ScarletFailure.user("CTE columns disagree")
    else if fields.zip(names).forall((field, name) => field.name.equalsIgnoreCase(name)) then rows
    else rows.projectColumns(names.zipWithIndex.map((name, ordinal) => (ordinal, name)))
