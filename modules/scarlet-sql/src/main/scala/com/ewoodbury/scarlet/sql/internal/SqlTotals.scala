package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.Between
import net.sf.jsqlparser.statement.select.{ParenthesedSelect, PlainSelect}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*

/**
 * Answers a HAVING subquery from the groups it is compared with. In
 * {{{
 * SELECT k, sum(x) FROM t WHERE p GROUP BY k HAVING sum(x) > (SELECT sum(x) * 0.1 FROM t WHERE p)
 * }}}
 * the subquery reads the rows that the groups were made of, so its sum is the sum of theirs, and
 * the rows do not have to be read, filtered and joined once more.
 */
@SuppressWarnings(Array("org.wartremover.warts.ToString")) // The parser prints every expression.
private[sql] object SqlTotals:

  private val Groups = "scarlet_groups"

  /**
   * The groups of `plain`, which `frame` holds, with the column of the sum of each argument in
   * `sums`. When a HAVING subquery can be answered from them, they are made here, once, and the
   * answer is left where the subquery looks for it.
   */
  def reuse(
      plain: PlainSelect,
      frame: SqlConvert.Frame,
      sums: List[(Expression, Int)],
  ): Dataset[Row] =
    val (grouped, tables) = (frame.rows, frame.tables)
    val fields = SqlConvert.fieldsOf(grouped)
    // Adding floats in another order can give another sum.
    val exact = sums.map((argument, at) => argument.toString -> at).toMap.filter { (_, at) =>
      fields.lift(at).map(_.kind).exists {
        case ColumnKind.Int64 | ColumnKind.Decimal(_, _) => true
        case _ => false
      }
    }
    val asked =
      if exact.isEmpty || plain.getHaving == null then Nil
      else
        subqueries(plain.getHaving)
          .filter(select => SqlShared.shares(select, tables))
          .flatMap(select => overGroups(select.getPlainSelect, plain, exact).map((select, _)))
    if asked.isEmpty then grouped
    else
      val done = SqlShared.kept(grouped)
      val columns = exact.values.toVector.distinct
      val rows = done.projectColumns(columns.map(at => (at, nameOf(at))))
      asked.foreach { (select, item) =>
        SqlParse.load(s"SELECT $item AS total FROM $Groups") match
          case statement: PlainSelect =>
            val result = statement.synchronized {
              SqlConvert.convert(statement, Map(Groups -> rows), explainOnly = false)
            }
            SqlShared.answer(select, tables, result)
          case _ => ()
      }
      done

  private def nameOf(at: Int): String = s"total_$at"

  private def subqueries(expr: Expression): List[ParenthesedSelect] =
    SqlConvert.unwrap(expr) match
      case select: ParenthesedSelect if select.getPlainSelect != null => List(select)
      case binary: BinaryExpression =>
        subqueries(binary.getLeftExpression) ++ subqueries(binary.getRightExpression)
      case not: NotExpression => subqueries(not.getExpression)
      case between: Between =>
        subqueries(between.getLeftExpression) ++
          subqueries(between.getBetweenExpressionStart) ++
          subqueries(between.getBetweenExpressionEnd)
      case _ => Nil

  /** The one item of `inner` with each sum of rows written as a sum over the groups' own sums. */
  private def overGroups(
      inner: PlainSelect,
      outer: PlainSelect,
      sumAt: Map[String, Int],
  ): Option[String] =
    if !sameRows(inner, outer) then None
    else
      SqlConvert.itemsOf(inner) match
        case List(item) if item.getExpression != null =>
          for
            sums <- sumsIn(item.getExpression)
            if sums.nonEmpty
            placed = sums.map((call, argument) => (call, sumAt.get(argument)))
            if placed.forall(_._2.isDefined)
          yield placed.foldLeft(item.getExpression.toString) { case (text, (call, at)) =>
            at.fold(text)(ordinal => text.replace(call, s"sum(${nameOf(ordinal)})"))
          }
        case _ => None

  /** Whether `inner` is the FROM and WHERE of `outer` with other items, and nothing else. */
  private def sameRows(inner: PlainSelect, outer: PlainSelect): Boolean =
    val whole = new PlainSelect
    whole.setSelectItems(inner.getSelectItems)
    whole.setFromItem(outer.getFromItem)
    whole.setJoins(outer.getJoins)
    whole.setWhere(outer.getWhere)
    whole.toString == inner.toString

  /** Each `sum(argument)` and its argument, or None when anything else than numbers is there. */
  private def sumsIn(expr: Expression): Option[List[(String, String)]] =
    SqlConvert.unwrap(expr) match
      case call: Function if call.toString.equalsIgnoreCase(s"sum(${argumentOf(call)})") =>
        Some(List((call.toString, argumentOf(call))))
      case _: LongValue | _: DoubleValue => Some(Nil)
      case signed: SignedExpression => sumsIn(signed.getExpression)
      case binary: BinaryExpression =>
        for
          left <- sumsIn(binary.getLeftExpression)
          right <- sumsIn(binary.getRightExpression)
        yield left ++ right
      case _ => None

  private def argumentOf(call: Function): String =
    SqlConvert.arguments(call) match
      case List(argument) => argument.toString
      case _ => ""
