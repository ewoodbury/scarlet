package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.operators.arithmetic.{
  Addition,
  IntegerDivision,
  Multiplication,
  Subtraction,
}
import net.sf.jsqlparser.expression.operators.relational.ExpressionList
import net.sf.jsqlparser.expression.{Expression, Function, LongValue, SignedExpression}
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.{GroupByElement, PlainSelect, SelectItem}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * `GROUP BY GROUPING SETS (...)`, `ROLLUP(...)`, and `CUBE(...)`. When every measure is a count,
 * sum, min, max, or average of a plain column, [[RollupPass]] aggregates the input once at the
 * finest key list and merges those groups for the coarser sets. Anything else lowers to one
 * grouped query per set, combined with `UNION ALL`, so each set reads the table, or runs the join,
 * again. A key a set leaves out is NULL in that set's rows. Duplicate sets keep their duplicates,
 * as in DuckDB. Plain `GROUP BY` never reaches here. A top-level `GROUPING(...)` select item is
 * rewritten per set to a bound constant key holding that set's 0/1 (or bit-mask) value, so
 * `SqlGroup` sees a plain key.
 */
private[sql] object SqlGroupingSets:

  def special(grouped: GroupByElement): Boolean =
    setsOf(grouped).nonEmpty || grouped.isMysqlWithRollup || listOf(grouped).exists(isRollupOrCube)

  private def listOf(grouped: GroupByElement): List[Expression] =
    Option(grouped.getGroupByExpressionList).toList.flatMap { list =>
      list.asScala.toList.collect { case expression: Expression => expression }
    }

  private def setsOf(grouped: GroupByElement): List[List[Expression]] =
    Option(grouped.getGroupingSets).toList.flatMap { sets =>
      sets.asScala.toList.flatMap { set =>
        Option(set).map(_.asScala.toList.collect { case expression: Expression => expression })
      }
    }

  /** Every key that a set may hold, bound on the input. */
  def keys(
      plain: PlainSelect,
      grouped: GroupByElement,
      scoped: SqlConvert.Frame,
  ): (SqlConvert.Frame, List[Int], List[Expression]) =
    val exprs = dedupe(listOf(grouped).flatMap(expand) ++ setsOf(grouped).flatten, scoped)
    SqlConvert.keys(plain, new ExpressionList[Expression](exprs.asJava), scoped)

  def prepare(
      plain: PlainSelect,
      grouped: GroupByElement,
      scoped: SqlConvert.Frame,
  ): SqlConvert.Prepared =
    refuseTwinKeys(listOf(grouped).flatMap(expand) ++ setsOf(grouped).flatten, scoped)
    val (plainList, groupingSets) = (listOf(grouped), setsOf(grouped))
    val (keyed, ordinals, resolved) = keys(plain, grouped, scoped)
    def indexOf(source: Expression): Int =
      resolved.zipWithIndex
        .collectFirst {
          case (expr, index)
              if SqlConvert.selectsKey(
                source,
                ordinals.lift(index).getOrElse(-1),
                expr,
                scoped,
              ) =>
            index
        }
        .getOrElse(
          throw ScarletFailure.user("a grouping set key is not in the group by"),
        )
    val sets: List[List[Int]] =
      if groupingSets.nonEmpty then
        val base = plainList.filterNot(isRollupOrCube).map(indexOf)
        groupingSets.map(inner => dropDuplicates(base ++ inner.map(indexOf)))
      else if grouped.isMysqlWithRollup then prefixes(plainList.map(indexOf))
      else
        val factors = plainList.map {
          case function: Function if isRollup(function) =>
            prefixes(flattenArgs(function).map(indexOf))
          case function: Function if isCube(function) =>
            subsets(flattenArgs(function).map(indexOf))
          case expression => List(List(indexOf(expression)))
        }
        cross(factors)
    RollupPass.attempt(plain, scoped, keyed, ordinals, resolved, sets).getOrElse {
      combine(plain, scoped, keyed, ordinals, resolved, sets)
    }

  /**
   * One grouped query per set, unioned in set order. The fallback when [[RollupPass]] declines.
   */
  private def combine(
      plain: PlainSelect,
      scoped: SqlConvert.Frame,
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      resolved: List[Expression],
      sets: List[List[Int]],
  ): SqlConvert.Prepared =
    val groupings = groupingCalls(plain, resolved, ordinals, scoped)
    val prepareds = sets.map { set =>
      val omitted = resolved.indices.toSet.diff(set.toSet)
      val (callPlain, callKeyed, callOrdinals, callResolved) =
        rewriteGrouping(plain, keyed, ordinals, resolved, groupings, set)
      SqlGroup.prepare(callPlain, callOrdinals, callResolved, callKeyed, omitted, once = true)
    }
    prepareds.map {
      case SqlConvert.Prepared.Rows(rows, spec, _) => SqlRel.project(rows, spec)
      case SqlConvert.Prepared.Value(_) => SqlConvert.unsupported(plain)
    } match
      case Nil => SqlConvert.unsupported(plain)
      case first :: rest =>
        val fields = SqlConvert.fieldsOf(first)
        val combined = rest.foldLeft(first) { (left, right) =>
          if !Schema.same(SqlConvert.fieldsOf(right), fields) then
            throw ScarletFailure.user("grouping set columns disagree")
          left.union(right)
        }
        SqlConvert.Prepared.Rows(
          combined,
          SqlConvert.identitySpec(fields),
          SqlConvert.Origin.Grouped(scoped),
        )

  /**
   * An inner join keeps one column for its two equal keys, so a set could not leave out one of
   * them and keep the other.
   */
  private def refuseTwinKeys(keys: List[Expression], scoped: SqlConvert.Frame): Unit =
    val columns = keys.map(SqlConvert.unwrap).collect { case column: Column => column }
    val twins = columns.combinations(2).exists {
      case List(a, b) =>
        val tables = List(a, b).flatMap(column => Option(column.getTable)).map(SqlNames.table)
        val apart = !SqlNames.column(a).equalsIgnoreCase(SqlNames.column(b)) ||
          (tables match
            case List(x: String, y: String) => !x.equalsIgnoreCase(y)
            case _ => false)
        apart && SqlConvert.plainColumn(a, scoped) == SqlConvert.plainColumn(b, scoped)
      case _ => false
    }
    if twins then
      throw ScarletFailure.unsupported(
        "grouping sets over both keys of an inner join are not supported",
      )

  /** A top-level `GROUPING(...)` select item, with each argument resolved to a key index. */
  private final case class GroupingCall(at: Int, args: List[Int])

  /** `GROUPING` calls in the select list, in item order. Nested calls are left for `SqlGroup`. */
  private def groupingCalls(
      plain: PlainSelect,
      resolved: List[Expression],
      ordinals: List[Int],
      scoped: SqlConvert.Frame,
  ): List[GroupingCall] =
    SqlConvert.itemsOf(plain).zipWithIndex.flatMap { case (item, at) =>
      SqlConvert.unwrap(SqlConvert.expressionOf(item)) match
        case function: Function if isGrouping(function) =>
          val args = SqlConvert.arguments(function)
          if args.isEmpty || function.isDistinct || function.isUnique || args.size > 63 then
            SqlConvert.unsupported(function)
          List(
            GroupingCall(at, args.map(arg => groupingIndexOf(arg, resolved, ordinals, scoped))),
          )
        case _ => Nil
    }

  private def isGrouping(function: Function): Boolean =
    Option(function.getName).exists(_.equalsIgnoreCase("grouping"))

  private def groupingIndexOf(
      source: Expression,
      resolved: List[Expression],
      ordinals: List[Int],
      scoped: SqlConvert.Frame,
  ): Int =
    resolved.zipWithIndex
      .collectFirst {
        case (expr, index)
            if SqlConvert.selectsKey(source, ordinals.lift(index).getOrElse(-1), expr, scoped) =>
          index
      }
      .getOrElse(
        throw ScarletFailure.user("a grouping argument is not a group by key"),
      )

  /** The first argument is the highest bit; an omitted key contributes its bit. */
  private def groupingMask(call: GroupingCall, set: List[Int]): Long =
    call.args.zipWithIndex.foldLeft(0L) { case (mask, (index, at)) =>
      if set.contains(index) then mask else mask | (1L << (call.args.size - 1 - at))
    }

  /**
   * Bind one constant key per `GROUPING` call, holding that set's mask, and rewrite the call's
   * select item to the bound column. The bound key is always retained, never omitted.
   */
  private def rewriteGrouping(
      plain: PlainSelect,
      keyed: SqlConvert.Frame,
      ordinals: List[Int],
      resolved: List[Expression],
      calls: List[GroupingCall],
      set: List[Int],
  ): (PlainSelect, SqlConvert.Frame, List[Int], List[Expression]) =
    if calls.isEmpty then (plain, keyed, ordinals, resolved)
    else
      val (frame, pseudo) = calls.foldLeft((keyed, Vector.empty[(Int, String)])) {
        case ((current, acc), call) =>
          val (next, ordinal) =
            current.bind(ColumnExpr.Lit(SqlExpr.intLiteral(groupingMask(call, set))))
          val name = SqlConvert
            .schema(next)
            .lift(ordinal)
            .map(_.name)
            .getOrElse(
              throw ScarletFailure.user("a grouping constant did not append"),
            )
          (next, acc :+ (ordinal, name))
      }
      val names = pseudo.map(_._2)
      val rewritten = new PlainSelect()
      rewritten.setHaving(plain.getHaving)
      rewritten.setSelectItems(
        SqlConvert
          .itemsOf(plain)
          .zipWithIndex
          .map { case (item, at) =>
            calls.indexWhere(_.at == at) match
              case found if found >= 0 =>
                names
                  .lift(found)
                  .map(name => SelectItem.from(new Column(name), item.getAlias))
                  .getOrElse(item)
              case _ => item
          }
          .asJava,
      )
      (
        rewritten,
        frame,
        ordinals ++ pseudo.map(_._1),
        resolved ++ names.map(name => new Column(name)),
      )

  /** Each `ROLLUP` or `CUBE` argument, flattening a parenthesised group of arguments. */
  private def flattenArgs(function: Function): List[Expression] =
    SqlConvert.arguments(function).flatMap {
      case list: ExpressionList[?] =>
        list.asScala.toList.collect { case expression: Expression => expression }
      case expression => List(expression)
    }

  private def isRollup(function: Function): Boolean = named(function, "rollup")

  private def isCube(function: Function): Boolean = named(function, "cube")

  private def named(function: Function, name: String): Boolean =
    Option(function.getName).exists(_.equalsIgnoreCase(name)) && !function.isDistinct &&
      !function.isUnique

  private def isRollupOrCube(expression: Expression): Boolean = expression match
    case function: Function => isRollup(function) || isCube(function)
    case _ => false

  private def expand(expression: Expression): List[Expression] = expression match
    case function: Function if isRollup(function) || isCube(function) =>
      flattenArgs(function)
    case other => List(other)

  /** `ROLLUP(a, b, c)` keeps `(a, b, c)`, `(a, b)`, `(a)`, `()`. */
  private def prefixes(indices: List[Int]): List[List[Int]] =
    indices.indices.map(size => indices.take(size + 1)).toList ++ List(List.empty[Int])

  /** Every subset, full set first, by descending size. */
  private def subsets(indices: List[Int]): List[List[Int]] =
    (0 to indices.size).toList.reverse.flatMap { size =>
      indices.combinations(size).toList
    }

  private def cross(factors: List[List[List[Int]]]): List[List[Int]] =
    factors.foldLeft(List(List.empty[Int])) { (acc, factor) =>
      acc.flatMap(prefix => factor.map(prefix ++ _))
    }

  private def dropDuplicates(indices: List[Int]): List[Int] =
    indices
      .foldLeft(List.empty[Int]) { (acc, index) =>
        if acc.contains(index) then acc else index :: acc
      }
      .reverse

  private def dedupe(exprs: List[Expression], scoped: SqlConvert.Frame): List[Expression] =
    exprs
      .foldLeft(List.empty[Expression]) { (acc, expr) =>
        if acc.exists(kept => sameKey(kept, expr, scoped)) then acc else expr :: acc
      }
      .reverse

  private def sameKey(left: Expression, right: Expression, scoped: SqlConvert.Frame): Boolean =
    (SqlConvert.plainColumn(left, scoped), SqlConvert.plainColumn(right, scoped)) match
      case (Some(a), Some(b)) => a == b
      case _ =>
        (SqlConvert.unwrap(left), SqlConvert.unwrap(right)) match
          case (a: net.sf.jsqlparser.schema.Column, b: net.sf.jsqlparser.schema.Column) =>
            Option(SqlNames.column(a)).exists(
              _.equalsIgnoreCase(Option(SqlNames.column(b)).getOrElse("")),
            )
          case (a: LongValue, b: LongValue) => a.getValue == b.getValue
          case _ => left eq right

  /** A typed all-null column: a CASE whose condition is false, with one typed arm. */
  private[sql] def nullColumn(
      frame: SqlConvert.Frame,
      kind: ColumnKind,
  ): (SqlConvert.Frame, Int) =
    val zero = kind match
      case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
      case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
      case ColumnKind.Int32 => ColumnLiteral.Int32(0)
      case ColumnKind.Int64 => ColumnLiteral.Int64(0L)
      case ColumnKind.Float64 => ColumnLiteral.Float64(0.0)
      case ColumnKind.Float32 => ColumnLiteral.Float32(0f)
      case ColumnKind.Bool => ColumnLiteral.Bool(false)
      case ColumnKind.Decimal(precision, scale) => ColumnLiteral.Decimal(precision, scale, 0L)
      case ColumnKind.Date => ColumnLiteral.Date(0)
      case ColumnKind.Timestamp => ColumnLiteral.Timestamp(0L)
      case ColumnKind.Time => ColumnLiteral.Time(0L)
      case ColumnKind.Utf8 => ColumnLiteral.Utf8("")
      case ColumnKind.Binary => ColumnLiteral.Binary(BinaryBytes.empty)
      case ColumnKind.Uuid => ColumnLiteral.Uuid(0L, 0L)
    val (withCond, cond) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    val (withArm, arm) = withCond.bind(ColumnExpr.Lit(zero))
    withArm.bind(ColumnExpr.Case(cond, Some(arm), None))

  /**
   * Integer arithmetic on a plain-column key and an integer literal, recomputed after grouping.
   */
  private[sql] final case class DerivedKey(
      base: Int,
      op: String,
      literal: Long,
      baseFirst: Boolean,
  )

  /** Keys dropped from grouping because a retained plain-column key determines them. */
  private[sql] def derivedKeys(
      keyOrdinals: List[Int],
      keyExprs: List[Expression],
      frame: SqlConvert.Frame,
  ): Map[Int, DerivedKey] =
    def isIntKind(ordinal: Int): Boolean = SqlConvert.kindAt(frame, ordinal) match
      case ColumnKind.Int32 | ColumnKind.Int64 => true
      case _ => false
    val bases = keyExprs
      .zip(keyOrdinals)
      .zipWithIndex
      .flatMap { case ((expr, ordinal), index) =>
        SqlConvert
          .plainColumn(expr, frame)
          .filter(found => found == ordinal && isIntKind(found))
          .map(found => found -> index)
      }
      .toMap
    keyExprs
      .zip(keyOrdinals)
      .zipWithIndex
      .flatMap { case ((expr, ordinal), index) =>
        val shape = SqlConvert.unwrap(expr) match
          case add: Addition => Some(("add", add.getLeftExpression, add.getRightExpression))
          case sub: Subtraction => Some(("sub", sub.getLeftExpression, sub.getRightExpression))
          case mul: Multiplication => Some(("mul", mul.getLeftExpression, mul.getRightExpression))
          case div: IntegerDivision => Some(("div", div.getLeftExpression, div.getRightExpression))
          case _ => None
        shape.flatMap { case (op, left, right) =>
          val found =
            SqlConvert
              .plainColumn(left, frame)
              .flatMap(bases.get)
              .filter(_ != index)
              .map { base =>
                integerLiteral(right)
                  .map(literal => DerivedKey(base, op, literal, baseFirst = true))
              }
              .orElse(
                SqlConvert.plainColumn(right, frame).flatMap(bases.get).filter(_ != index).map {
                  base =>
                    integerLiteral(left)
                      .map(literal => DerivedKey(base, op, literal, baseFirst = false))
                },
              )
          found.flatten.filter(_ => isIntKind(ordinal)).map(derived => index -> derived)
        }
      }
      .toMap

  private def integerLiteral(expr: Expression): Option[Long] = SqlConvert.unwrap(expr) match
    case value: LongValue => Some(value.getValue)
    case signed: SignedExpression if signed.getSign == '-' =>
      signed.getExpression match
        case value: LongValue => Some(-value.getValue)
        case _ => None
    case _ => None
