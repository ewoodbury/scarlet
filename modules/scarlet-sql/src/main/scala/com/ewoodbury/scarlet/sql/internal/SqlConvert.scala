package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.{
  Addition,
  Division,
  IntegerDivision,
  Multiplication,
  Subtraction,
}
import net.sf.jsqlparser.expression.operators.relational.*
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.javaapi.sql.SqlFunctions
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * One SELECT: registered tables, a left-deep chain of int or long equi-joins in the written order.
 * A left outer join keeps an unmatched left row. A right or full join names the node. An exists
 * joins the distinct inner key. Not exists keeps the unmatched left row. A scalar subquery becomes
 * the value it returns. A min or max over a join reads that global group. A correlated sum, min,
 * max, or average joins that group and compares. IN of one subquery key joins the distinct key.
 * Uncorrelated NOT IN matches nothing when that key contains a null. A correlated null poisons
 * only the outer rows that join it. An equality-correlated scalar joins that key. Comparisons
 * combine with AND, OR, and NOT. Arithmetic, count, sum, min, max, avg, and an exact count of
 * distinct values. A string compares with JVM order. `LIKE` uses `%` and `_`, and it combines with
 * AND, OR, and NOT. `ILIKE` lowers both sides with [[TextRule]] and reuses that compare. ESCAPE
 * and a binary `LIKE` name the node. A searched case may test `LIKE` or `ILIKE`. `length` is the
 * UTF-16 length. `substring` and `substr` accept the FROM / FOR form, a comma form, and a missing
 * length that returns the rest of the string. Start is a 1-based literal at least 1. A start below
 * 1, a negative length, or `substring(s FOR n)` without FROM names the node. `upper`, `lower`, and
 * `trim` use [[TextRule]]; `ltrim` and `rtrim` are the one-sided forms. `concat` skips a null
 * argument; `||` is null if either side is null. `concat_ws` joins present strings with a
 * separator; a null separator is null, and when every value is null the result is empty.
 * `translate` maps one Unicode code point at a time; a repeated from character keeps the first
 * mapping, a shorter to list deletes, and an empty from leaves the string. `ascii` is the first
 * Unicode code point, or 0 if the string is empty. `chr` of an int32 code point is that character;
 * a bigint is refused, and a value outside 0..10FFFF or a UTF-16 surrogate names the code point.
 * `split_part` takes a 1-based int or long index; 0 or an out-of-range index is empty, a negative
 * index counts from the end, and an empty delimiter splits by Unicode code point. `left` and
 * `right` take a UTF-16 count from that end; a negative count drops that many units from the other
 * end. A group has any number of keys. An integer in GROUP BY is the 1-based select ordinal. A
 * column that is not in the frame and matches one select alias groups by that expression. A real
 * column keeps that name. Two select items with that alias are refused. Aggregates with no GROUP
 * BY are one global group. A key is an int, a long, a string, arithmetic on an int or a long, a
 * constant the select lists, one date literal, one searched case, or the host regexp_replace. A
 * case or that replace may be text. A measure may be one arithmetic expression, `length`, or the
 * host replace. `count` of a column counts non-null values. Ungrouped, that count is one long.
 * Grouped, it is a column, and `count(*)` still counts every row. `avg` divides the sum by the
 * present count as a float. An integer average sums each value as a float. A decimal sum stays
 * exact and the quotient is a float. That result is one row, not a long. An ungrouped decimal sum,
 * min, or max is one decimal cell, null when no value was present. An ungrouped decimal distinct
 * is one long count. A fractional literal times a sum stays decimal. Dividing a sum by a
 * fractional literal is a float. `sum / sum` stays float. `extract` of year, month, day, hour,
 * second, dow, doy, quarter, week, isodow, or isoyear reads an int32 day, an int64 epoch, a date,
 * or a timestamp. Hour, minute, and second also read a time. Minute of a date is 0. Year of a time
 * is refused. `date_trunc('minute',` an int64 epoch`)` is a compute. A date literal folds to a day
 * count, and a long compare uses midnight seconds. A month or year interval steps the first of a
 * month. A day interval subtracts. A searched or simple case has one or more WHEN arms and an
 * ELSE. The arms are one kind. IN is a filter of literals, one subquery key, or a pair of keys.
 * Inside OR, each IN literal is its own equality. HAVING filters the group output. Order is one or
 * two output columns, before the project, then a limit and an offset. A selected date_trunc orders
 * by that column. SELECT DISTINCT keeps the first copy of each projected row, then orders those
 * columns, then a limit. DISTINCT ON names the node. UNION ALL of compatible row selects
 * concatenates the arms and uses the first arm's names. UNION distinct of those arms keeps the
 * first copy of each tuple. INTERSECT keeps first-seen left tuples that appear on the right.
 * EXCEPT keeps first-seen left tuples that do not. INTERSECT ALL and EXCEPT ALL keep or subtract
 * copies by multiplicity. A non-recursive WITH binds each named select and later items may use
 * earlier ones. One recursive name is UNION ALL: the seed runs once and each step reads only the
 * previous step. `row_number`, `rank`, and `dense_rank` over PARTITION BY / ORDER BY append one
 * Int64 column. `rank` and `dense_rank` need an ORDER BY. `sum`, `count`, and `avg` over PARTITION
 * BY / ORDER BY append a running aggregate: the whole partition when there is no ORDER BY,
 * otherwise RANGE unbounded preceding to the current row, with peers included. A named window
 * expands `OVER w` from `WINDOW w AS (...)`. A RANGE frame of a literal offset or another window
 * function names the SQL construct. Anything else names its SQL construct. Joins live in SqlFrom,
 * filters in SqlPred, groups in SqlGroup, a group alias in SqlGroupAlias, and the tail in
 * SqlFinish.
 */
private[sql] object SqlConvert:

  /**
   * True while the enclosing statement is converted for explain. Nested selects (CTE bodies,
   * derived tables, subqueries) read it so their own WITH clauses bind without executing, since
   * those paths do not carry the flag themselves.
   */
  private[sql] val explaining: scala.util.DynamicVariable[Boolean] =
    scala.util.DynamicVariable(false)

  /** The engine's user functions for the statement currently being converted. */
  private[sql] val userFunctions: scala.util.DynamicVariable[Option[SqlFunctions]] =
    scala.util.DynamicVariable(None)

  /** The statement text currently being converted, so refusals can name a line and column. */
  private[sql] val source: scala.util.DynamicVariable[Option[String]] =
    scala.util.DynamicVariable(None)

  def run(statement: String, tables: Map[String, Dataset[Row]]): QueryResult =
    source.withValue(Some(statement)) {
      dispatch(SqlSubstring.parse(statement), tables, explainOnly = false, None)
    }

  /** Like [[run]], with one engine's set of user functions active during binding. */
  private[sql] def runWithFunctions(
      statement: String,
      tables: Map[String, Dataset[Row]],
      functions: SqlFunctions,
  ): QueryResult =
    source.withValue(Some(statement)) {
      dispatch(SqlSubstring.parse(statement), tables, explainOnly = false, Some(functions))
    }

  /** Converts a statement that was already parsed. Does not call the parser. */
  private[sql] def runParsed(
      parsed: net.sf.jsqlparser.statement.Statement,
      tables: Map[String, Dataset[Row]],
  ): QueryResult =
    dispatch(parsed, tables, explainOnly = false, None)

  /** Like [[runParsed]], with one engine's set of user functions active during binding. */
  private[sql] def runParsedWithFunctions(
      parsed: net.sf.jsqlparser.statement.Statement,
      tables: Map[String, Dataset[Row]],
      functions: SqlFunctions,
  ): QueryResult =
    dispatch(parsed, tables, explainOnly = false, Some(functions))

  private def dispatch(
      parsed: net.sf.jsqlparser.statement.Statement,
      tables: Map[String, Dataset[Row]],
      explainOnly: Boolean,
      functions: Option[SqlFunctions],
  ): QueryResult =
    parsed.synchronized {
      explaining.withValue(explainOnly) {
        userFunctions.withValue(functions) {
          SqlShared.cache.withValue(
            Option.when(!explainOnly)(new SqlShared.Cache(SqlMentions.of(parsed))),
          ) {
            parsed match
              case plain: PlainSelect => convert(plain, tables, explainOnly)
              case set: SetOperationList => SqlUnion(set, tables, explainOnly)
              case other => unsupported(other)
          }
        }
      }
    }

  /**
   * The rows `explain` describes for a statement: the same conversion with the scalar branches
   * deferred to the rows they would fold, so no action runs. A statement whose result is a scalar
   * describes the plan of the rows the aggregate reads.
   */
  private[sql] def explainable(
      statement: String,
      tables: Map[String, Dataset[Row]],
  ): Dataset[Row] =
    source.withValue(Some(statement))(explainParsed(SqlSubstring.parse(statement), tables))

  /** Like [[explainable]], with one engine's set of user functions active during binding. */
  private[sql] def explainableWithFunctions(
      statement: String,
      tables: Map[String, Dataset[Row]],
      functions: SqlFunctions,
  ): Dataset[Row] =
    source.withValue(Some(statement)) {
      explainParsedWithFunctions(SqlSubstring.parse(statement), tables, functions)
    }

  /** The rows `explain` describes for a statement that was already parsed. */
  private[sql] def explainParsed(
      parsed: net.sf.jsqlparser.statement.Statement,
      tables: Map[String, Dataset[Row]],
  ): Dataset[Row] =
    explainParsedInner(parsed, tables, None)

  /** Like [[explainParsed]], with one engine's set of user functions active during binding. */
  private[sql] def explainParsedWithFunctions(
      parsed: net.sf.jsqlparser.statement.Statement,
      tables: Map[String, Dataset[Row]],
      functions: SqlFunctions,
  ): Dataset[Row] =
    explainParsedInner(parsed, tables, Some(functions))

  private def explainParsedInner(
      parsed: net.sf.jsqlparser.statement.Statement,
      tables: Map[String, Dataset[Row]],
      functions: Option[SqlFunctions],
  ): Dataset[Row] =
    val result = dispatch(parsed, tables, explainOnly = true, functions)
    SqlBind(result) match
      case QueryResult.Rows(rows) => rows
      case QueryResult.Value(_, _) =>
        throw ScarletFailure.user("explain does not compute a scalar")

  private[sql] def convert(
      written: PlainSelect,
      tables: Map[String, Dataset[Row]],
      explainOnly: Boolean,
      asRows: Boolean = false,
  ): QueryResult =
    val bound = SqlWith.bind(written, tables, explainOnly)
    if written.getTop != null then unsupported(written.getTop)
    if written.getFromItem == null then unsupported(written)
    val (linked, known) = SqlNestedFrom.joined(written, bound)
    val read = SqlFrom.read(
      linked.getFromItem,
      linked.getJoins,
      known,
      linked.getWhere,
      SqlReads.of(linked),
    )
    val (where, ready, placed) = SqlNested.where(read.where, read.frame)
    val wide = where.fold(ready)(SqlPred.predicate(_, ready))
    // A subquery reads such columns, and a statement of its own must not show them.
    val extra = !(linked eq written)
    val (listed, opened) =
      SqlUnnest.select(linked, if extra then SqlNestedFrom.shown(wide) else wide)
    val (plain, filtered) = SqlNested.select(listed, opened, placed)
    val fields = schema(read.frame)
    val scoped = filtered.copy(
      windows = SqlWindow.windowsOf(plain),
      width = Some(if extra then fields.count(!SqlNestedFrom.hidden(_)) else fields.size),
    )
    val grouped = plain.getGroupBy
    val prepared =
      if grouped == null then
        if SqlGroupScope.oneGroup(plain) then
          SqlGroupScope
            .prepare(plain, scoped, Nil, Nil)(global(_, scoped))
            .getOrElse(global(plain, scoped))
        else
          if plain.getHaving != null then unsupported(plain.getHaving)
          // A table needs the row of an aggregate, not the number that a scalar result is.
          val one = asRows && itemsOf(plain).sizeIs == 1 &&
            itemsOf(plain).map(expressionOf).exists(SqlGroupScope.aggregate)
          if one then global(plain, scoped) else select(plain, scoped, explainOnly)
      else if SqlGroupingSets.special(grouped) then
        def sets(list: PlainSelect): Prepared = SqlGroupingSets.prepare(list, grouped, scoped)
        val (keyed, ordinals, exprs) = SqlGroupingSets.keys(plain, grouped, scoped)
        SqlGroupScope.prepare(plain, keyed, ordinals, exprs)(sets).getOrElse(sets(plain))
      else
        val (keyed, ordinals, exprs) = keys(plain, grouped.getGroupByExpressionList, scoped)
        if ordinals.isEmpty then throw ScarletFailure.user("a group needs a column")
        def group(list: PlainSelect): Prepared =
          SqlGroup.prepare(list, ordinals, exprs, keyed, once = true)
        SqlGroupScope.prepare(plain, keyed, ordinals, exprs)(group).getOrElse(group(plain))
    SqlFinish.finish(plain, groupNames(plain, prepared, scoped))

  private def select(
      plain: PlainSelect,
      frame: Frame,
      explainOnly: Boolean,
  ): Prepared =
    val items = itemsOf(plain)
    if items.isEmpty then unsupported(plain)
    else if bareStar(items) then Prepared.Rows(frame.rows, starSpec(frame), Origin.Input(frame))
    else
      columnCount(items) match
        case Some(expr) =>
          // Explain describes the rows the count reads; the fold is an action on them, not a node.
          if explainOnly then Prepared.Rows(frame.rows, starSpec(frame), Origin.Input(frame))
          else Prepared.Value(countPresent(expr, frame.copy(rows = SqlBind.prepare(frame.rows))))
        case None => aggregates(plain, items, frame, explainOnly)

  private def aggregates(
      plain: PlainSelect,
      items: List[SelectItem[?]],
      frame: Frame,
      explainOnly: Boolean,
  ): Prepared =
    val singleAggregate = items match
      case List(only) => aggregate(only)
      case _ => None
    singleAggregate match
      case Some(found) =>
        found match
          case Aggregate.Avg(_) | Aggregate.Spread(_, _, _) => global(plain, frame)
          case Aggregate.Pick(_, _, _) => global(plain, frame)
          case Aggregate.StringAgg(_, _, _) => global(plain, frame)
          case Aggregate.Quantile(_, _, _, _, _) => global(plain, frame)
          case Aggregate.Of(name, expr)
              if (name == "sum" || name == "min" || name == "max") && fractional(expr, frame) =>
            global(plain, frame)
          case Aggregate.Of(name, expr)
              if (name == "min" || name == "max") && nonNumericExtremum(expr, frame) =>
            global(plain, frame)
          case Aggregate.Distinct(expr) if fractional(expr, frame) => global(plain, frame)
          case kind =>
            // Explain describes the rows the scalar folds; the fold is an action on them.
            if explainOnly then Prepared.Rows(frame.rows, starSpec(frame), Origin.Input(frame))
            else
              scalar(kind, frame) match
                case value: QueryResult.Value => Prepared.Value(value)
                case QueryResult.Rows(_) => unsupported(plain)
      case None if items.forall(item => aggregate(item).isDefined) => global(plain, frame)
      case None if items.exists(item => aggregate(item).isDefined) =>
        throw ScarletFailure.user("several aggregates need a group")
      case None if items.size == 1 && items.headOption.exists { item =>
            SqlFormula.matches(expressionOf(item))
          } =>
        global(plain, frame)
      case None =>
        val (built, spec) = project(items, frame)
        Prepared.Rows(built.rows, spec, Origin.Input(built))

  /** One global group. `avg` is a float on that row. */
  private def global(plain: PlainSelect, frame: Frame): Prepared =
    SqlGroup.prepare(plain, Nil, Nil, frame)

  /** A decimal or a float has no place in the long that [[scalar]] returns. */
  private def fractional(expr: Expression, frame: Frame): Boolean =
    val (placed, ordinal) = SqlExpr.side(expr, frame)
    kindAt(placed, ordinal) match
      case ColumnKind.Decimal(_, _) | ColumnKind.Float64 | ColumnKind.Float32 => true
      case _ => false

  /** A single min/max of text or a temporal kind needs the global group, not the long fold. */
  private def nonNumericExtremum(expr: Expression, frame: Frame): Boolean =
    val (placed, ordinal) = SqlExpr.side(expr, frame)
    kindAt(placed, ordinal) match
      case ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time => true
      case _ => false

  private def bareStar(items: List[SelectItem[?]]): Boolean = items match
    case List(item) =>
      unwrap(expressionOf(item)) match
        case _: AllTableColumns => false
        case star: AllColumns => plainStar(star)
        case _ => false
    case _ => false

  private def plainStar(star: AllColumns): Boolean =
    val excepted = star.getExceptColumns
    val replaced = star.getReplaceExpressions
    (excepted == null || excepted.isEmpty) && (replaced == null || replaced.isEmpty)

  private def starSpec(frame: Frame): Vector[(Int, String)] =
    uniqueNames(identitySpec(frame.input))

  /**
   * A repeated generated output name takes the next free `name2`, `name3`, like a second avg. An
   * explicit alias keeps its written name even when repeated, as DuckDB does.
   */
  private[sql] def uniqueNames(
      spec: Vector[(Int, String)],
      explicit: Set[Int] = Set.empty,
  ): Vector[(Int, String)] =
    val names = spec.map(_._2).toSet
    spec.foldLeft(Vector.empty[(Int, String)]) { case (done, (ordinal, name)) =>
      val used = done.map(_._2).toSet
      val free =
        if !used.contains(name) || explicit.contains(ordinal) then name
        else Iterator.from(2).map(n => s"$name$n").filterNot(c => used(c) || names(c)).next()
      done :+ (ordinal, free)
    }

  private[sql] def identitySpec(fields: Vector[ColumnField]): Vector[(Int, String)] =
    fields.zipWithIndex.map((field, ordinal) => (ordinal, field.name))

  /** The identity projection of a frame's schema, in ordinal order. */
  private[sql] def outerSpec(frame: Frame): Vector[(Int, String)] =
    identitySpec(schema(frame))

  /** `count(column)` skips nulls. `count(*)` does not reach here. */
  private def columnCount(items: List[SelectItem[?]]): Option[Expression] = items match
    case List(item) =>
      unwrap(expressionOf(item)) match
        case function: Function if columnCountFunction(function) =>
          arguments(function) match
            case List(expr) => Some(expr)
            case _ => None
        case _ => None
    case _ => None

  private def columnCountFunction(function: Function): Boolean =
    val name = function.getName
    name != null && name.equalsIgnoreCase("count") && !function.isDistinct &&
    !function.isUnique && !countStar(function)

  private def countPresent(expr: Expression, frame: Frame): QueryResult.Value =
    val (placed, ordinal) = SqlExpr.side(expr, frame)
    val (flagged, absent) = placed.bind(ColumnExpr.IsNull(ordinal))
    val (marked, present) = flagged.bind(ColumnExpr.Not(absent))
    val filtered = marked.filter(present, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    QueryResult.Value(Some(filtered.rows.count()), filtered.rows)

  private def scalar(kind: Aggregate, incoming: Frame): QueryResult =
    val frame = incoming.copy(rows = SqlBind.prepare(incoming.rows))
    kind match
      case Aggregate.Avg(_) =>
        throw ScarletFailure.user("avg needs a group")
      case Aggregate.Spread(_, _, _) =>
        throw ScarletFailure.user("spread needs a group")
      case Aggregate.Pick(_, _, _) =>
        throw ScarletFailure.user("pick needs a group")
      case Aggregate.StringAgg(_, _, _) =>
        throw ScarletFailure.user("string_agg needs a group")
      case Aggregate.Quantile(_, _, _, _, _) =>
        throw ScarletFailure.user("quantile needs a group")
      case Aggregate.Count =>
        QueryResult.Value(Some(frame.rows.count()), frame.rows)
      case Aggregate.Present(expr) => countPresent(expr, frame)
      case Aggregate.Distinct(expr) =>
        val (placed, ordinal) = plainColumn(expr, frame) match
          case Some(found) => (frame, found)
          case None => SqlExpr.side(expr, frame)
        kindAt(placed, ordinal) match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
              ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
            QueryResult.Value(Some(placed.rows.countDistinctColumn(ordinal)), placed.rows)
          case other =>
            throw ScarletFailure.unsupported(s"distinct of $other is not supported")
      case Aggregate.Of(name, expr) =>
        val (placed, ordinal) = SqlExpr.side(expr, frame)
        val kindOf = kindAt(placed, ordinal)
        val (built, column, resultKind) = name match
          case "sum" => summed(placed, ordinal, kindOf)
          case "min" => (placed, ordinal, kindOf)
          case "max" => (placed, ordinal, kindOf)
          case other => throw ScarletFailure.unsupported(s"$other is not supported")
        val value = name match
          case "sum" => sumValue(built, column, resultKind)
          case "min" => extremum(built, column, resultKind, least = true)
          case "max" => extremum(built, column, resultKind, least = false)
          case other => throw ScarletFailure.unsupported(s"$other is not supported")
        QueryResult.Value(value, built.rows)

  private def summed(frame: Frame, ordinal: Int, kind: ColumnKind): (Frame, Int, ColumnKind) =
    kind match
      case ColumnKind.Int32 =>
        val (cast, column) = frame.bind(ColumnExpr.Cast(ordinal, ColumnKind.Int64))
        (cast, column, ColumnKind.Int64)
      case ColumnKind.Int64 => (frame, ordinal, kind)
      case other => throw ScarletFailure.unsupported(s"sum of $other is not supported")

  private def sumValue(frame: Frame, ordinal: Int, kind: ColumnKind): Option[Long] = kind match
    case ColumnKind.Int64 => groupedMeasure(frame, Measure.Sum(ordinal), "sum")
    case other => throw ScarletFailure.unsupported(s"sum of $other is not supported")

  private def extremum(
      frame: Frame,
      ordinal: Int,
      kind: ColumnKind,
      least: Boolean,
  ): Option[Long] =
    val stem = if least then "min" else "max"
    if temporalKind(kind) then throw ScarletFailure.unsupported(s"$stem of $kind is not supported")
    else
      kind match
        case ColumnKind.Int32 | ColumnKind.Int64 =>
          val measure = if least then Measure.Min(ordinal) else Measure.Max(ordinal)
          groupedMeasure(frame, measure, stem)
        case other => throw ScarletFailure.unsupported(s"$stem of $other is not supported")

  private[sql] def temporalKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time => true
    case _ => false

  private[sql] def decimalKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Decimal(_, _) => true
    case _ => false

  private[sql] def sortableKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Utf8 |
        ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time |
        ColumnKind.Binary | ColumnKind.Uuid | ColumnKind.Bool =>
      true
    case _ => false

  /**
   * One measure over the global group. `None` when the group saw no present value: an empty input,
   * or a column of only nulls. The sum and extremum kernels both wrap and skip nulls, so the group
   * result matches the single-column folds they replaced.
   */
  private def groupedMeasure(frame: Frame, measure: Measure, stem: String): Option[Long] =
    val grouped = SqlRel.group(frame.rows, Vector.empty[Int], Vector(measure))
    val fields = fieldsOf(grouped)
    val at = fields.indexWhere(field => field.name == stem)
    if at < 0 then throw ScarletFailure.user(s"a group did not emit $stem")
    grouped.collect().toList match
      case List(row) =>
        row.cells.lift(at) match
          case Some(Cell.Int32(value)) => Some(value.toLong)
          case Some(Cell.Int64(value)) => Some(value)
          case _ => None
      case _ => None

  private[sql] def project(
      items: List[SelectItem[?]],
      frame: Frame,
  ): (Frame, Vector[(Int, String)]) =
    // A plain star expands in place over the input schema, before any computed column is
    // appended, so `select id + 1 as next, * from t` keeps the written order.
    val input = frame.input.zipWithIndex
    val start = (frame.copy(windowed = true), Vector.empty[(Int, String)], Set.empty[Int])
    val (built, spec, explicit) = items.foldLeft(start) { case ((current, spec, explicit), item) =>
      unwrap(expressionOf(item)) match
        case star: AllColumns if !star.isInstanceOf[AllTableColumns] && plainStar(star) =>
          val expanded = input.foldLeft((current, spec, explicit)) {
            case ((builtFrame, done, explicit), (field, ordinal)) =>
              val (ready, at) =
                if done.exists(_._1 == ordinal) then copied(builtFrame, ordinal)
                else (builtFrame, ordinal)
              (ready, done :+ (at, field.name), explicit)
          }
          expanded
        case bare =>
          val (next, ordinal) = bare match
            // Of no kind yet, so an int as in DuckDB. A union gives it the kind of its other side.
            case _: NullValue => SqlGroupingSets.nullColumn(current, ColumnKind.Int32)
            case _ => SqlExpr.side(expressionOf(item), current)
          val name = outputName(item, next, ordinal)
          val (ready, at) =
            if spec.exists(_._1 == ordinal) then copied(next, ordinal) else (next, ordinal)
          val nextExplicit = if SqlGroup.aliasOf(item).isDefined then explicit + at else explicit
          (ready, spec :+ (at, name), nextExplicit)
    }
    (built, uniqueNames(spec, explicit))

  private[sql] def aggregate(item: SelectItem[?]): Option[Aggregate] =
    unwrap(expressionOf(item)) match
      case _: MySQLGroupConcat =>
        throw ScarletFailure.unsupported("group_concat is not supported")
      case analytic: AnalyticExpression if SqlQuantile.nameOf(analytic).isDefined =>
        val call = SqlQuantile.of(analytic).getOrElse(unsupported(analytic))
        Some(
          Aggregate.Quantile(
            call.name,
            call.value,
            call.probability,
            call.discrete,
            call.descending,
          ),
        )
      case function: Function if SqlExpr.scalar(function) => None
      case function: Function =>
        if function.isDistinct then Some(distinctAggregate(function))
        else if function.isUnique then unsupported(function)
        else Some(plainAggregate(function))
      case _ => None

  private def distinctAggregate(function: Function): Aggregate =
    val name = function.getName
    if name != null && Set("string_agg", "listagg").contains(name.toLowerCase(Locale.ROOT)) then
      throw ScarletFailure.unsupported(s"${name.toLowerCase(Locale.ROOT)} is not supported")
    else if name == null then unsupported(function)
    else if name.equalsIgnoreCase("count") then
      if countStar(function) then unsupported(function)
      else
        arguments(function) match
          case List(only) => Aggregate.Distinct(only)
          case _ => unsupported(function)
    else unsupported(function)

  private[sql] def spreadOf(name: String): Option[(Boolean, Boolean)] =
    val lower = name.toLowerCase(Locale.ROOT)
    lower match
      case "stddev" | "stddev_samp" => Some((true, true))
      case "stddev_pop" => Some((false, true))
      case "variance" | "var_samp" => Some((true, false))
      case "var_pop" => Some((false, false))
      case _ => None

  private[sql] def spreadLabel(sample: Boolean, root: Boolean): String =
    if root then (if sample then "stddev_samp" else "stddev_pop")
    else (if sample then "var_samp"
          else "var_pop")

  private def plainAggregate(function: Function): Aggregate =
    val name = function.getName
    if name == null then unsupported(function)
    else if pickName(name).isDefined then
      if function.getOrderByElements != null && !function.getOrderByElements.isEmpty then
        throw ScarletFailure.unsupported(
          s"${name.toLowerCase(Locale.ROOT)}(order by) is not supported",
        )
      arguments(function) match
        case List(only) => Aggregate.Pick(pickName(name).getOrElse(name), only, None)
        case _ => unsupported(function)
    else if name.equalsIgnoreCase("__scarlet_filtered_first") then
      arguments(function) match
        case List(only, condition) => Aggregate.Pick("first", only, Some(condition))
        case _ => unsupported(function)
    else if name.equalsIgnoreCase("__scarlet_filtered_last") then
      arguments(function) match
        case List(only, condition) => Aggregate.Pick("last", only, Some(condition))
        case _ => unsupported(function)
    else if SqlQuantile.nameOf(function).isDefined then
      val call = SqlQuantile.of(function).getOrElse(unsupported(function))
      Aggregate.Quantile(call.name, call.value, call.probability, call.discrete, call.descending)
    else if name.equalsIgnoreCase("count") && countStar(function) then Aggregate.Count
    else if name.equalsIgnoreCase("count") then
      arguments(function) match
        case List(only) => Aggregate.Present(only)
        case _ => unsupported(function)
    else if name.equalsIgnoreCase("avg") then
      arguments(function) match
        case List(only) => Aggregate.Avg(only)
        case _ => unsupported(function)
    else if spreadOf(name).isDefined then
      arguments(function) match
        case List(only) =>
          val (sample, root) = spreadOf(name).getOrElse((true, true))
          Aggregate.Spread(only, sample, root)
        case _ => unsupported(function)
    else if Set("sum", "min", "max").contains(name.toLowerCase(Locale.ROOT)) then
      arguments(function) match
        case List(only) => Aggregate.Of(name.toLowerCase(Locale.ROOT), only)
        case _ => unsupported(function)
    else if Set("string_agg", "listagg").contains(name.toLowerCase(Locale.ROOT)) then
      val spec = stringAggSpec(function)
      Aggregate.StringAgg(spec.value, spec.separator, spec.orders)
    else unsupported(function)

  private[sql] def pickName(name: String): Option[String] =
    val lower = name.toLowerCase(Locale.ROOT)
    lower match
      case "any_value" | "first" | "last" => Some(lower)
      case _ => None

  private[sql] def pickKind(name: String): Option[PickKind] =
    name.toLowerCase(Locale.ROOT) match
      case "any_value" => Some(PickKind.AnyValue)
      case "first" => Some(PickKind.First)
      case "last" => Some(PickKind.Last)
      case _ => None

  private[sql] def pickLabel(kind: PickKind): String = kind match
    case PickKind.AnyValue => "any_value"
    case PickKind.First => "first"
    case PickKind.Last => "last"

  private[sql] final case class StringAggSpec(
      value: Expression,
      separator: Option[String],
      orders: Vector[(Expression, Boolean, Boolean)],
  )

  private[sql] def stringAggSpec(function: Function): StringAggSpec =
    val lower = Option(function.getName).getOrElse("string_agg").toLowerCase(Locale.ROOT)
    val (value, separator) = arguments(function) match
      case List(only) => (only, Some(","))
      case List(only, sep) => (only, stringAggSeparator(sep, lower))
      case _ => unsupported(function)
    val orders = Option(function.getOrderByElements).toVector
      .flatMap(_.asScala)
      .map { element =>
        val expr = Option(element.getExpression).getOrElse(unsupported(function))
        val descending = !element.isAsc
        val nullsFirst =
          element.getNullOrdering ==
            net.sf.jsqlparser.statement.select.OrderByElement.NullOrdering.NULLS_FIRST
        (expr, descending, nullsFirst)
      }
    StringAggSpec(value, separator, orders)

  private def stringAggSeparator(expr: Expression, lower: String): Option[String] =
    SqlConvert.unwrap(expr) match
      case value: StringValue => Some(value.getValue.replace("''", "'"))
      case _: NullValue => None
      case _ => throw ScarletFailure.unsupported(s"$lower separator is not supported")

  private[sql] enum Aggregate:
    case Count
    case Present(expr: Expression)
    case Of(name: String, expr: Expression)
    case Distinct(expr: Expression)
    case Avg(expr: Expression)
    case Spread(expr: Expression, sample: Boolean, root: Boolean)
    case Pick(name: String, expr: Expression, filter: Option[Expression])
    case StringAgg(
        expr: Expression,
        separator: Option[String],
        orders: Vector[(Expression, Boolean, Boolean)],
    )
    case Quantile(
        name: String,
        expr: Expression,
        probability: Double,
        discrete: Boolean,
        descending: Boolean,
    )

  private[sql] def countStar(function: Function): Boolean =
    val args = arguments(function)
    function.isAllColumns || args.isEmpty || args.forall {
      case _: AllColumns => true
      case _ => false
    }

  private[sql] def arguments(function: Function): List[Expression] =
    val parameters = function.getParameters
    if parameters == null then Nil
    else parameters.asScala.toList.collect { case expression: Expression => expression }

  private[sql] def keys(
      plain: PlainSelect,
      list: net.sf.jsqlparser.expression.operators.relational.ExpressionList[?],
      frame: Frame,
  ): (Frame, List[Int], List[Expression]) =
    if list == null then (frame, Nil, Nil)
    else
      val (bound, reversedOrdinals, reversedExprs) =
        list.asScala.toList.foldLeft((frame, List.empty[Int], List.empty[Expression])) {
          case ((current, ordinals, exprs), item) =>
            Option(item) match
              case Some(expression: Expression) =>
                val resolved = groupKey(expression, plain, current)
                val (next, ordinal) = keyOrdinal(resolved, current)
                (next, ordinal :: ordinals, resolved :: exprs)
              case _ =>
                throw ScarletFailure.user("group key list contains a null entry")
        }
      (bound, reversedOrdinals.reverse, reversedExprs.reverse)

  /** An integer literal is the 1-based select item. A missing column may be one select alias. */
  private def groupKey(expr: Expression, plain: PlainSelect, frame: Frame): Expression =
    ordinalLiteral(unwrap(expr)) match
      case Some(number) =>
        val items = itemsOf(plain)
        val item =
          if number < 1 || number > items.length.toLong then None
          else items.lift((number - 1).toInt)
        expressionOf(
          item.getOrElse(
            throw ScarletFailure.user(
              s"group ordinal $number is outside the select list",
            ),
          ),
        )
      case None => SqlGroupAlias.resolve(expr, plain, frame)

  private def ordinalLiteral(expr: Expression): Option[Long] = expr match
    case value: LongValue => Some(value.getValue)
    case signed: SignedExpression if signed.getSign == '-' =>
      signed.getExpression match
        case value: LongValue => Some(-value.getValue)
        case _ => None
    case _ => None

  /** A column key stays put. A date literal is one compute. Arithmetic appends, then groups. */
  private def keyOrdinal(expression: Expression, frame: Frame): (Frame, Int) =
    plainColumn(expression, frame) match
      case Some(ordinal) => checkKeyKind(frame, ordinal)
      case None =>
        val bare = unwrap(expression)
        val (bound, ordinal) = bare match
          case _: JdbcParameter =>
            throw ScarletFailure.unsupported("a sql parameter is not supported in GROUP BY")
          case extract: ExtractExpression => SqlExpr.extractOf(extract, frame)
          case function: Function if SqlExpr.dateTrunc(function) =>
            SqlExpr.truncMinute(function, frame)
          case searched: CaseExpression => SqlCase.bind(searched, frame)
          case cast: CastExpression => SqlCast.bind(cast, frame)
          case _: ArrayExpression | _: RowGetExpression => SqlExpr.side(bare, frame)
          case function: Function if SqlExpr.scalar(function) =>
            SqlExpr.side(function, frame)
          case add: Addition =>
            SqlDate
              .bindLiteral(add, frame)
              .orElse(SqlInterval.bind(add, frame))
              .getOrElse(arithmeticKey(add, frame))
          case sub: Subtraction =>
            SqlDate
              .bindLiteral(sub, frame)
              .orElse(SqlInterval.bind(sub, frame))
              .getOrElse(arithmeticKey(sub, frame))
          case _ =>
            if SqlDate.binds(bare) || constantKey(bare) then keyLeaf(bare, frame)
            else if !referencesColumn(bare) then unsupported(bare)
            else arithmeticKey(bare, frame)
        checkKeyKind(bound, ordinal)

  private def checkKeyKind(frame: Frame, ordinal: Int): (Frame, Int) =
    kindAt(frame, ordinal) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
          ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
          ColumnKind.Uuid | ColumnKind.Bool =>
        (frame, ordinal)
      case other => throw ScarletFailure.unsupported(s"group key $other is not supported")

  private def arithmeticKey(expr: Expression, frame: Frame): (Frame, Int) = expr match
    case add: Addition => binaryKey(add, frame, ColumnExpr.Add.apply)
    case sub: Subtraction => binaryKey(sub, frame, ColumnExpr.Sub.apply)
    case mul: Multiplication => binaryKey(mul, frame, ColumnExpr.Mul.apply)
    case div: IntegerDivision => binaryKey(div, frame, ColumnExpr.Div.apply)
    case _: Division =>
      throw ScarletFailure.unsupported(
        "a group key with / is a float, which is not supported. Use // to divide whole numbers",
      )
    case other => unsupported(other)

  private def binaryKey(
      expr: BinaryExpression,
      frame: Frame,
      op: (Int, Int) => ColumnExpr,
  ): (Frame, Int) =
    SqlExpr.bindBinary(expr, frame, op, keyLeaf)

  private def keyLeaf(expr: Expression, frame: Frame): (Frame, Int) = unwrap(expr) match
    case _: JdbcParameter =>
      throw ScarletFailure.unsupported("a sql parameter is not supported in a GROUP BY key")
    case column: Column =>
      val ordinal = columnOrdinal(frame, column)
      kindAt(frame, ordinal) match
        case ColumnKind.Int32 | ColumnKind.Int64 => (frame, ordinal)
        case other => throw ScarletFailure.unsupported(s"group key $other is not supported")
    case value: LongValue => frame.bind(ColumnExpr.Lit(SqlExpr.intLiteral(value.getValue)))
    case value: SignedExpression if value.getSign == '-' =>
      value.getExpression match
        case inner: LongValue => frame.bind(ColumnExpr.Lit(SqlExpr.intLiteral(-inner.getValue)))
        case other => unsupported(other)
    case value: StringValue => SqlExpr.side(value, frame)
    case other => SqlDate.bindLiteral(other, frame).getOrElse(arithmeticKey(other, frame))

  private def constantKey(expr: Expression): Boolean = unwrap(expr) match
    case _: LongValue => true
    case signed: SignedExpression if signed.getSign == '-' =>
      signed.getExpression match
        case _: LongValue => true
        case _ => false
    case _ => false

  private def referencesColumn(expr: Expression): Boolean = unwrap(expr) match
    case _: Column => true
    case binary: BinaryExpression =>
      referencesColumn(binary.getLeftExpression) || referencesColumn(binary.getRightExpression)
    case _ => false

  private[sql] def selectsKey(
      expr: Expression,
      ordinal: Int,
      keyExpr: Expression,
      frame: Frame,
  ): Boolean =
    plainColumn(expr, frame) match
      case Some(found) => found == ordinal
      case None => sameExpression(expr, keyExpr, frame)

  private[sql] def sameExpression(left: Expression, right: Expression, frame: Frame): Boolean =
    val leftBare = unwrap(left)
    val rightBare = unwrap(right)
    if leftBare.equals(rightBare) then true
    else
      (leftBare, rightBare) match
        case (leftColumn: Column, rightColumn: Column) =>
          sameColumn(leftColumn, rightColumn, frame)
        case (leftValue: LongValue, rightValue: LongValue) =>
          leftValue.getValue == rightValue.getValue
        case (leftSigned: SignedExpression, rightSigned: SignedExpression) =>
          leftSigned.getSign == rightSigned.getSign && sameExpression(
            leftSigned.getExpression,
            rightSigned.getExpression,
            frame,
          )
        case (leftBinary: BinaryExpression, rightBinary: BinaryExpression)
            if arithmetic(leftBinary) && leftBinary.getClass == rightBinary.getClass =>
          sameBinary(leftBinary, rightBinary, frame)
        case (_: ArrayExpression, _: ArrayExpression) |
            (_: RowGetExpression, _: RowGetExpression) =>
          String.valueOf(leftBare) == String.valueOf(rightBare)
        case (leftText: StringValue, rightText: StringValue) =>
          val leftValue = leftText.getValue
          val rightValue = rightText.getValue
          leftValue != null && rightValue != null && leftValue.equals(rightValue)
        case (leftCast: CastExpression, rightCast: CastExpression)
            if (leftCast.isDate && rightCast.isDate) ||
              (leftCast.isTimeStamp && rightCast.isTimeStamp) ||
              (leftCast.isTime && rightCast.isTime) =>
          val leftInner = leftCast.getLeftExpression
          val rightInner = rightCast.getLeftExpression
          leftInner != null && rightInner != null && sameExpression(leftInner, rightInner, frame)
        case (leftInterval: IntervalExpression, rightInterval: IntervalExpression) =>
          val leftType = leftInterval.getIntervalType
          val rightType = rightInterval.getIntervalType
          val leftParameter = leftInterval.getParameter
          val rightParameter = rightInterval.getParameter
          leftType != null && rightType != null && leftType.equalsIgnoreCase(rightType) &&
          leftParameter != null && rightParameter != null && leftParameter.equals(rightParameter)
        case (leftExtract: ExtractExpression, rightExtract: ExtractExpression) =>
          val leftName = leftExtract.getName
          val rightName = rightExtract.getName
          val leftInner = leftExtract.getExpression
          val rightInner = rightExtract.getExpression
          leftName != null && rightName != null && leftName.equalsIgnoreCase(rightName) &&
          leftInner != null && rightInner != null && sameExpression(leftInner, rightInner, frame)
        case (leftFunction: Function, rightFunction: Function)
            if SqlExpr.dateTrunc(leftFunction) && SqlExpr.dateTrunc(rightFunction) =>
          sameTrunc(leftFunction, rightFunction, frame)
        case (leftFunction: Function, rightFunction: Function) =>
          sameCall(leftFunction, rightFunction, frame)
        case _ => false

  /** One name on both sides of a join is two columns, so the ordinals have to agree as well. */
  private def sameColumn(left: Column, right: Column, frame: Frame): Boolean =
    val leftName = SqlNames.column(left)
    val rightName = SqlNames.column(right)
    leftName != null && rightName != null && leftName.equalsIgnoreCase(rightName) &&
    (frame.scopes.isEmpty || SqlFrom.owned(frame, left) == SqlFrom.owned(frame, right))

  private def sameCall(left: Function, right: Function, frame: Frame): Boolean =
    val leftName = left.getName
    val rightName = right.getName
    leftName != null && rightName != null && leftName.equalsIgnoreCase(rightName) &&
    left.isDistinct == right.isDistinct && left.isUnique == right.isUnique &&
    sameArgs(arguments(left), arguments(right), frame)

  private def sameArgs(
      left: List[Expression],
      right: List[Expression],
      frame: Frame,
  ): Boolean =
    left.length == right.length && left.zip(right).forall((l, r) => sameExpression(l, r, frame))

  private def sameTrunc(left: Function, right: Function, frame: Frame): Boolean =
    val leftArgs = arguments(left)
    val rightArgs = arguments(right)
    if leftArgs.length != 2 || rightArgs.length != 2 then false
    else
      val units = (leftArgs.headOption, rightArgs.headOption) match
        case (Some(leftText: StringValue), Some(rightText: StringValue)) =>
          val leftUnit = leftText.getValue
          val rightUnit = rightText.getValue
          leftUnit != null && rightUnit != null && leftUnit.equalsIgnoreCase(rightUnit)
        case _ => false
      val columns = (leftArgs.lift(1), rightArgs.lift(1)) match
        case (Some(leftColumn), Some(rightColumn)) =>
          sameExpression(leftColumn, rightColumn, frame)
        case _ => false
      units && columns

  /** Only `+`, `-`, `*`, and `/` compare structurally; other binary operators do not. */
  private def arithmetic(expr: BinaryExpression): Boolean = expr match
    case _: Addition | _: Subtraction | _: Multiplication | _: Division | _: IntegerDivision =>
      true
    case _ => false

  private def sameBinary(left: BinaryExpression, right: BinaryExpression, frame: Frame): Boolean =
    sameExpression(left.getLeftExpression, right.getLeftExpression, frame) &&
      sameExpression(left.getRightExpression, right.getRightExpression, frame)

  private[sql] def plainColumn(expr: Expression, frame: Frame): Option[Int] = unwrap(expr) match
    case column: Column => Some(columnOrdinal(frame, column))
    case _ => None

  private[sql] def unwrap(expr: Expression): Expression = expr match
    case wrapped: ParenthesedExpressionList[?] if wrapped.size == 1 =>
      Option(wrapped.get(0)) match
        case Some(inner: Expression) => unwrap(inner)
        case _ => expr
    case _ => SqlRegroup(expr)

  private[sql] def itemsOf(plain: PlainSelect): List[SelectItem[?]] =
    val items = plain.getSelectItems
    if items == null then Nil else items.asScala.toList

  private[sql] def expressionOf(item: SelectItem[?]): Expression =
    val expression = item.getExpression
    if expression == null then unsupported(item) else expression

  /** Ordinal of a select item that is the same expression, before the project. */
  private[sql] def selectOrdinal(
      expr: Expression,
      items: List[SelectItem[?]],
      spec: Vector[(Int, String)],
      frame: Frame,
  ): Option[Int] =
    items.zip(spec).collectFirst {
      case (item, (ordinal, _)) if sameExpression(expressionOf(item), expr, frame) => ordinal
    }

  /** The same column again, as a case, because a project may list a column only once. */
  private def copied(frame: Frame, ordinal: Int): (Frame, Int) =
    val (flagged, absent) = frame.bind(ColumnExpr.IsNull(ordinal))
    flagged.bind(ColumnExpr.Case(absent, None, Some(ordinal)))

  private def outputName(item: SelectItem[?], frame: Frame, ordinal: Int): String =
    val alias = item.getAlias
    if alias == null then writtenName(expressionOf(item), kindName(frame, ordinal), frame)
    else
      val label = SqlNames.alias(alias)
      if label != null && label.nonEmpty then label
      else writtenName(expressionOf(item), kindName(frame, ordinal), frame)

  /**
   * An inner join keeps one of its two equal keys. A select of the other key reads that one, and
   * still has the name of the column it asked for.
   */
  private def writtenName(expr: Expression, stored: String, frame: Frame): String =
    unwrap(expr) match
      case column: Column if !stored.equalsIgnoreCase(SqlNames.column(column)) =>
        frame.groups
          .fold(frame)(_.input)
          .keptKeys
          .collectFirst {
            case (_, name, _) if name.equalsIgnoreCase(SqlNames.column(column)) => name
          }
          .getOrElse(stored)
      case _ => stored

  /** [[writtenName]] for the output of a group. */
  private def groupNames(plain: PlainSelect, prepared: Prepared, frame: Frame): Prepared =
    val items = itemsOf(plain)
    prepared match
      case Prepared.Rows(rows, spec, origin: Origin.Grouped) if items.sizeIs == spec.size =>
        val named = items.zip(spec).map { case (item, (ordinal, name)) =>
          val alias = SqlGroup.aliasOf(item)
          (ordinal, alias.getOrElse(writtenName(expressionOf(item), name, frame)), alias.isDefined)
        }
        if named.map((_, name, _) => name) == spec.map(_._2).toList then prepared
        else
          val explicit = named.collect { case (ordinal, _, true) => ordinal }.toSet
          Prepared.Rows(
            rows,
            uniqueNames(named.map((ordinal, name, _) => (ordinal, name)).toVector, explicit),
            origin,
          )
      case _ => prepared

  private def kindName(frame: Frame, ordinal: Int): String =
    schema(frame).lift(ordinal).map(_.name).getOrElse(s"e${frame.next}")

  private[sql] def columnOrdinal(frame: Frame, column: Column): Int =
    frame.groups match
      case None => aliasOrdinal(frame, column).getOrElse(inputOrdinal(frame, column))
      case Some(groups) =>
        aliasOrdinal(frame, column)
          .orElse(groups.key(inputOrdinal(groups.input, column)))
          .getOrElse(
            throw ScarletFailure.user(
              s"column $column must be in the GROUP BY or inside an aggregate",
            ),
          )

  private def aliasOrdinal(frame: Frame, column: Column): Option[Int] =
    if column.getTable != null then None
    else
      Option(column.getColumnName).flatMap { name =>
        frame.aliases.get(name.toLowerCase(Locale.ROOT))
      }

  private def inputOrdinal(frame: Frame, column: Column): Int =
    val found = placeOf(frame, column)
    schema(frame).lift(found).foreach(field => UnsupportedColumn.check(field.kind))
    found

  private def placeOf(frame: Frame, column: Column): Int =
    val name = SqlNames.column(column)
    if name == null then unsupported(column)
    if SqlNested.marked(column) then SqlNested.refuse(column)
    SqlFrom.requireTable(frame, column)
    if frame.scopes.nonEmpty then
      SqlFrom
        .owned(frame, column)
        .getOrElse(
          throw ScarletFailure.user(s"column $name is not in the table"),
        )
    else
      val found = schema(frame).indexWhere(field => field.name.equalsIgnoreCase(name))
      if found >= 0 then found
      else
        SqlFrom
          .keptHit(frame, column, name)
          .getOrElse(
            throw ScarletFailure.user(s"column $name is not in the table"),
          )

  private[sql] def kindAt(frame: Frame, ordinal: Int): ColumnKind =
    schema(frame)
      .lift(ordinal)
      .map(_.kind)
      .getOrElse(
        throw ScarletFailure.user(s"column $ordinal is not in the table"),
      )

  private[sql] def fieldsOf(rows: Dataset[Row]): Vector[ColumnField] =
    WideFields
      .known(rows.plan)
      .getOrElse(
        throw ScarletFailure.user("the table has no wide schema"),
      )

  private[sql] def frameOf(rows: Dataset[Row], fields: Vector[ColumnField]): Frame =
    Frame(rows, freeName(fields), Set.empty, Map.empty)

  /** The number for the next computed column: past every `eN` that the rows already have. */
  private[sql] def freeName(fields: Vector[ColumnField]): Int =
    fields
      .flatMap(field => helperIndex(field.name))
      .foldLeft(0)((next, used) => math.max(next, used + 1))

  private def helperIndex(name: String): Option[Int] =
    if name.startsWith("e") && name.length > 1 && name.drop(1).forall(_.isDigit) then
      name.drop(1).toIntOption.filter(_ < Int.MaxValue)
    else None

  private[sql] def frameOf(rows: Dataset[Row]): Frame =
    frameOf(rows, fieldsOf(rows))

  private[sql] def schema(frame: Frame): Vector[ColumnField] = fieldsOf(frame.rows)

  /** The qualifier written in the query, and the registered table it reads. */
  private[sql] final case class Relation(name: String, stored: String, aliased: Boolean)

  private[sql] def relation(from: FromItem): Relation = from match
    case table: Table =>
      if table.getPivot != null then unsupported(table.getPivot)
      if table.getUnPivot != null then unsupported(table.getUnPivot)
      val stored = SqlNames.table(table)
      if stored == null || stored.isEmpty then unsupported(table)
      val alias = Option(table.getAlias)
      alias.foreach { a =>
        val listed = Option(a.getAliasColumns)
        if listed.exists(!_.isEmpty) then unsupported(a)
      }
      alias
        .flatMap(a => Option(SqlNames.alias(a)))
        .filter(l => l.nonEmpty && !l.equalsIgnoreCase(stored)) match
        case Some(label) => Relation(label, stored, true)
        case None => Relation(stored, stored, false)
    case other => unsupported(other)

  /** One registered table. An alias becomes the only qualifier for that input. */
  private[sql] def bind(
      tables: Map[String, Dataset[Row]],
      from: FromItem,
  ): Frame =
    val found = relation(from)
    val rows = resolve(tables, found.stored)
    val ordinals = fieldsOf(rows).indices.toVector
    val scopes =
      if found.aliased then Vector((found.name, ordinals)) else Vector.empty[(String, Vector[Int])]
    Frame(rows, freeName(fieldsOf(rows)), Set(found.name), tables, scopes)

  private[sql] def resolve(
      tables: Map[String, Dataset[Row]],
      name: String,
  ): Dataset[Row] =
    tables
      .collectFirst {
        case (table, rows) if table.equalsIgnoreCase(name) => rows
      }
      .getOrElse(throw ScarletFailure.user(s"table $name is not registered"))

  /** A scalar call. `DISTINCT` and `UNIQUE` are refused with the function's own message. */
  private[sql] def scalarFunction(function: Function): Unit =
    if function.isDistinct || function.isUnique then unsupported(function)

  private[sql] def unsupported(node: AnyRef): Nothing =
    node match
      case _: JdbcParameter =>
        throw ScarletFailure.unsupported("a sql parameter is not supported in this position")
      case _ =>
        throw ScarletFailure.unsupported(SqlFault.describe(node, source.value))

  /** A select before order, project, and limit. `spec` names the output columns. */
  private[sql] enum Prepared:
    case Value(result: QueryResult.Value)
    case Rows(rows: Dataset[Row], spec: Vector[(Int, String)], origin: Origin)

  /**
   * The frame the select list was read from, so ORDER BY can tell `t.k` from `u.k`. `Input` rows
   * still hold that frame's columns in place. `Grouped` rows hold only the keys and the measures.
   */
  private[sql] enum Origin(val frame: Frame):
    case Input(input: Frame) extends Origin(input)
    case Grouped(input: Frame) extends Origin(input)

  private[sql] final case class Frame(
      rows: Dataset[Row],
      next: Int,
      names: Set[String],
      tables: Map[String, Dataset[Row]],
      scopes: Vector[(String, Vector[Int])] = Vector.empty,
      keptKeys: Vector[(String, String, Int)] = Vector.empty,
      windows: Map[String, WindowDefinition] = Map.empty,
      userMask: Option[Int] = None,
      width: Option[Int] = None,
      groups: Option[SqlGroupScope.Groups] = None,
      windowed: Boolean = false,
      aliases: Map[String, Int] = Map.empty,
  ):
    /** The columns that `FROM` gave. What `WHERE` computed comes after them. */
    def input: Vector[ColumnField] = width.fold(schema(this))(schema(this).take)

    def bind(expr: ColumnExpr): (Frame, Int) =
      userMask.fold((this, expr))(SqlGuard.masked(this, expr, _)) match
        case (ready, safe) => ready.append(safe)

    private def append(expr: ColumnExpr): (Frame, Int) =
      // A table, or a side of a join, may have a column of that name.
      val fields = schema(this)
      val free = if fields.exists(_.name == s"e$next") then freeName(fields) else next
      val updated = SqlRel.compute(rows, expr, s"e$free")
      (copy(rows = updated, next = free + 1), nextColumn(updated))

    /** Computes a column that the statement can read by `name`. */
    def bind(expr: ColumnExpr, name: String): Frame =
      copy(rows = SqlRel.compute(rows, expr, name))

    def filter(ordinal: Int, compare: ColumnCompare): Frame =
      val kind = kindAt(this, ordinal)
      if !compare.allows(kind) then
        throw ScarletFailure.unsupported(s"${compare.op} on $kind is not supported")
      copy(rows = SqlRel.filter(rows, ordinal, compare))

    private def nextColumn(updated: Dataset[Row]): Int =
      WideFields
        .known(updated.plan)
        .map(_.size - 1)
        .getOrElse(
          throw ScarletFailure.user("a computed column did not append"),
        )
