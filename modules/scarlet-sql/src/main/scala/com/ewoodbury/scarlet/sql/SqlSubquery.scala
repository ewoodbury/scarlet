package com.ewoodbury.scarlet.sql

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.*
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.{GroupByElement, ParenthesedSelect, PlainSelect}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*

/**
 * IN and NOT IN of one key, and the unmatched side of NOT EXISTS.
 *
 * IN distincts that key and inner-joins it. A grouped subquery groups first, applies one aggregate
 * HAVING, and the group key is the IN key. Uncorrelated NOT IN matches nothing when the key
 * contains a null, and otherwise keeps the left join's unmatched partner. Correlated NOT IN keeps
 * an outer row whose subquery is empty, including when a null key never joins. A where conjunct
 * that contains a subquery filters this input. One equality to an outer column joins that key. A
 * nested outer column still names the node.
 */
private[sql] object SqlSubquery:

  private val nestedMessage: String = "a nested subquery is not supported"
  private val oneKey: String = "in needs one key"

  def membership(
      select: ParenthesedSelect,
      frame: SqlConvert.Frame,
      outerColumn: Int,
      isNot: Boolean,
  ): SqlConvert.Frame =
    val plain = body(select)
    val inner = open(plain, frame)
    val (keyed, selected) = selectedColumn(plain, frame, inner)
    requireKey(frame, outerColumn, keyed, selected)
    val grouped = plain.getGroupBy
    if grouped == null then
      if plain.getHaving != null then SqlConvert.unsupported(plain.getHaving)
      plainMembership(plain, frame, keyed, outerColumn, selected, isNot)
    else groupedMembership(plain, grouped, frame, keyed, outerColumn, selected, isNot)

  /**
   * `(a, b) IN (SELECT x, y ...)`. The inner select runs once. A null in either inner key makes
   * `NOT IN` match nothing. `IN` keeps each outer row whose pair is present.
   */
  def pairs(
      select: ParenthesedSelect,
      frame: SqlConvert.Frame,
      keys: Vector[Int],
      isNot: Boolean,
  ): SqlConvert.Frame =
    if keys.size != 2 then SqlConvert.unsupported(select)
    val plain = body(select)
    val produced = SqlConvert.convert(plain, frame.tables, explainOnly = false) match
      case QueryResult.Rows(rows) => rows
      case QueryResult.Value(_, _) => SqlConvert.unsupported(select)
    if SqlConvert.fieldsOf(produced).size != 2 then throw ScarletFailure.classified(oneKey)
    if isNot && (hasNull(produced, 0) || hasNull(produced, 1)) then nothing(frame)
    else if isNot then antiPairs(frame, produced, keys)
    else semiPairs(frame, produced, keys)

  private def semiPairs(
      frame: SqlConvert.Frame,
      rows: Dataset[Row],
      keys: Vector[Int],
  ): SqlConvert.Frame =
    val (k0, k1) = keys match
      case Vector(first, second) => (first, second)
      case _ => throw ScarletFailure.classified("semiPairs requires two keys")
    val joined = frame.rows.joinColumns(distinctPairs(rows), k0, 0)
    val width = SqlConvert.schema(frame).size
    val compared =
      joined.compute(ColumnExpr.Compare(CompareOp.Eq, k1, width), "pairEq")
    val kept =
      compared.filterColumn(width + 1, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    frame.copy(rows = kept.projectColumns(outerSpec(frame)))

  private def antiPairs(
      frame: SqlConvert.Frame,
      rows: Dataset[Row],
      keys: Vector[Int],
  ): SqlConvert.Frame =
    val hits = semiPairs(frame, rows, keys).rows
    val present = keys.zipWithIndex.foldLeft(frame.rows) { case (current, (key, index)) =>
      val flagged = current.compute(ColumnExpr.IsNull(key), s"pairNull$index")
      val flag = WideFields
        .known(flagged.plan)
        .map(_.size - 1)
        .getOrElse(throw ScarletFailure.classified("a pair key did not append"))
      flagged.filterColumn(flag, ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(true)))
    }
    frame.copy(rows = present.projectColumns(outerSpec(frame)).except(hits, all = true))

  private def distinctPairs(rows: Dataset[Row]): Dataset[Row] =
    rows.groupColumns(0, 1, 0).projectColumns(Vector((0, "k0"), (1, "k1")))

  private def outerSpec(frame: SqlConvert.Frame): Vector[(Int, String)] =
    SqlConvert.schema(frame).zipWithIndex.map { (field, ordinal) =>
      (ordinal, field.name)
    }

  /**
   * Left join, then the rows whose partner count is missing. Projects back to the outer schema.
   * When `keepNullOuter` is true, outer rows whose key is null are kept as unmatched too; a left
   * join itself drops them, which is right for a non-empty NOT IN but not for NOT EXISTS.
   */
  def unmatched(
      frame: SqlConvert.Frame,
      keys: Dataset[Row],
      outerKey: Int,
      keepNullOuter: Boolean,
  ): SqlConvert.Frame =
    val width = SqlConvert.schema(frame).size
    val joined = frame.rows.leftJoinColumns(keys, outerKey, 0)
    val marked =
      joined.filterColumn(width, ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false)))
    val spec = SqlConvert.schema(frame).zipWithIndex.map { (field, ordinal) =>
      (ordinal, field.name)
    }
    val base = marked.projectColumns(spec)
    val kept =
      if keepNullOuter then base.union(nullOuterRows(frame, outerKey))
      else base
    frame.copy(rows = kept)

  /** Outer rows whose join key is null; a left join drops these, anti-joins keep them. */
  private[sql] def nullOuterRows(frame: SqlConvert.Frame, outerKey: Int): Dataset[Row] =
    frame.rows.filterColumn(
      outerKey,
      ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false)),
    )

  def nested(expr: Expression): Boolean =
    if expr == null then false else walk(SqlConvert.unwrap(expr))

  private def body(select: ParenthesedSelect): PlainSelect =
    val plain = select.getPlainSelect
    if plain == null then SqlConvert.unsupported(select)
    val distinct = plain.getDistinct
    if distinct != null then
      val on = distinct.getOnSelectItems
      if on != null && !on.isEmpty then SqlConvert.unsupported(distinct)
    val joins = plain.getJoins
    if joins != null && !joins.isEmpty then SqlConvert.unsupported(joins.get(0))
    val ordering = plain.getOrderByElements
    if ordering != null && !ordering.isEmpty then SqlConvert.unsupported(ordering.get(0))
    if plain.getLimit != null then SqlConvert.unsupported(plain.getLimit)
    if plain.getFromItem == null then SqlConvert.unsupported(plain)
    plain

  private def open(plain: PlainSelect, frame: SqlConvert.Frame): SqlConvert.Frame =
    SqlConvert.bind(frame.tables, plain.getFromItem)

  /**
   * The one IN key. A column stays put. An uncorrelated scalar, or any other expression the binder
   * already places, becomes one column. An outer column inside that expression stays rejected.
   */
  private def selectedColumn(
      plain: PlainSelect,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.itemsOf(plain) match
      case List(item) =>
        val expr = SqlConvert.expressionOf(item)
        if reachesOuter(expr, outer, inner) then throw ScarletFailure.classified(nestedMessage)
        SqlConvert.unwrap(expr) match
          case column: Column =>
            val ordinal =
              SqlFrom.owned(inner, column).getOrElse(throw ScarletFailure.classified(oneKey))
            (inner, ordinal)
          case _ => SqlExpr.side(expr, inner)
      case _ => throw ScarletFailure.classified(oneKey)

  private def requireKey(
      frame: SqlConvert.Frame,
      outerColumn: Int,
      inner: SqlConvert.Frame,
      selected: Int,
  ): Unit =
    val outerKind = SqlConvert.kindAt(frame, outerColumn)
    val innerKind = SqlConvert.kindAt(inner, selected)
    if !SqlFrom.joinKey(outerKind) || !SqlFrom.joinKey(innerKind) then
      throw ScarletFailure.classified(
        "a join key must be an int, a long, a decimal, a date, a timestamp, or a time, " +
          s"found $outerKind and $innerKind",
      )

  private def plainMembership(
      plain: PlainSelect,
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      outerColumn: Int,
      selected: Int,
      isNot: Boolean,
  ): SqlConvert.Frame =
    val (links, local) = splitWhere(plain.getWhere, frame, inner)
    val filtered = applyLocal(inner, local)
    links match
      case Vector() =>
        finish(frame, filtered, selected, outerColumn, isNot, None)
      /* NOT IN on this key cannot use the uncorrelated null rule: a null never satisfies the
       * equality. */
      case Vector((outerKey, innerKey))
          if !isNot && outerKey == outerColumn && innerKey == selected =>
        finish(frame, filtered, selected, outerColumn, isNot, None)
      case Vector((outerKey, innerKey)) =>
        SqlCorrelate.membership(
          frame,
          filtered,
          outerColumn,
          selected,
          outerKey,
          innerKey,
          isNot,
        )
      case _ => throw ScarletFailure.classified(oneKey)

  private def groupedMembership(
      plain: PlainSelect,
      grouped: GroupByElement,
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      outerColumn: Int,
      selected: Int,
      isNot: Boolean,
  ): SqlConvert.Frame =
    val key = groupKey(grouped, inner, selected)
    val local = localOnly(plain.getWhere, frame)
    val having =
      if plain.getHaving == null then None
      else Some(readHaving(plain.getHaving, inner, selected))
    finish(frame, applyLocal(inner, local), key, outerColumn, isNot, having)

  private def groupKey(grouped: GroupByElement, inner: SqlConvert.Frame, selected: Int): Int =
    val sets = grouped.getGroupingSets
    if sets != null && !sets.isEmpty then SqlConvert.unsupported(grouped)
    if grouped.isMysqlWithRollup then SqlConvert.unsupported(grouped)
    val list = grouped.getGroupByExpressionList
    val exprs = if list == null then Nil else list.asScala.toList
    exprs match
      case List(expr: Expression) =>
        ownedColumn(expr, inner) match
          case Some(ordinal) if ordinal == selected => ordinal
          case _ => throw ScarletFailure.classified(oneKey)
      case _ => throw ScarletFailure.classified(oneKey)

  private def splitWhere(
      where: Expression,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (Vector[(Int, Int)], Vector[Expression]) =
    if where == null then (Vector.empty[(Int, Int)], Vector.empty[Expression])
    else
      SqlFrom.conjuncts(where).foldLeft((Vector.empty[(Int, Int)], Vector.empty[Expression])) {
        case ((found, rest), part) =>
          if nested(part) then
            if reachesOuter(part, outer, inner) then throw ScarletFailure.classified(nestedMessage)
            else (found, rest :+ part)
          else
            SqlFrom.equiLink(part, outer, inner) match
              case Some(pair) => (found :+ pair, rest)
              case None if SqlFrom.mentionsOuter(part, outer) =>
                throw ScarletFailure.classified(oneKey)
              case None => (found, rest :+ part)
      }

  /** A column inside a nested select that this input does not own and the outer query does. */
  private def reachesOuter(
      expr: Expression,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): Boolean =
    if expr == null then false
    else if SqlFrom.mentionsOuter(expr, outer, inner) then true
    else bodies(expr).exists(body => reachesOuter(body, outer, inner))

  private def bodies(expr: Expression): List[Expression] = SqlConvert.unwrap(expr) match
    case select: ParenthesedSelect =>
      val plain = select.getPlainSelect
      if plain == null then Nil
      else
        val selected = SqlConvert.itemsOf(plain).flatMap { item =>
          val expression = item.getExpression
          if expression == null then Nil else List(expression)
        }
        List(plain.getWhere, plain.getHaving).filter(item => item != null) ++ selected
    case in: InExpression =>
      List(in.getLeftExpression, in.getRightExpression).filter(item => item != null)
    case exists: ExistsExpression =>
      List(exists.getRightExpression).filter(item => item != null)
    case binary: BinaryExpression =>
      List(binary.getLeftExpression, binary.getRightExpression).filter(item => item != null)
    case not: NotExpression =>
      List(not.getExpression).filter(item => item != null)
    case _ => Nil

  private def localOnly(where: Expression, outer: SqlConvert.Frame): Vector[Expression] =
    if where == null then Vector.empty
    else
      SqlFrom.conjuncts(where).toVector.map { part =>
        if nested(part) then throw ScarletFailure.classified(nestedMessage)
        if SqlFrom.mentionsOuter(part, outer) then throw ScarletFailure.classified(oneKey)
        part
      }

  private def applyLocal(
      inner: SqlConvert.Frame,
      local: Vector[Expression],
  ): SqlConvert.Frame =
    local.foldLeft(inner)((current, part) => SqlPred.predicate(part, current))

  private def finish(
      frame: SqlConvert.Frame,
      filtered: SqlConvert.Frame,
      key: Int,
      outerColumn: Int,
      isNot: Boolean,
      having: Option[Having],
  ): SqlConvert.Frame =
    if isNot && hasNull(filtered.rows, key) then nothing(frame)
    else
      val measure = having match
        case Some(spec) => spec.measure
        case None => key
      val grouped = filtered.rows.groupColumns(key, measure)
      val kept = having match
        case Some(spec) => applyHaving(grouped, spec)
        case None => grouped
      val keyName = SqlConvert.schema(filtered).lift(key).map(_.name).getOrElse("k")
      if isNot then
        val countName = if keyName.equalsIgnoreCase("partner") then "matched" else "partner"
        val built = kept.projectColumns(Vector((0, keyName), (1, countName)))
        unmatched(frame, built, outerColumn, keepNullOuter = kept.count() == 0L)
      else
        val built = kept.projectColumns(Vector((0, keyName)))
        frame.copy(rows = frame.rows.joinColumns(built, outerColumn, 0))

  private def hasNull(rows: Dataset[Row], ordinal: Int): Boolean =
    val absent = ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false))
    rows.filterColumn(ordinal, absent).count() > 0

  private def nothing(frame: SqlConvert.Frame): SqlConvert.Frame =
    val (bound, ordinal) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    bound.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

  private def applyHaving(
      rows: Dataset[Row],
      spec: Having,
  ): Dataset[Row] =
    val fields = SqlConvert.fieldsOf(rows)
    val ordinal = fields.indexWhere(field => field.name == spec.name)
    if ordinal < 0 then throw ScarletFailure.classified(s"a group did not emit ${spec.name}")
    val kind = fields
      .lift(ordinal)
      .map(_.kind)
      .getOrElse(
        throw ScarletFailure.classified(s"a group did not emit ${spec.name}"),
      )
    val literal =
      SqlExpr
        .typedLiteral(spec.literal, kind)
        .getOrElse(
          SqlConvert.unsupported(SqlConvert.unwrap(spec.literal)),
        )
    val compare = ColumnCompare(spec.op, literal)
    if !compare.allows(kind) then
      throw ScarletFailure.classified(s"${compare.op} on $kind is not supported")
    rows.filterColumn(ordinal, compare)

  private def readHaving(expr: Expression, inner: SqlConvert.Frame, key: Int): Having =
    if nested(expr) then throw ScarletFailure.classified(nestedMessage)
    SqlConvert.unwrap(expr) match
      case node: GreaterThan =>
        oneHaving(CompareOp.Gt, node.getLeftExpression, node.getRightExpression, inner, key, node)
      case node: GreaterThanEquals =>
        oneHaving(CompareOp.Ge, node.getLeftExpression, node.getRightExpression, inner, key, node)
      case node: MinorThan =>
        oneHaving(CompareOp.Lt, node.getLeftExpression, node.getRightExpression, inner, key, node)
      case node: MinorThanEquals =>
        oneHaving(CompareOp.Le, node.getLeftExpression, node.getRightExpression, inner, key, node)
      case node: EqualsTo =>
        oneHaving(CompareOp.Eq, node.getLeftExpression, node.getRightExpression, inner, key, node)
      case node: NotEqualsTo =>
        oneHaving(CompareOp.Ne, node.getLeftExpression, node.getRightExpression, inner, key, node)
      case other => SqlConvert.unsupported(other)

  private def oneHaving(
      op: CompareOp,
      left: Expression,
      right: Expression,
      inner: SqlConvert.Frame,
      key: Int,
      node: Expression,
  ): Having =
    aggregateCall(left) match
      case Some(call) => Having(call.name, measureOrdinal(call, inner, key), op, right)
      case None =>
        aggregateCall(right) match
          case Some(call) =>
            Having(call.name, measureOrdinal(call, inner, key), SqlFrom.reflect(op), left)
          case None => SqlConvert.unsupported(node)

  private def aggregateCall(expr: Expression): Option[Call] = SqlConvert.unwrap(expr) match
    case function: Function =>
      val raw = function.getName
      if raw == null || function.isDistinct || function.isUnique then None
      else
        val name = raw.toLowerCase(Locale.ENGLISH)
        if name == "count" && SqlConvert.countStar(function) then Some(Call("count", None))
        else if name == "sum" || name == "min" || name == "max" then
          SqlConvert.arguments(function) match
            case List(arg) => Some(Call(name, Some(arg)))
            case _ => None
        else None
    case _ => None

  private def measureOrdinal(call: Call, inner: SqlConvert.Frame, key: Int): Int =
    if call.name == "count" then key
    else
      call.argument match
        case Some(expr) =>
          ownedColumn(expr, inner).getOrElse(throw ScarletFailure.classified(oneKey))
        case None => throw ScarletFailure.classified(oneKey)

  private def ownedColumn(expr: Expression, inner: SqlConvert.Frame): Option[Int] =
    SqlConvert.unwrap(expr) match
      case column: Column => SqlFrom.owned(inner, column)
      case other => SqlConvert.unsupported(other)

  private def walk(expr: Expression): Boolean = expr match
    case _: ParenthesedSelect => true
    case _: ExistsExpression => true
    case in: InExpression => nested(in.getLeftExpression) || nested(in.getRightExpression)
    case function: Function => SqlSubstring.expressions(function).exists(nested)
    case trim: TrimFunction => SqlString.inputs(trim).exists(nested)
    case casted: CastExpression => nested(casted.getLeftExpression)
    case extract: ExtractExpression => nested(extract.getExpression)
    case signed: SignedExpression => nested(signed.getExpression)
    case choice: CaseExpression =>
      val clauses = choice.getWhenClauses
      nested(choice.getSwitchExpression) || nested(choice.getElseExpression) ||
      (clauses != null && clauses.asScala.exists(clause => nested(clause)))
    case when: WhenClause => nested(when.getWhenExpression) || nested(when.getThenExpression)
    case between: Between =>
      nested(between.getLeftExpression) || nested(between.getBetweenExpressionStart) ||
      nested(between.getBetweenExpressionEnd)
    case binary: BinaryExpression =>
      nested(binary.getLeftExpression) || nested(binary.getRightExpression)
    case not: NotExpression => nested(not.getExpression)
    case _ => false

  private final case class Having(name: String, measure: Int, op: CompareOp, literal: Expression)

  private final case class Call(name: String, argument: Option[Expression])
