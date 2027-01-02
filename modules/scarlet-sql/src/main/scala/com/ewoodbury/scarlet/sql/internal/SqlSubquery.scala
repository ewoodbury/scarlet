package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.conditional.AndExpression
import net.sf.jsqlparser.expression.operators.relational.*
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.{GroupByElement, ParenthesedSelect, PlainSelect}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.sql.QueryResult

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
    val peeked = select.getPlainSelect
    if peeked != null && SqlFrom.hasJoins(peeked) && !reachesOuter(peeked, frame) then
      joinedMembership(peeked, frame, outerColumn, isNot)
    else membershipBody(select, frame, outerColumn, isNot)

  /**
   * Correlated `IN` and `NOT IN` as a boolean column, or [[None]] when the subquery does not see
   * the outer row and the caller should read it as an uncorrelated subquery. A subquery that sees
   * the outer row but is not one equi-link on a plain select refuses, as the filter path does.
   */
  def membershipBool(
      select: ParenthesedSelect,
      frame: SqlConvert.Frame,
      outerColumn: Int,
      isNot: Boolean,
  ): Option[(SqlConvert.Frame, Int)] =
    select.getSelect match
      case plain: PlainSelect if reachesOuter(plain, frame) =>
        val parsed = body(select)
        val inner = open(parsed, frame)
        val (keyed, selected) = selectedColumn(parsed, frame, inner)
        requireKey(frame, outerColumn, keyed, selected)
        val (links, local) = splitWhere(parsed.getWhere, frame, inner)
        links match
          case Vector((outerKey, innerKey)) =>
            if parsed.getGroupBy != null || parsed.getHaving != null then
              throw ScarletFailure.user(oneKey)
            val filtered = applyLocal(keyed, local)
            Some(
              SqlCorrelate.membershipBool(
                frame,
                filtered,
                outerColumn,
                selected,
                outerKey,
                innerKey,
                isNot,
              ),
            )
          case Vector() => throw ScarletFailure.user(oneKey)
          case _ => throw ScarletFailure.user(oneKey)
      case _ => None

  private def membershipBody(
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
   * An uncorrelated `IN` whose subquery joins. The join is planned as its own select, then the one
   * output column is the membership key. A column qualified by an outer table stays on the old
   * path, which still refuses the join.
   */
  private def joinedMembership(
      plain: PlainSelect,
      frame: SqlConvert.Frame,
      outerColumn: Int,
      isNot: Boolean,
  ): SqlConvert.Frame =
    if plain.getDistinct != null then SqlConvert.unsupported(plain.getDistinct)
    if plain.getGroupBy != null then SqlConvert.unsupported(plain.getGroupBy)
    if plain.getHaving != null then SqlConvert.unsupported(plain.getHaving)
    val ordering = plain.getOrderByElements
    if ordering != null && !ordering.isEmpty then SqlConvert.unsupported(ordering.get(0))
    if plain.getLimit != null then SqlConvert.unsupported(plain.getLimit)
    val rows = planned(plain, frame)
    val fields = SqlConvert.fieldsOf(rows)
    if fields.size != 1 then throw ScarletFailure.user(oneKey)
    val inner = SqlConvert.Frame(rows, 0, Set.empty, frame.tables)
    finish(frame, inner, 0, outerColumn, isNot, None)

  /**
   * The inner rows of `EXISTS`, joins included. A conjunct qualified by an outer table is the
   * exists key and is not planned here. The caller still reads that key on the original statement,
   * which a prepared query shares across threads. The frame keeps the columns of each table apart,
   * because two of them can have one name.
   */
  private[sql] def joinedExists(plain: PlainSelect, frame: SqlConvert.Frame): SqlConvert.Frame =
    val own = sourceNames(plain)
    def outer(part: Expression): Boolean = SqlCommaLink
      .columnsIn(part)
      .filterNot(column => qualifier(column).exists(name => own.exists(_.equalsIgnoreCase(name))))
      .exists(outerQualifier(_, frame))
    val local = Option(plain.getWhere).toList.flatMap(SqlFrom.conjuncts).filterNot(outer)
    val read =
      SqlFrom.read(plain.getFromItem, plain.getJoins, frame.tables, andAll(local), SqlReads.all)
    read.where.fold(read.frame)(SqlPred.predicate(_, read.frame))

  private def qualifier(column: Column): Option[String] =
    Option(column.getTable).flatMap(table => Option(SqlNames.table(table))).filter(_.nonEmpty)

  /** Alias when one is written, otherwise the table name. A derived table keeps only its alias. */
  private def sourceNames(plain: PlainSelect): Set[String] =
    val joins = plain.getJoins
    val rights = if joins == null then Nil else joins.asScala.toList.map(_.getRightItem)
    (plain.getFromItem :: rights).flatMap(sourceName).toSet

  private def sourceName(item: net.sf.jsqlparser.statement.select.FromItem): Option[String] =
    if item == null then None
    else
      val alias =
        Option(item.getAlias).flatMap(label => Option(SqlNames.alias(label))).filter(_.nonEmpty)
      item match
        case table: net.sf.jsqlparser.schema.Table =>
          alias.orElse(Option(SqlNames.table(table)).filter(_.nonEmpty))
        case _ => alias

  private def planned(plain: PlainSelect, frame: SqlConvert.Frame): Dataset[Row] =
    SqlConvert.convert(plain, frame.tables, explainOnly = SqlConvert.explaining.value) match
      case QueryResult.Rows(rows) => rows
      case _ => SqlConvert.unsupported(plain)

  private def reachesOuter(plain: PlainSelect, frame: SqlConvert.Frame): Boolean =
    val where = if plain.getWhere == null then Nil else SqlCommaLink.columnsIn(plain.getWhere)
    val selected = SqlConvert.itemsOf(plain).flatMap { item =>
      SqlCommaLink.columnsIn(SqlConvert.expressionOf(item))
    }
    (where ++ selected).exists(outerQualifier(_, frame))

  private def outerQualifier(column: Column, frame: SqlConvert.Frame): Boolean =
    qualifier(column).exists { name =>
      frame.names.exists(_.equalsIgnoreCase(name)) ||
      frame.scopes.exists((side, _) => side.equalsIgnoreCase(name))
    }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def andAll(parts: List[Expression]): Expression = parts match
    case Nil => null
    case one :: Nil => one
    case head :: tail =>
      tail.foldLeft(head: Expression)((left, right) => new AndExpression(left, right))

  /**
   * `(a, b) IN (SELECT x, y ...)`. The inner select runs once. `IN` keeps each outer row whose
   * pair is present. `NOT IN` is three-valued: an inner pair with a partial NULL excludes only
   * outer rows that could still match it, and an all-NULL inner pair excludes every outer row.
   */
  def pairs(
      select: ParenthesedSelect,
      frame: SqlConvert.Frame,
      keys: Vector[Int],
      isNot: Boolean,
  ): SqlConvert.Frame =
    if keys.size != 2 then SqlConvert.unsupported(select)
    val plain = body(select)
    val produced = SqlShared.rowsOnly(plain, frame.tables, select) {
      SqlConvert.convert(plain, frame.tables, explainOnly = SqlConvert.explaining.value)
    }
    if SqlConvert.fieldsOf(produced).size != 2 then throw ScarletFailure.user(oneKey)
    if isNot then antiPairs(frame, produced, keys)
    else semiPairs(frame, produced, keys)

  private def semiPairs(
      frame: SqlConvert.Frame,
      rows: Dataset[Row],
      keys: Vector[Int],
  ): SqlConvert.Frame =
    val (k0, k1) = keys match
      case Vector(first, second) => (first, second)
      case _ => throw ScarletFailure.user("semiPairs requires two keys")
    val joined = SqlRel.join(frame.rows, distinctPairs(rows), k0, 0)
    val width = SqlConvert.schema(frame).size
    val compared =
      joined.compute(ColumnExpr.Compare(CompareOp.Eq, k1, width), "pairEq")
    val kept =
      compared.filterColumn(width + 1, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    frame.copy(rows = kept.projectColumns(SqlConvert.outerSpec(frame)))

  private def antiPairs(
      frame: SqlConvert.Frame,
      rows: Dataset[Row],
      keys: Vector[Int],
  ): SqlConvert.Frame =
    val (k0, k1) = keys match
      case Vector(first, second) => (first, second)
      case _ => throw ScarletFailure.user("semiPairs requires two keys")
    if bothNull(rows) then SqlParams.nothing(frame)
    else
      val hits = semiPairs(frame, rows, keys).rows
      val withoutNullSecond =
        unmatched(frame, nullPartnerKeys(rows, 0, 1), k0, keepNullOuter = true)
      val withoutNullFirst =
        unmatched(withoutNullSecond, nullPartnerKeys(rows, 1, 0), k1, keepNullOuter = true)
      val clearedSecond = nullKeyPass(withoutNullFirst, rows, k0, k1)
      val cleared = nullKeyPass(clearedSecond, rows, k1, k0)
      frame.copy(rows = cleared.rows.except(hits, all = true))

  /**
   * Outer rows with a null `key` are unknown against an inner row whose `partner` is null, so a
   * null `partner` in the inner side drops every such row. Otherwise a null `key` is unknown
   * against an inner row sharing the `partner` value, and a null `partner` is unknown against
   * every inner row, so both are dropped. Non-null `key` rows pass through untouched.
   */
  private def nullKeyPass(
      frame: SqlConvert.Frame,
      rows: Dataset[Row],
      key: Int,
      partner: Int,
  ): SqlConvert.Frame =
    val present =
      nonNull(frame.rows, key, "pairNullKey", "a pair key did not append")
        .projectColumns(SqlConvert.outerSpec(frame))
    val nullKey = nullKeyPart(frame, key)
    val keptNull =
      if hasNull(rows, partner) then
        SqlParams.nothing(frame).rows.projectColumns(SqlConvert.outerSpec(frame))
      else
        unmatched(
          frame.copy(rows = nullKey),
          distinctPartnerValues(rows, partner),
          partner,
          keepNullOuter = false,
        ).rows
    frame.copy(rows = present.union(keptNull))

  private def nullKeyPart(frame: SqlConvert.Frame, key: Int): Dataset[Row] =
    val flagged = frame.rows.compute(ColumnExpr.IsNull(key), "pairNullKey")
    val flag = WideFields
      .known(flagged.plan)
      .map(_.size - 1)
      .getOrElse(throw ScarletFailure.user("a pair key did not append"))
    flagged
      .filterColumn(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      .projectColumns(SqlConvert.outerSpec(frame))

  /** The distinct non-null `partner` values of the inner rows. */
  private def distinctPartnerValues(rows: Dataset[Row], partner: Int): Dataset[Row] =
    rows
      .groupColumns(partner, 1 - partner)
      .projectColumns(Vector((0, "pairKey"), (1, "pairCount")))

  /** Inner rows with both keys null: every outer row is unknown against one of them. */
  private def bothNull(rows: Dataset[Row]): Boolean =
    val first = rows.compute(ColumnExpr.IsNull(0), "pairBothFirst")
    val flag0 = WideFields
      .known(first.plan)
      .map(_.size - 1)
      .getOrElse(throw ScarletFailure.user("a pair key did not append"))
    val second = first.compute(ColumnExpr.IsNull(1), "pairBothSecond")
    val flag1 = WideFields
      .known(second.plan)
      .map(_.size - 1)
      .getOrElse(throw ScarletFailure.user("a pair key did not append"))
    second
      .filterColumn(flag1, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      .filterColumn(flag0, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      .count() > 0

  /**
   * The distinct values of `key` from inner rows whose `partner` is null. An outer row sharing one
   * of those keys could still match that inner pair, so `NOT IN` must not keep it.
   */
  private def nullPartnerKeys(rows: Dataset[Row], key: Int, partner: Int): Dataset[Row] =
    val flagged = rows.compute(ColumnExpr.IsNull(partner), "pairPartnerNull")
    val flag = WideFields
      .known(flagged.plan)
      .map(_.size - 1)
      .getOrElse(throw ScarletFailure.user("a pair key did not append"))
    flagged
      .filterColumn(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      .groupColumns(key, partner)
      .projectColumns(Vector((0, "pairKey"), (1, "pairCount")))

  /** The rows whose `key` is present, flagged through a computed `IsNull` column. */
  private def nonNull(
      rows: Dataset[Row],
      key: Int,
      name: String,
      failure: String,
  ): Dataset[Row] =
    val flagged = rows.compute(ColumnExpr.IsNull(key), name)
    val flag = WideFields
      .known(flagged.plan)
      .map(_.size - 1)
      .getOrElse(throw ScarletFailure.user(failure))
    flagged.filterColumn(flag, ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(true)))

  private def distinctPairs(rows: Dataset[Row]): Dataset[Row] =
    rows.groupColumns(0, 1, 0).projectColumns(Vector((0, "k0"), (1, "k1")))

  /**
   * Left join, then the rows whose partner count is missing. Projects back to the outer schema. A
   * left join keeps null-key outer rows as unmatched; when `keepNullOuter` is false (NOT IN),
   * those rows are excluded first, since three-valued logic excludes them.
   */
  def unmatched(
      frame: SqlConvert.Frame,
      keys: Dataset[Row],
      outerKey: Int,
      keepNullOuter: Boolean,
  ): SqlConvert.Frame =
    val width = SqlConvert.schema(frame).size
    val source =
      if keepNullOuter then frame.rows
      else
        nonNull(frame.rows, outerKey, "outerNull", "the outer key did not append")
          .projectColumns(SqlConvert.outerSpec(frame))
    val joined = SqlRel.leftJoin(source, keys, Vector(outerKey), Vector(0))
    val marked =
      joined.filterColumn(width, ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false)))
    frame.copy(rows = marked.projectColumns(SqlConvert.outerSpec(frame)))

  def nested(expr: Expression): Boolean =
    if expr == null then false else walk(SqlConvert.unwrap(expr))

  private def body(select: ParenthesedSelect): PlainSelect =
    val plain = select.getSelect match
      case plain: PlainSelect => plain
      case other => SqlConvert.unsupported(other)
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
    SqlClauses.refuseRowTail(plain)
    if plain.getFromItem == null then SqlConvert.unsupported(plain)
    plain

  private def open(plain: PlainSelect, frame: SqlConvert.Frame): SqlConvert.Frame =
    val bound =
      SqlWith.bind(plain, frame.tables, explainOnly = SqlConvert.explaining.value)
    plain.getFromItem match
      case derived: ParenthesedSelect =>
        val (name, rows) = SqlDerived.open(derived, bound)
        val ordinals = SqlConvert.fieldsOf(rows).indices.toVector
        SqlConvert.Frame(rows, 0, Set(name), bound, Vector((name, ordinals)))
      case from => SqlConvert.bind(bound, from)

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
        if reachesOuter(expr, outer, inner) then throw ScarletFailure.unsupported(nestedMessage)
        SqlConvert.unwrap(expr) match
          case column: Column =>
            val ordinal =
              SqlFrom.owned(inner, column).getOrElse(throw ScarletFailure.user(oneKey))
            (inner, ordinal)
          case _ => SqlExpr.side(expr, inner)
      case _ => throw ScarletFailure.user(oneKey)

  private def requireKey(
      frame: SqlConvert.Frame,
      outerColumn: Int,
      inner: SqlConvert.Frame,
      selected: Int,
  ): Unit =
    val outerKind = SqlConvert.kindAt(frame, outerColumn)
    val innerKind = SqlConvert.kindAt(inner, selected)
    SqlFrom.requireJoinKey(outerKind, innerKind)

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
      case _ => throw ScarletFailure.user(oneKey)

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
          case _ => throw ScarletFailure.user(oneKey)
      case _ => throw ScarletFailure.user(oneKey)

  private def splitWhere(
      where: Expression,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (Vector[(Int, Int)], Vector[Expression]) =
    if where == null then (Vector.empty[(Int, Int)], Vector.empty[Expression])
    else
      val parts = SqlFrom.linkedConjuncts(where, outer, inner)
      parts.foldLeft((Vector.empty[(Int, Int)], Vector.empty[Expression])) {
        case ((found, rest), part) =>
          if nested(part) then
            if reachesOuter(part, outer, inner) then
              throw ScarletFailure.unsupported(nestedMessage)
            else (found, rest :+ part)
          else
            SqlFrom.equiLink(part, outer, inner) match
              case Some(pair) => (found :+ pair, rest)
              case None if SqlFrom.mentionsOuter(part, outer, inner) =>
                throw ScarletFailure.user(oneKey)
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
        if nested(part) then throw ScarletFailure.unsupported(nestedMessage)
        if SqlFrom.mentionsOuter(part, outer) then throw ScarletFailure.user(oneKey)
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
    if isNot && hasNull(filtered.rows, key) then SqlParams.nothing(frame)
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
        frame.copy(rows = SqlRel.join(frame.rows, built, outerColumn, 0))

  private[sql] def hasNull(rows: Dataset[Row], ordinal: Int): Boolean =
    val flagged = rows.compute(ColumnExpr.IsNull(ordinal), "hasNullFlag")
    val flag = WideFields
      .known(flagged.plan)
      .map(_.size - 1)
      .getOrElse(throw ScarletFailure.user("a key did not append"))
    flagged
      .filterColumn(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      .count() > 0

  private def applyHaving(
      rows: Dataset[Row],
      spec: Having,
  ): Dataset[Row] =
    val fields = SqlConvert.fieldsOf(rows)
    val ordinal = fields.indexWhere(field => field.name == spec.name)
    if ordinal < 0 then throw ScarletFailure.user(s"a group did not emit ${spec.name}")
    val kind = fields
      .lift(ordinal)
      .map(_.kind)
      .getOrElse(
        throw ScarletFailure.user(s"a group did not emit ${spec.name}"),
      )
    val literal =
      SqlExpr
        .typedLiteral(spec.literal, kind)
        .getOrElse(
          SqlConvert.unsupported(SqlConvert.unwrap(spec.literal)),
        )
    val compare = ColumnCompare(spec.op, literal)
    if !compare.allows(kind) then
      throw ScarletFailure.unsupported(s"${compare.op} on $kind is not supported")
    rows.filterColumn(ordinal, compare)

  private def readHaving(expr: Expression, inner: SqlConvert.Frame, key: Int): Having =
    if nested(expr) then throw ScarletFailure.unsupported(nestedMessage)
    val opened = SqlConvert.unwrap(expr)
    SqlPred.comparison(opened) match
      case Some((op, left, right)) => oneHaving(op, left, right, inner, key, opened)
      case None => SqlConvert.unsupported(opened)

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
            Having(call.name, measureOrdinal(call, inner, key), CompareOp.reflect(op), left)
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
          ownedColumn(expr, inner).getOrElse(throw ScarletFailure.user(oneKey))
        case None => throw ScarletFailure.user(oneKey)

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
