package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.{LongValue, NullValue}
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.{UnionOp as SqlUnionOp, *}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * `UNION ALL`, `UNION` distinct, `INTERSECT`, `INTERSECT ALL`, `EXCEPT`, and `EXCEPT ALL` of two
 * or more compatible selects.
 *
 * Each arm is a [[PlainSelect]] that yields rows. Column kinds must match by ordinal, except
 * int/long/decimal pairs, which widen to a common kind. Names come from the first arm. `UNION`
 * distinct keeps the first copy of each tuple; nulls compare equal. `INTERSECT` keeps first-seen
 * left tuples that appear on the right. `EXCEPT` keeps first-seen left tuples that do not.
 * `INTERSECT ALL` and `EXCEPT ALL` keep or subtract copies by multiplicity, in left order. An
 * ORDER BY expression is computed, then dropped from the output; a bare integer is a 1-based
 * output position. Date, timestamp, and time columns order with the other comparable kinds. FETCH
 * FIRST / NEXT n ROW[S] ONLY is a limit; WITH TIES and a FETCH together with LIMIT are refused. A
 * non-recursive `WITH` binds named selects first. A scalar arm is one row of that long; names come
 * from an alias or `count`.
 */
private[sql] object SqlUnion:

  def apply(
      set: SetOperationList,
      tables: Map[String, Dataset[Row]],
      explainOnly: Boolean,
  ): QueryResult =
    val bound = SqlWith.bind(set, tables, explainOnly)
    val selects =
      Option(set.getSelects).map(_.asScala.toVector).getOrElse(Vector.empty[Select])
    val ops = Option(set.getOperations)
      .map(_.asScala.toVector)
      .getOrElse(Vector.empty[net.sf.jsqlparser.statement.select.SetOperation])
    if selects.size < 2 || ops.size != selects.size - 1 then SqlConvert.unsupported(set)
    if !ops.forall(setOp) then SqlConvert.unsupported(set)
    val rows = selects.map(select => Arm(arm(select, bound, set, explainOnly), untyped(select)))
    // INTERSECT binds tighter than UNION and EXCEPT: fold each run of consecutive intersects
    // into one term first, then fold the terms with UNION/EXCEPT left to right.
    val combined = rows match
      case first +: rest =>
        val (terms, separators) = ops
          .zip(rest)
          .foldLeft(
            (Vector(first), Vector.empty[net.sf.jsqlparser.statement.select.SetOperation]),
          ) { case ((current, seps), (op, right)) =>
            if op.isInstanceOf[IntersectOp] then
              current.lastOption match
                case None => SqlConvert.unsupported(set)
                case Some(last) => (current.dropRight(1) :+ combine(last, right, op, set), seps)
            else (current :+ right, seps :+ op)
          }
        terms.headOption match
          case None => SqlConvert.unsupported(set)
          case Some(first) =>
            separators.zip(terms.drop(1)).foldLeft(first) { (left, pair) =>
              val (op, right) = pair
              combine(left, right, op, set)
            }
      case _ => SqlConvert.unsupported(set)
    QueryResult.Rows(
      arrange(combined.rows, set.getOrderByElements, set.getLimit, set.getFetch, set.getOffset),
    )

  /** The rows of a side, and which of its columns are a bare `NULL`, which takes any kind. */
  private final case class Arm(rows: Dataset[Row], untyped: Set[Int])

  private def untyped(select: Select): Set[Int] = select match
    case plain: PlainSelect =>
      val items =
        SqlConvert.itemsOf(plain).map(item => SqlConvert.unwrap(SqlConvert.expressionOf(item)))
      // The place of an item after a star is not known here, and its NULL stays an int.
      if items.exists(_.isInstanceOf[AllColumns]) then Set.empty
      else items.zipWithIndex.collect { case (_: NullValue, at) => at }.toSet
    case body: ParenthesedSelect => untyped(body.getSelect)
    case _ => Set.empty

  private def setOp(op: net.sf.jsqlparser.statement.select.SetOperation): Boolean =
    op match
      case _: SqlUnionOp => true
      case _: IntersectOp => true
      case _: ExceptOp => true
      case _ => false

  private def combine(
      left: Arm,
      right: Arm,
      op: net.sf.jsqlparser.statement.select.SetOperation,
      node: SetOperationList,
  ): Arm =
    val (alignedLeft, alignedRight) =
      align(typed(left, right, right.untyped), typed(right, left, left.untyped))
    val rows = op match
      case union: SqlUnionOp if union.isAll && !union.isDistinct =>
        alignedLeft.union(alignedRight)
      case _: SqlUnionOp => alignedLeft.union(alignedRight).distinct()
      case intersect: IntersectOp => alignedLeft.intersect(alignedRight, all = intersect.isAll)
      case except: ExceptOp => alignedLeft.except(alignedRight, all = except.isAll)
      case _ => SqlConvert.unsupported(node)
    Arm(rows, left.untyped.intersect(right.untyped))

  /** `arm` with each bare NULL in the kind that `other` has there, unless that is one too. */
  private def typed(arm: Arm, other: Arm, alsoUntyped: Set[Int]): Dataset[Row] =
    val fields = SqlConvert.fieldsOf(arm.rows)
    val kinds = SqlConvert.fieldsOf(other.rows).map(_.kind)
    val places = arm.untyped.diff(alsoUntyped)
    if places.isEmpty then arm.rows
    else
      val (frame, ordinals) =
        fields.indices.foldLeft((SqlConvert.frameOf(arm.rows), Vector.empty[Int])) {
          case ((current, done), at) =>
            kinds.lift(at).filter(_ => places.contains(at)) match
              case Some(kind) =>
                val (next, ordinal) = SqlGroupingSets.nullColumn(current, kind)
                (next, done :+ ordinal)
              case None => (current, done :+ at)
        }
      frame.rows.projectColumns(ordinals.zip(fields.map(_.name)))

  private def arm(
      select: Select,
      tables: Map[String, Dataset[Row]],
      node: SetOperationList,
      explainOnly: Boolean,
  ): Dataset[Row] =
    select match
      case plain: PlainSelect => plainRows(plain, tables, explainOnly)
      case body: ParenthesedSelect => parenArm(body, tables, node, explainOnly)
      case set: SetOperationList => setRows(set, tables, node, explainOnly)
      case other => SqlConvert.unsupported(other)

  /**
   * One parenthesized arm. Nested parentheses unwrap. `ORDER BY` and `LIMIT` on the parentheses
   * apply to that arm, after the inner select's own order and limit.
   */
  private def parenArm(
      body: ParenthesedSelect,
      tables: Map[String, Dataset[Row]],
      node: SetOperationList,
      explainOnly: Boolean,
  ): Dataset[Row] =
    val inner = body.getSelect
    if inner == null then SqlConvert.unsupported(body)
    SqlParens.carryWith(body, inner)
    val rows = inner match
      case plain: PlainSelect => plainRows(plain, tables, explainOnly)
      case set: SetOperationList => setRows(set, tables, node, explainOnly)
      case nested: ParenthesedSelect => parenArm(nested, tables, node, explainOnly)
      case other => SqlConvert.unsupported(other)
    arrange(rows, body.getOrderByElements, body.getLimit, body.getFetch, body.getOffset)

  private def plainRows(
      plain: PlainSelect,
      tables: Map[String, Dataset[Row]],
      explainOnly: Boolean,
  ): Dataset[Row] =
    rowsOf(SqlConvert.convert(plain, tables, explainOnly), plain)

  private def setRows(
      set: SetOperationList,
      tables: Map[String, Dataset[Row]],
      node: SetOperationList,
      explainOnly: Boolean,
  ): Dataset[Row] =
    apply(set, tables, explainOnly) match
      case QueryResult.Rows(rows) => rows
      case QueryResult.Value(_, _) => SqlConvert.unsupported(node)

  private def rowsOf(
      result: QueryResult,
      plain: PlainSelect,
  ): Dataset[Row] =
    result match
      case QueryResult.Rows(rows) => rows
      case QueryResult.Value(value, _) =>
        DatasetPlans.ofColumns(
          Vector(
            WideInput.nullableLongs(
              valueName(plain),
              Array(value.getOrElse(0L)),
              Array(value.isDefined),
            ),
          ),
          1,
        )

  private def valueName(plain: PlainSelect): String =
    SqlConvert.itemsOf(plain) match
      case List(item) =>
        Option(item.getAlias)
          .flatMap(a => Option(SqlNames.alias(a)))
          .filter(_.nonEmpty)
          .getOrElse("count")
      case _ => "count"

  /**
   * Both arms onto one schema: the left names, with each column at the common kind of the two
   * arms. An int beside a long becomes Int64; an int beside a decimal becomes that decimal's kind
   * widened to hold the int; two decimals take the wider scale and the wider integer width. Any
   * float beside an int, long, decimal, or the other float kind becomes Float64. Any other kind
   * pair still disagrees, as before.
   */
  private def align(
      left: Dataset[Row],
      right: Dataset[Row],
  ): (Dataset[Row], Dataset[Row]) =
    val leftFields = SqlConvert.fieldsOf(left)
    val rightFields = SqlConvert.fieldsOf(right)
    if leftFields.size != rightFields.size then throw ScarletFailure.user("union columns disagree")
    val targets = leftFields.zip(rightFields).map { (a, b) =>
      commonKind(a.kind, b.kind).getOrElse(
        throw ScarletFailure.user("union column kinds disagree"),
      )
    }
    (
      widenTo(left, targets, leftFields.map(_.name)),
      widenTo(right, targets, leftFields.map(_.name)),
    )

  private def commonKind(left: ColumnKind, right: ColumnKind): Option[ColumnKind] =
    if left == right then Some(left)
    else SqlDecimal.common(Seq(left, right)).orElse(commonShort(left, right))

  private def commonShort(left: ColumnKind, right: ColumnKind): Option[ColumnKind] =
    (left, right) match
      case (ColumnKind.Int32, ColumnKind.Int64) | (ColumnKind.Int64, ColumnKind.Int32) =>
        Some(ColumnKind.Int64)
      case (int, ColumnKind.Decimal(precision, scale)) if intDigits(int).isDefined =>
        Some(ColumnKind.Decimal(intDecimalPrecision(int, precision, scale), scale))
      case (ColumnKind.Decimal(precision, scale), int) if intDigits(int).isDefined =>
        Some(ColumnKind.Decimal(intDecimalPrecision(int, precision, scale), scale))
      case (
            ColumnKind.Decimal(leftPrecision, leftScale),
            ColumnKind.Decimal(rightPrecision, rightScale),
          ) =>
        val scale = math.max(leftScale, rightScale)
        // One spare digit: rescaling by `10^gap` raises precision by `gap + 1`, so the
        // common precision must leave room for it.
        Some(
          ColumnKind.Decimal(
            math.min(
              DecimalRules.MaxPrecision,
              math.max(leftPrecision - leftScale, rightPrecision - rightScale) + scale + 1,
            ),
            scale,
          ),
        )
      case (ColumnKind.Float32, ColumnKind.Float64) | (ColumnKind.Float64, ColumnKind.Float32) =>
        Some(ColumnKind.Float64)
      case (numeric, float)
          if isFloat(float) && (intDigits(numeric).isDefined || isDecimal(numeric)) =>
        Some(ColumnKind.Float64)
      case (float, numeric)
          if isFloat(float) && (intDigits(numeric).isDefined || isDecimal(numeric)) =>
        Some(ColumnKind.Float64)
      case _ => None

  /** Integer digits an int kind occupies, when it is an int kind. */
  private def intDigits(kind: ColumnKind): Option[Int] = kind match
    case ColumnKind.Int32 => Some(DecimalRules.Int32Precision)
    case ColumnKind.Int64 => Some(DecimalRules.MaxPrecision)
    case _ => None

  private def isFloat(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Float32 | ColumnKind.Float64 => true
    case _ => false

  private def isDecimal(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Decimal(_, _) => true
    case _ => false

  /** Decimal precision that holds both the decimal arm and the int arm at its scale. */
  private def intDecimalPrecision(int: ColumnKind, precision: Int, scale: Int): Int =
    math.min(
      DecimalRules.MaxPrecision,
      math.max(precision, intDigits(int).getOrElse(0) + scale),
    )

  /**
   * Cast or rescale each column onto its target kind, then project onto the given names. A column
   * already at its target kind keeps its ordinal.
   */
  private def widenTo(
      rows: Dataset[Row],
      targets: Vector[ColumnKind],
      names: Vector[String],
  ): Dataset[Row] =
    val (frame, ordinals) = targets.zipWithIndex.foldLeft(
      (SqlConvert.frameOf(rows), Vector.empty[Int]),
    ) { case ((current, done), (target, ordinal)) =>
      if SqlConvert.kindAt(current, ordinal) == target then (current, done :+ ordinal)
      else
        val (next, widened) = widenColumn(current, ordinal, target)
        (next, done :+ widened)
    }
    if ordinals == targets.indices.toVector && SqlConvert.fieldsOf(rows).map(_.name) == names then
      rows
    else frame.rows.projectColumns(ordinals.zip(names))

  private def widenColumn(
      frame: SqlConvert.Frame,
      ordinal: Int,
      target: ColumnKind,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.kindAt(frame, ordinal) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 =>
        frame.bind(ColumnExpr.Cast(ordinal, target))
      case ColumnKind.Decimal(precision, scale) =>
        target match
          case ColumnKind.Decimal(targetPrecision, _)
              if targetPrecision > DecimalRules.MaxPrecision =>
            frame.bind(ColumnExpr.Cast(ordinal, target))
          case ColumnKind.Decimal(targetPrecision, targetScale) =>
            widenDecimal(frame, ordinal, scale, targetPrecision, targetScale)
          case ColumnKind.Float64 => frame.bind(ColumnExpr.Cast(ordinal, target))
          case _ => throw ScarletFailure.user("union column kinds disagree")
      case _ => throw ScarletFailure.user("union column kinds disagree")

  /**
   * A decimal onto a wider kind, in two steps when needed: multiply by `10^gap` raises the scale,
   * then multiply by 1 raises the precision while keeping the unscaled value. `Cast` does not
   * rescale a decimal column, so the multiplies carry the change.
   */
  private def widenDecimal(
      frame: SqlConvert.Frame,
      ordinal: Int,
      scale: Int,
      targetPrecision: Int,
      targetScale: Int,
  ): (SqlConvert.Frame, Int) =
    val (rescaled, rescaledOrdinal) =
      if scale < targetScale then
        val gap = targetScale - scale
        val (withOne, one) =
          frame.bind(ColumnExpr.Lit(ColumnLiteral.Decimal(gap + 1, gap, DecimalRules.pow10(gap))))
        val (next, product) = withOne.bind(ColumnExpr.Mul(ordinal, one))
        (next, product)
      else (frame, ordinal)
    val currentPrecision = SqlConvert.kindAt(rescaled, rescaledOrdinal) match
      case ColumnKind.Decimal(found, _) => found
      case _ => throw ScarletFailure.user("union column kinds disagree")
    if currentPrecision >= targetPrecision then (rescaled, rescaledOrdinal)
    else
      val gap = targetPrecision - currentPrecision
      val (withOne, one) = rescaled.bind(ColumnExpr.Lit(ColumnLiteral.Decimal(gap, 0, 1L)))
      withOne.bind(ColumnExpr.Mul(rescaledOrdinal, one))

  /** `ORDER BY`, then `LIMIT` / `OFFSET` / `FETCH`, for a set operation or a parenthesized arm. */
  private[sql] def arrange(
      rows: Dataset[Row],
      elements: java.util.List[OrderByElement],
      limit: Limit,
      fetch: Fetch,
      offset: Offset,
  ): Dataset[Row] =
    SqlFinish.applyLimit(ordered(rows, elements), limit, fetch, offset)

  private def ordered(
      rows: Dataset[Row],
      elements: java.util.List[OrderByElement],
  ): Dataset[Row] =
    if elements == null || elements.isEmpty then rows
    else
      val output = SqlConvert.fieldsOf(rows)
      val (ready, keys) = SqlOrder.sortKeys(elements.asScala.toVector, rows) {
        (element, current) =>
          sortKey(element, current, output.size)
      }
      val sorted =
        DatasetPlans(WideRel.map(ready.plan)(rel => Rel.Sort(rel, SortKey.fromTriples(keys))))
      if SqlConvert.fieldsOf(ready).size == output.size then sorted
      else sorted.projectColumns(SqlConvert.identitySpec(output))

  private def sortKey(
      element: OrderByElement,
      rows: Dataset[Row],
      width: Int,
  ): (Dataset[Row], (Int, Boolean, Boolean)) =
    SqlOrder.refuseTail(element)
    val expr = element.getExpression
    if expr == null then SqlConvert.unsupported(element)
    val fields = SqlConvert.fieldsOf(rows)
    val (next, ordinal) = SqlConvert.unwrap(expr) match
      case column: Column =>
        val name = SqlNames.column(column)
        if name == null then SqlConvert.unsupported(element)
        else
          SqlOrder.namedOrdinal(fields, name).map(found => (rows, found)).getOrElse {
            SqlConvert.unsupported(element)
          }
      case value: LongValue =>
        (rows, SqlOrder.positionOrdinal(value, width, element))
      case _ =>
        val (bound, computed) = SqlExpr.side(expr, SqlConvert.frameOf(rows))
        (bound.rows, computed)
    SqlConvert.fieldsOf(next).lift(ordinal).map(_.kind) match
      case Some(kind) if SqlConvert.sortableKind(kind) =>
        (next, (ordinal, !element.isAsc, SqlOrder.nullsFirst(element)))
      case _ => SqlConvert.unsupported(element)
