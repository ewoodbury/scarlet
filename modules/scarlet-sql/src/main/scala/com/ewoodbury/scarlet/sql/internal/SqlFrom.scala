package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.*
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnLiteral, DecimalRules, ScarletFailure, WideInput}

/**
 * Left-deep equi-joins in the written order, plus exists.
 *
 * Each right key is dropped, so earlier columns keep their ordinals. A left outer join keeps an
 * unmatched left row. A parenthesized FROM item runs as its own select, and its alias is the table
 * name. A conjunct that names the right side filters that side before the join, so a rejected
 * right row does not remove the left row. A left-side conjunct on an outer join names the join.
 * Not exists keeps that unmatched row. One extra inequality still emits each outer row once. A
 * qualifier that names the inner from stays inner when that same name is also outside. A comma
 * join takes one equality from the where clause and does not filter on it again. When several
 * equalities link the new table, the one into an already filtered input is that key. A conjunct
 * written after IN is still that where clause. The membership keeps only its list or its subquery.
 * A comma table with no equality yet waits, and a later comma table that does connect joins first.
 * A table alias is that input's name. When one alias is present, each input keeps its own columns.
 * An inner join still drops the right key column. A later reference to that column reads the
 * surviving left key. A left join does not. An OR whose every arm has the same comma equality
 * joins on it. The other predicates stay a filter.
 */
private[sql] object SqlFrom:

  private final case class Side(
      name: String,
      ordinals: Vector[Int],
      aliased: Boolean,
      filtered: Boolean = false,
  )

  private final case class Chain(frame: SqlConvert.Frame, sides: Vector[Side])

  /** The joined rows, and the where clause after a comma join took its equality. */
  private[sql] final case class Read(frame: SqlConvert.Frame, where: Option[Expression])

  /**
   * The same joins. A comma join consumes one where-clause equality, and that equality is not
   * applied again after its right key is dropped. An alias publishes each input's columns.
   */
  private[sql] def read(
      from: FromItem,
      joins: java.util.List[Join],
      tables: Map[String, Dataset[Row]],
      where: Expression,
  ): Read =
    val (leftName, left, leftAliased) = opened(from, tables)
    val start = Chain(
      SqlConvert.Frame(left, 0, Set(leftName), tables),
      Vector(Side(leftName, SqlConvert.fieldsOf(left).indices.toVector, leftAliased)),
    )
    val list = if joins == null then Nil else joins.asScala.toList
    val pending = if where == null then Nil else conjuncts(where)
    val (chain, rest) = foldJoins(start, list, tables, pending)
    val kept = if sameList(rest, pending) then Option(where) else combine(rest)
    val frame =
      if chain.sides.exists(_.aliased) then
        chain.frame.copy(scopes = chain.sides.map(side => (side.name, side.ordinals)))
      else chain.frame
    Read(frame, kept)

  /**
   * Written order when the next table connects. A comma table with no equality yet stays put, and
   * the earliest later comma table that does connect joins first. An explicit join is not skipped.
   */
  private def foldJoins(
      chain: Chain,
      joins: List[Join],
      tables: Map[String, Dataset[Row]],
      rest: List[Expression],
  ): (Chain, List[Expression]) = joins match
    case Nil => (chain, rest)
    case head :: tail =>
      val later =
        if defer(chain, head, tables, rest) then pull(chain, tail, tables, rest) else None
      val (chosen, pending) = later match
        case Some((join, left)) => (join, head :: left)
        case None => (head, tail)
      val (next, kept) = step(chain, chosen, tables, rest)
      foldJoins(next, pending, tables, kept)

  /** True when this comma table has no equality into the rows already joined. */
  private def defer(
      chain: Chain,
      join: Join,
      tables: Map[String, Dataset[Row]],
      rest: List[Expression],
  ): Boolean = commaJoin(join) && !attached(chain, join, tables, rest)

  private def pull(
      chain: Chain,
      tail: List[Join],
      tables: Map[String, Dataset[Row]],
      rest: List[Expression],
  ): Option[(Join, List[Join])] =
    val prefix = tail.takeWhile(commaJoin)
    val found = prefix.indexWhere(join => attached(chain, join, tables, rest))
    prefix.lift(found).map { chosen =>
      (chosen, prefix.patch(found, Nil, 1) ::: tail.drop(prefix.size))
    }

  private def commaJoin(join: Join): Boolean =
    missingOn(join) && join.isSimple && join.getRightItem != null &&
      !join.isRight && !join.isFull && !join.isCross && !join.isSemi &&
      !join.isNatural && !join.isApply

  private def attached(
      chain: Chain,
      join: Join,
      tables: Map[String, Dataset[Row]],
      rest: List[Expression],
  ): Boolean =
    val rightItem = join.getRightItem
    if rightItem == null then false
    else
      rightItem match
        case lateral: LateralSubSelect if SqlLateral.seesOuter(chain.frame, lateral) => true
        case _ =>
          val (rightName, right, _) = opened(rightItem, tables)
          rest.exists(part => linksTables(part, chain, rightName, SqlConvert.fieldsOf(right)))

  private def step(
      chain: Chain,
      join: Join,
      tables: Map[String, Dataset[Row]],
      rest: List[Expression],
  ): (Chain, List[Expression]) =
    if join.isRight || join.isFull || join.isCross || join.isSemi || join.isNatural ||
      join.isApply
    then SqlConvert.unsupported(join)
    val rightItem = join.getRightItem
    if rightItem == null then SqlConvert.unsupported(join)
    else if missingOn(join) then
      if join.isSimple then comma(chain, join, tables, rightItem, rest)
      else SqlConvert.unsupported(join)
    else if join.isLeft || join.isOuter then link(chain, join, tables, rest, false)
    else link(chain, join, tables, rest, true)

  /** `getOnExpression` indexes the first element and throws when a comma join stored none. */
  private def missingOn(join: Join): Boolean =
    val expressions = join.getOnExpressions
    expressions == null || expressions.isEmpty

  private def link(
      chain: Chain,
      join: Join,
      tables: Map[String, Dataset[Row]],
      rest: List[Expression],
      push: Boolean,
  ): (Chain, List[Expression]) =
    val rightItem = join.getRightItem
    val (rightName, right, rightAliased, rightFields) = openedChecked(chain, rightItem, tables)
    val (pushed, pending) =
      if push then partitionPushed(chain, rest, rightName, rightFields) else (Nil, rest)
    val (equation, filters) = splitOn(join)
    val linked = linkOn(
      chain,
      join,
      rightName,
      right,
      rightAliased,
      rightFields,
      equation,
      filters ::: pushed,
    )
    (linked, pending)

  /** One where-clause equality becomes the inner join. The right key is still dropped. */
  private def comma(
      chain: Chain,
      join: Join,
      tables: Map[String, Dataset[Row]],
      rightItem: FromItem,
      rest: List[Expression],
  ): (Chain, List[Expression]) =
    rightItem match
      case lateral: LateralSubSelect if SqlLateral.seesOuter(chain.frame, lateral) =>
        val joined = SqlLateral.rewrite(chain.frame, lateral)
        if chain.sides.exists(side => side.name.equalsIgnoreCase(joined.rightName)) then
          throw ScarletFailure.user(s"table ${joined.rightName} is already joined")
        val next = Chain(
          chain.frame.copy(
            rows = joined.rows,
            names = chain.frame.names + joined.rightName,
            keptKeys = chain.frame.keptKeys ++ joined.kept.toList,
          ),
          chain.sides :+ Side(joined.rightName, joined.rightOrdinals, false),
        )
        (next, rest)
      case _ =>
        commaOpened(chain, join, tables, rightItem, rest)

  private def commaOpened(
      chain: Chain,
      join: Join,
      tables: Map[String, Dataset[Row]],
      rightItem: FromItem,
      rest: List[Expression],
  ): (Chain, List[Expression]) =
    val (rightName, right, rightAliased, rightFields) = openedChecked(chain, rightItem, tables)
    val (pushed, pending) = partitionPushed(chain, rest, rightName, rightFields)
    val links = pending.zipWithIndex.filter { (part, _) =>
      linksTables(part, chain, rightName, rightFields)
    }
    val shared =
      if links.nonEmpty then None else sharedEquality(pending, chain, rightName, rightFields)
    if links.isEmpty && shared.isEmpty then SqlConvert.unsupported(join)
    val (equation, kept) = shared match
      case Some(split) => split
      case None =>
        val chosen = links match
          case Nil => SqlConvert.unsupported(join)
          case head :: tail =>
            tail.foldLeft(head) { (best, candidate) =>
              val bestRank = linkRank(best._1, chain, rightName, rightFields)
              val rank = linkRank(candidate._1, chain, rightName, rightFields)
              val tighter = rank > bestRank || (rank == bestRank && candidate._2 < best._2)
              if tighter then candidate else best
            }
        val equation =
          pending.lift(chosen._2).flatMap(equationOf).getOrElse(SqlConvert.unsupported(join))
        (equation, pending.patch(chosen._2, Nil, 1))
    (
      linkOn(chain, join, rightName, right, rightAliased, rightFields, equation, pushed),
      kept,
    )

  private def linkOn(
      chain: Chain,
      join: Join,
      rightName: String,
      right: Dataset[Row],
      rightAliased: Boolean,
      rightFields: Vector[ColumnField],
      equation: EqualsTo,
      filters: List[Expression],
  ): Chain =
    val (leftKey, rightKey) = equiKeys(equation, chain, rightName, rightFields)
    val leftFields = SqlConvert.fieldsOf(chain.frame.rows)
    val leftKind = leftFields.lift(leftKey).map(_.kind).getOrElse(SqlConvert.unsupported(equation))
    val rightField = rightFields.lift(rightKey).getOrElse(SqlConvert.unsupported(equation))
    val rightKind = rightField.kind
    requireJoinKey(leftKind, rightKind)
    val outer = join.isLeft || join.isOuter
    val (leftFrame, rightRows) = narrow(chain, right, rightName, rightFields, filters, outer)
    val joined =
      if (outer) then leftFrame.rows.leftJoinColumns(rightRows, leftKey, rightKey)
      else leftFrame.rows.joinColumns(rightRows, leftKey, rightKey)
    val width = leftFields.size
    val rightOrdinals =
      rightFields.indices
        .filter(index => index != rightKey)
        .zipWithIndex
        .map { case (_, pos) =>
          width + pos
        }
        .toVector
    val survived =
      if outer then leftFrame.keptKeys
      else leftFrame.keptKeys :+ (rightName, rightField.name, leftKey)
    Chain(
      SqlConvert.Frame(
        joined,
        leftFrame.next,
        leftFrame.names + rightName,
        leftFrame.tables,
        keptKeys = survived,
      ),
      notedSides(chain, rightName, rightFields, filters) :+ Side(
        rightName,
        rightOrdinals,
        rightAliased,
        filtered = filters.exists { part =>
          sideOf(part, chain, rightName, rightFields).contains(false)
        },
      ),
    )

  /** `opened` plus the already-joined name check, with the right fields. */
  private def openedChecked(
      chain: Chain,
      rightItem: FromItem,
      tables: Map[String, Dataset[Row]],
  ): (String, Dataset[Row], Boolean, Vector[ColumnField]) =
    val (rightName, right, rightAliased) = opened(rightItem, tables)
    if chain.sides.exists(side => side.name.equalsIgnoreCase(rightName)) then
      throw ScarletFailure.user(s"table $rightName is already joined")
    (rightName, right, rightAliased, SqlConvert.fieldsOf(right))

  /** The pushed one-sided conjuncts, then the rest. */
  private def partitionPushed(
      chain: Chain,
      rest: List[Expression],
      rightName: String,
      rightFields: Vector[ColumnField],
  ): (List[Expression], List[Expression]) =
    rest.partition(part => pushSide(part, chain, rightName, rightFields).isDefined)

  /** A table name, a table alias, a parenthesized select under its alias, or a VALUES list. */
  private def opened(
      item: FromItem,
      tables: Map[String, Dataset[Row]],
  ): (String, Dataset[Row], Boolean) = item match
    case derived: ParenthesedSelect =>
      val (name, rows) = SqlDerived.open(derived, tables)
      (name, rows, false)
    case values: Values =>
      val (name, rows) = valuesOf(values, values.getAlias)
      (name, rows, false)
    case par: ParenthesedFromItem =>
      par.getFromItem match
        case values: Values =>
          val (name, rows) = valuesOf(values, par.getAlias)
          (name, rows, false)
        case _ =>
          val found = SqlConvert.relation(item)
          (found.name, SqlConvert.resolve(tables, found.stored), found.aliased)
    case _ =>
      val found = SqlConvert.relation(item)
      (found.name, SqlConvert.resolve(tables, found.stored), found.aliased)

  /** A literal VALUES list, widened per column across rows. An alias renames the output. */
  private def valuesOf(values: Values, alias: Alias): (String, Dataset[Row]) =
    val name =
      Option(alias).flatMap(a => Option(a.getName)).filter(_.nonEmpty).getOrElse("values")
    val rawRows =
      Option(values.getExpressions).map(_.asScala.toVector).getOrElse(Vector.empty[Expression])
    if rawRows.isEmpty then SqlConvert.unsupported(values)
    val cellsRows = rawRows.map {
      case list: ExpressionList[?] => list.asScala.toVector.map(valueCell)
      case other => SqlConvert.unsupported(other)
    }
    val width = cellsRows.headOption.map(_.size).getOrElse(0)
    if width == 0 || cellsRows.exists(_.size != width) then
      throw ScarletFailure.user("values rows must all have the same width")
    val columns = (0 until width).map { index =>
      kindOf(cellsRows.flatMap(row => row.lift(index).flatten))
    }.toVector
    val inputs = columns.zipWithIndex.map { (kind, index) =>
      val cells = cellsRows.map { row =>
        row.lift(index).flatten.map(widenCell(_, kind)).getOrElse(Cell.Null)
      }
      WideInput.ofCells(ColumnField(s"col$index", kind), cells)
    }
    (name, renameValues(ofColumns(inputs), alias))

  /** A literal cell. Anything computed stays refused. */
  private def valueCell(expr: Expression): Option[ColumnLiteral] = expr match
    case _: NullValue => None
    case value: LongValue => Some(SqlExpr.intLiteral(value.getValue))
    case value: DoubleValue => Some(DecimalLiteral.parse(value.toString))
    case value: StringValue =>
      val text = value.getValue
      if text == null then SqlConvert.unsupported(value) else Some(ColumnLiteral.Utf8(text))
    case value: BooleanValue => Some(ColumnLiteral.Bool(value.getValue))
    case signed: SignedExpression if signed.getSign == '-' || signed.getSign == '+' =>
      signed.getExpression match
        case inner: LongValue =>
          if signed.getSign == '-' then Some(SqlExpr.intLiteral(-inner.getValue))
          else Some(SqlExpr.intLiteral(inner.getValue))
        case inner: DoubleValue =>
          val parsed = DecimalLiteral.parse(inner.toString)
          if signed.getSign == '-' then Some(DecimalLiteral.negate(parsed)) else Some(parsed)
        case other => SqlConvert.unsupported(other)
    case other => SqlConvert.unsupported(other)

  private def kindOf(literals: Vector[ColumnLiteral]): ColumnKind =
    if literals.isEmpty then ColumnKind.Utf8
    else if literals.forall(isNumeric) then
      if literals.exists(isDecimal) then
        val scale =
          literals.collect { case ColumnLiteral.Decimal(_, s, _) => s }.foldLeft(0)(math.max)
        val precision = literals
          .map {
            case ColumnLiteral.Decimal(p, _, _) => p
            case ColumnLiteral.Int32(v) => digits(v.toLong) + scale
            case ColumnLiteral.Int64(v) => digits(v) + scale
            case _ => scale
          }
          .foldLeft(0)(math.max)
        ColumnKind.Decimal(precision, scale)
      else if literals.exists { case ColumnLiteral.Int64(_) => true; case _ => false } then
        ColumnKind.Int64
      else ColumnKind.Int32
    else if literals.forall { case _: ColumnLiteral.Utf8 => true; case _ => false } then
      ColumnKind.Utf8
    else if literals.forall { case _: ColumnLiteral.Bool => true; case _ => false } then
      ColumnKind.Bool
    else throw ScarletFailure.user("values rows mix kinds in one column")

  private def isNumeric(literal: ColumnLiteral): Boolean = literal match
    case _: ColumnLiteral.Int32 | _: ColumnLiteral.Int64 | _: ColumnLiteral.Decimal => true
    case _ => false

  private def isDecimal(literal: ColumnLiteral): Boolean = literal match
    case _: ColumnLiteral.Decimal => true
    case _ => false

  private def digits(value: Long): Int = value.toString.replaceFirst("^-", "").length

  private def widenCell(literal: ColumnLiteral, kind: ColumnKind): Cell = kind match
    case ColumnKind.Int32 => Cell.Int32(intValue(literal).toInt)
    case ColumnKind.Int64 => Cell.Int64(intValue(literal))
    case ColumnKind.Decimal(precision, scale) =>
      Cell.Decimal(precision, scale, decimalAt(literal, precision, scale))
    case ColumnKind.Utf8 =>
      literal match
        case ColumnLiteral.Utf8(text) => Cell.Utf8(text)
        case _ => throw ScarletFailure.user("values rows mix kinds in one column")
    case ColumnKind.Bool =>
      literal match
        case ColumnLiteral.Bool(flag) => Cell.Bool(flag)
        case _ => throw ScarletFailure.user("values rows mix kinds in one column")
    case _ => throw ScarletFailure.user("values rows mix kinds in one column")

  private def intValue(literal: ColumnLiteral): Long = literal match
    case ColumnLiteral.Int32(value) => value.toLong
    case ColumnLiteral.Int64(value) => value
    case _ => throw ScarletFailure.user("values rows mix kinds in one column")

  private def decimalAt(literal: ColumnLiteral, precision: Int, scale: Int): Long =
    literal match
      case ColumnLiteral.Int32(value) => DecimalRules.fromLong(value.toLong, precision, scale)
      case ColumnLiteral.Int64(value) => DecimalRules.fromLong(value, precision, scale)
      case ColumnLiteral.Decimal(_, sourceScale, unscaled) =>
        if sourceScale == scale then
          if DecimalRules.fits(unscaled, precision) then unscaled
          else
            throw ScarletFailure.user(s"values decimal does not fit decimal($precision, $scale)")
        else if sourceScale < scale then
          val widened = unscaled * DecimalRules.pow10(scale - sourceScale)
          if DecimalRules.fits(widened, precision) then widened
          else
            throw ScarletFailure.user(s"values decimal does not fit decimal($precision, $scale)")
        else throw ScarletFailure.user("values decimal does not fit the widened scale")
      case _ => throw ScarletFailure.user("values rows mix kinds in one column")

  /** An alias column list must match the values width. The same names stay as they are. */
  private def renameValues(
      rows: Dataset[Row],
      alias: Alias,
  ): Dataset[Row] =
    val listed = Option(alias).flatMap(a => Option(a.getAliasColumns))
    val columns = listed.map(_.asScala.toVector).getOrElse(Vector.empty[Alias.AliasColumn])
    if columns.isEmpty then rows
    else
      val fields = SqlConvert.fieldsOf(rows)
      if columns.size != fields.size then
        throw ScarletFailure.user("the values alias names a different width")
      val spec = columns.zipWithIndex.map { (column, index) =>
        val renamed = column.name
        if renamed == null || renamed.isEmpty then SqlConvert.unsupported(alias)
        else (index, renamed)
      }
      val same = spec.zipWithIndex.forall { case ((ordinal, renamed), index) =>
        ordinal == index && fields.lift(index).exists(_.name.equalsIgnoreCase(renamed))
      }
      if same then rows else rows.projectColumns(spec)

  /** One equality is the join key. Every other conjunct has to name one side. */
  private def splitOn(join: Join): (EqualsTo, List[Expression]) =
    val onExpressions = join.getOnExpressions
    val onExpression =
      if onExpressions == null || onExpressions.isEmpty then SqlConvert.unsupported(join)
      else onExpressions.iterator.next()
    val parts = conjuncts(onExpression)
    val equations = parts.collect { case eq: EqualsTo => eq }
    val filters = parts.flatMap {
      case _: EqualsTo => Nil
      case other => List(other)
    }
    equations match
      case one :: Nil => (one, filters)
      case _ => SqlConvert.unsupported(join)

  /**
   * Filter each one-sided conjunct before the join. The schema stays the same width, so the key
   * ordinals still address the same columns.
   */
  private def narrow(
      chain: Chain,
      right: Dataset[Row],
      rightName: String,
      rightFields: Vector[ColumnField],
      filters: List[Expression],
      outer: Boolean,
  ): (SqlConvert.Frame, Dataset[Row]) =
    val (leftRev, rightRev) =
      filters.foldLeft((List.empty[Expression], List.empty[Expression])) { (state, part) =>
        val (lefts, rights) = state
        sideOf(part, chain, rightName, rightFields) match
          case Some(true) if outer =>
            throw ScarletFailure.user("a left join filter must name the right side")
          case Some(true) => (part :: lefts, rights)
          case Some(false) => (lefts, part :: rights)
          case None =>
            throw ScarletFailure.unsupported("JOIN is not supported")
      }
    val leftFrame = applyFilters(chain.frame, leftRev.reverse)
    val rightFrame = applyFilters(
      SqlConvert.Frame(right, 0, Set(rightName), chain.frame.tables),
      rightRev.reverse,
    )
    (leftFrame, rightFrame.rows)

  private def applyFilters(
      frame: SqlConvert.Frame,
      filters: List[Expression],
  ): SqlConvert.Frame =
    filters.foldLeft(frame) { (current, part) =>
      val next = SqlPred.predicate(part, current)
      if SqlConvert.fieldsOf(next.rows).size != SqlConvert.fieldsOf(current.rows).size then
        SqlConvert.unsupported(part)
      else next
    }

  /** 1 when the left key sits on an input that already had a one-sided filter. */
  private def linkRank(
      part: Expression,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): Int =
    equationOf(part) match
      case Some(equation) =>
        val (leftKey, _) = equiKeys(equation, chain, rightName, rightFields)
        val filtered = chain.sides.exists { side =>
          side.filtered && side.ordinals.contains(leftKey)
        }
        if filtered then 1 else 0
      case None => 0

  /** Inputs whose columns a pushed left filter names, so a later key can prefer them. */
  private def notedSides(
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
      filters: List[Expression],
  ): Vector[Side] =
    val touched = filters.flatMap { part =>
      if sideOf(part, chain, rightName, rightFields).contains(true) then
        columnsIn(part).flatMap { column =>
          locate(column, chain, rightName, rightFields).collect { case (true, ordinal) =>
            ordinal
          }
        }
      else Nil
    }.toSet
    if touched.isEmpty then chain.sides
    else
      chain.sides.map { side =>
        if side.ordinals.exists(touched.contains) then side.copy(filtered = true) else side
      }

  /** The surviving left ordinal of a right key an earlier inner join dropped. */
  private def keptPlace(chain: Chain, column: Column): Option[Int] =
    val name = column.getColumnName
    if name == null then None
    else
      val wanted = qualifier(column)
      val hits = chain.frame.keptKeys.flatMap { (side, columnName, ordinal) =>
        val named = columnName.equalsIgnoreCase(name)
        val sided = wanted.forall(label => side.equalsIgnoreCase(label))
        if named && sided then Some(ordinal) else None
      }
      hits match
        case Vector(ordinal) => Some(ordinal)
        case _ => None

  /**
   * A column compared with a column, an OR, or a subquery stays above the join. Pushing it would
   * add a column or run the subquery before the join. A one-sided column filter may move below.
   */
  private def plainFilter(expr: Expression): Boolean =
    if expr == null then true
    else
      SqlConvert.unwrap(expr) match
        case _: OrExpression => false
        case _: Select => false
        case _: ExistsExpression => false
        case between: Between =>
          plainFilter(between.getLeftExpression) &&
          plainFilter(between.getBetweenExpressionStart) &&
          plainFilter(between.getBetweenExpressionEnd)
        case binary: BinaryExpression =>
          val left = SqlConvert.unwrap(binary.getLeftExpression)
          val right = SqlConvert.unwrap(binary.getRightExpression)
          val columns = left.isInstanceOf[Column] && right.isInstanceOf[Column]
          !columns && plainFilter(left) && plainFilter(right)
        case in: InExpression =>
          val right = in.getRightExpression
          (right == null || plainFilter(right)) && plainFilter(in.getLeftExpression)
        case not: NotExpression => plainFilter(not.getExpression)
        case _ => true

  /**
   * Some(true) when every column is already joined. Some(false) when every column is on the table
   * about to join. A later table, a join equality, or an empty expression stays unpushed.
   */
  private def pushSide(
      expr: Expression,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): Option[Boolean] =
    val columns = columnsIn(expr)
    if columns.isEmpty || !plainFilter(expr) then None
    else
      val places = columns.map(column => placed(column, chain, rightName, rightFields))
      if places.exists(_.isEmpty) then None else uniform(places.flatten.map(_._1))

  /** Some(true) is the left input. Some(false) is the right input. */
  private def sideOf(
      expr: Expression,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): Option[Boolean] =
    val columns = columnsIn(expr)
    if columns.isEmpty then None
    else
      val onLeft = columns.map { column =>
        locate(column, chain, rightName, rightFields) match
          case Some((left, _)) => left
          case None => false
      }
      uniform(onLeft)

  /** Some(true) when every flag is true, Some(false) when every flag is false, else None. */
  private def uniform(flags: Iterable[Boolean]): Option[Boolean] =
    if flags.forall(identity) then Some(true)
    else if flags.forall(flag => !flag) then Some(false)
    else None

  private def equiKeys(
      eq: EqualsTo,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): (Int, Int) =
    val leftExpr = SqlConvert.unwrap(eq.getLeftExpression)
    val rightExpr = SqlConvert.unwrap(eq.getRightExpression)
    (leftExpr, rightExpr) match
      case (leftColumn: Column, rightColumn: Column) =>
        val leftPlace = locate(leftColumn, chain, rightName, rightFields)
        val rightPlace = locate(rightColumn, chain, rightName, rightFields)
        (leftPlace, rightPlace) match
          case (Some((true, leftKey)), Some((false, rightKey))) => (leftKey, rightKey)
          case (Some((false, rightKey)), Some((true, leftKey))) => (leftKey, rightKey)
          case _ => SqlConvert.unsupported(eq)
      case _ => SqlConvert.unsupported(eq)

  /** True means the column is on the accumulated left input. */
  private def locate(
      column: Column,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): Option[(Boolean, Int)] =
    qualifier(column) match
      case Some(name) if name.equalsIgnoreCase(rightName) =>
        Some((false, ordinalIn(rightFields, column)))
      case Some(name) =>
        chain.sides.find(side => side.name.equalsIgnoreCase(name)) match
          case Some(side) =>
            val columnName = column.getColumnName
            val live = if columnName == null then None else ordinalNamed(chain, side, columnName)
            live.orElse(keptPlace(chain, column)) match
              case Some(ordinal) => Some((true, ordinal))
              case None => Some((true, ordinalOn(chain, side, column)))
          case None => SqlConvert.unsupported(column)
      case None =>
        val name = column.getColumnName
        if name == null then SqlConvert.unsupported(column)
        else
          val leftHits = chain.sides.flatMap { side =>
            ordinalNamed(chain, side, name).map(ordinal => (true, ordinal))
          }
          val rightHit = rightFields.zipWithIndex.collectFirst {
            case (field, ordinal) if field.name.equalsIgnoreCase(name) => (false, ordinal)
          }
          val hits = leftHits ++ rightHit.toList
          hits match
            case Vector((onLeft, ordinal)) => Some((onLeft, ordinal))
            case more if more.size > 1 =>
              throw ScarletFailure.user(s"column $name is on both sides of the join")
            case _ =>
              keptPlace(chain, column) match
                case Some(ordinal) => Some((true, ordinal))
                case None => throw ScarletFailure.user(s"column $name is not in the table")

  private def ordinalOn(chain: Chain, side: Side, column: Column): Int =
    val name = column.getColumnName
    if name == null then SqlConvert.unsupported(column)
    else
      ordinalNamed(chain, side, name).getOrElse(
        throw ScarletFailure.user(s"column $name is not in the table"),
      )

  private def ordinalNamed(chain: Chain, side: Side, name: String): Option[Int] =
    val fields = SqlConvert.fieldsOf(chain.frame.rows)
    side.ordinals.find { ordinal =>
      fields.lift(ordinal).exists(field => field.name.equalsIgnoreCase(name))
    }

  private def ordinalIn(fields: Vector[ColumnField], column: Column): Int =
    val name = column.getColumnName
    val found = fields.indexWhere(field => field.name.equalsIgnoreCase(name))
    if found < 0 then throw ScarletFailure.user(s"column $name is not in the table")
    else found

  private[sql] def hasJoins(plain: PlainSelect): Boolean =
    val joins = plain.getJoins
    joins != null && !joins.isEmpty

  private[sql] def joinKey(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Decimal(_, _) | ColumnKind.Date |
        ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      true
    case _ => false

  private[sql] def requireJoinKey(leftKind: ColumnKind, rightKind: ColumnKind): Unit =
    if !joinKey(leftKind) || !joinKey(rightKind) then
      throw ScarletFailure.user(
        "a join key must be an int, a long, a decimal, a date, a timestamp, a time, " +
          s"a binary, or a uuid, found $leftKind and $rightKind",
      )

  /**
   * Exists keeps each outer row whose key is in the inner rows. The inner key is one group, so a
   * repeated match does not multiply the outer row. One `<>` of another outer column uses the
   * distinct inner values and still emits each outer row once.
   */
  private[sql] def existsFrame(
      exists: ExistsExpression,
      frame: SqlConvert.Frame,
      negated: Boolean,
  ): SqlConvert.Frame =
    val reject = exists.isNot != negated
    val right = exists.getRightExpression
    if right == null then SqlConvert.unsupported(exists)
    val plain = SqlConvert.unwrap(right) match
      case select: ParenthesedSelect =>
        val body = select.getPlainSelect
        if body == null then SqlConvert.unsupported(select) else body
      case other => SqlConvert.unsupported(other)
    if plain.getDistinct != null then SqlConvert.unsupported(plain.getDistinct)
    val joins = plain.getJoins
    if joins != null && !joins.isEmpty then SqlConvert.unsupported(joins.get(0))
    if plain.getGroupBy != null then SqlConvert.unsupported(plain.getGroupBy)
    if plain.getHaving != null then SqlConvert.unsupported(plain.getHaving)
    val ordering = plain.getOrderByElements
    if ordering != null && !ordering.isEmpty then SqlConvert.unsupported(ordering.get(0))
    if plain.getLimit != null then SqlConvert.unsupported(plain.getLimit)
    val from = plain.getFromItem
    if from == null then SqlConvert.unsupported(plain)
    val inner = SqlConvert.bind(frame.tables, from)
    if SqlConvert.itemsOf(plain).exists(item => SqlConvert.aggregate(item).isDefined) then
      throw ScarletFailure.user("exists does not aggregate")
    val where = plain.getWhere
    if where == null then throw ScarletFailure.user("exists needs one outer column")
    val (links, local, extra) = SqlExists.split(where, frame, inner)
    val (outerKey, innerKey) = links match
      case Vector((outerOrdinal, innerOrdinal)) => (outerOrdinal, innerOrdinal)
      case _ => throw ScarletFailure.user("exists needs one outer column")
    val leftKind = SqlConvert.kindAt(frame, outerKey)
    val rightKind = SqlConvert.kindAt(inner, innerKey)
    requireJoinKey(leftKind, rightKind)
    val filtered = local.foldLeft(inner) { (current, part) =>
      if SqlSubquery.nested(part) then
        throw ScarletFailure.unsupported("a nested subquery is not supported")
      SqlPred.predicate(part, current)
    }
    extra match
      case Some((outerValue, innerValue)) =>
        SqlExists.keep(frame, filtered, outerKey, innerKey, outerValue, innerValue, reject)
      case None =>
        val keyName = SqlConvert.schema(inner).lift(innerKey).map(_.name).getOrElse("k")
        val grouped = SqlRel.groupOne(filtered.rows, innerKey, innerKey)
        if reject then
          val countName = if keyName.equalsIgnoreCase("partner") then "matched" else "partner"
          val built = SqlRel.project(grouped, Vector((0, keyName), (1, countName)))
          SqlSubquery.unmatched(frame, built, outerKey, keepNullOuter = true)
        else
          val built = SqlRel.project(grouped, Vector((0, keyName)))
          frame.copy(rows = frame.rows.joinColumns(built, outerKey, 0))

  private[sql] def conjuncts(expr: Expression): List[Expression] = SqlConvert.unwrap(expr) match
    case and: AndExpression =>
      conjuncts(and.getLeftExpression) ++ conjuncts(and.getRightExpression)
    case in: InExpression =>
      val right = in.getRightExpression
      if right == null then List(in)
      else
        val (head, tail) = peel(right)
        if tail.isEmpty then List(in) else copied(in, head) :: tail.flatMap(conjuncts)
    case other => List(other)

  /** AND beside a membership is the next conjunct. The list or the subquery stays inside. */
  private def peel(expr: Expression): (Expression, List[Expression]) =
    SqlConvert.unwrap(expr) match
      case and: AndExpression =>
        val (head, earlier) = peel(and.getLeftExpression)
        val right = and.getRightExpression
        val more = if right == null then Nil else List(right)
        (head, earlier ++ more)
      case other => (other, Nil)

  private def copied(in: InExpression, right: Expression): InExpression =
    val kept = new InExpression(in.getLeftExpression, right)
    kept.setNot(in.isNot)
    kept.setGlobal(in.isGlobal)
    kept.setOldOracleJoinSyntax(in.getOldOracleJoinSyntax)
    kept

  private def sameList(left: List[Expression], right: List[Expression]): Boolean =
    left.corresponds(right)((one, other) => one eq other)

  private def combineWith(
      parts: List[Expression],
      join: (Expression, Expression) => Expression,
  ): Option[Expression] = parts match
    case Nil => None
    case one :: Nil => Some(one)
    case head :: tail => Some(tail.foldLeft(head: Expression)(join))

  private def combine(parts: List[Expression]): Option[Expression] =
    combineWith(parts, (left, right) => new AndExpression(left, right))

  private def combineOr(parts: List[Expression]): Option[Expression] =
    combineWith(parts, (left, right) => new OrExpression(left, right))

  /**
   * One OR, and only one, whose every arm contains the same equality into this table. That
   * equality is the join key. Each arm keeps its other predicates.
   */
  private def sharedEquality(
      rest: List[Expression],
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): Option[(EqualsTo, List[Expression])] =
    val hits = rest.zipWithIndex.flatMap { (part, index) =>
      factorOr(part, chain, rightName, rightFields).map(found => (index, found))
    }
    hits match
      case (index, (equation, reduced)) :: Nil =>
        Some((equation, rest.patch(index, List(reduced), 1)))
      case _ => None

  private def factorOr(
      expr: Expression,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): Option[(EqualsTo, Expression)] = SqlConvert.unwrap(expr) match
    case _: OrExpression =>
      val peeled = orArms(expr).map(arm => peelEquality(arm, chain, rightName, rightFields))
      if peeled.exists(_.isEmpty) then None else agree(peeled.flatten)
    case _ => None

  private def agree(pairs: List[(EqualsTo, Expression)]): Option[(EqualsTo, Expression)] =
    pairs match
      case (equation, _) :: tail if tail.forall((other, _) => sameEquation(equation, other)) =>
        combineOr(pairs.map { case (_, arm) => arm }).map(combined => (equation, combined))
      case _ => None

  private def peelEquality(
      arm: Expression,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): Option[(EqualsTo, Expression)] =
    val parts = conjuncts(arm)
    val found = parts.indexWhere(part => linksTables(part, chain, rightName, rightFields))
    parts.lift(found).flatMap(equationOf) match
      case Some(equation) =>
        parts.patch(found, Nil, 1) match
          case Nil => None
          case kept => combine(kept).map(combined => (equation, combined))
      case None => None

  private def orArms(expr: Expression): List[Expression] = SqlConvert.unwrap(expr) match
    case or: OrExpression =>
      orArms(or.getLeftExpression) ++ orArms(or.getRightExpression)
    case other => List(other)

  private def sameEquation(left: EqualsTo, right: EqualsTo): Boolean =
    (equationLabel(left), equationLabel(right)) match
      case (Some(first), Some(second)) => first.equalsIgnoreCase(second)
      case _ => false

  private def equationLabel(eq: EqualsTo): Option[String] =
    (SqlConvert.unwrap(eq.getLeftExpression), SqlConvert.unwrap(eq.getRightExpression)) match
      case (left: Column, right: Column) =>
        val first = columnLabel(left)
        val second = columnLabel(right)
        if first.compareToIgnoreCase(second) <= 0 then Some(s"$first=$second")
        else Some(s"$second=$first")
      case _ => None

  private def columnLabel(column: Column): String =
    val name = column.getColumnName
    val table = column.getTable
    val qualifier =
      if table == null || table.getName == null || table.getName.isEmpty then ""
      else table.getName
    val columnName = if name == null then "" else name
    s"${qualifier.toLowerCase(Locale.ROOT)}.${columnName.toLowerCase(Locale.ROOT)}"

  private def equationOf(part: Expression): Option[EqualsTo] = SqlConvert.unwrap(part) match
    case eq: EqualsTo => Some(eq)
    case _ => None

  /** True when the conjunct equates one accumulated column to one column of the new table. */
  private def linksTables(
      part: Expression,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): Boolean =
    equationOf(part) match
      case Some(eq) =>
        (SqlConvert.unwrap(eq.getLeftExpression), SqlConvert.unwrap(eq.getRightExpression)) match
          case (left: Column, right: Column) =>
            spans(left, right, chain, rightName, rightFields)
          case _ => false
      case None => false

  private def spans(
      left: Column,
      right: Column,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): Boolean =
    (
      placed(left, chain, rightName, rightFields),
      placed(right, chain, rightName, rightFields),
    ) match
      case (Some((true, _)), Some((false, _))) => true
      case (Some((false, _)), Some((true, _))) => true
      case _ => false

  /** Some(true, ordinal) is the accumulated left input. None is a later table or an ambiguity. */
  private def placed(
      column: Column,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): Option[(Boolean, Int)] =
    qualifier(column) match
      case Some(name) if name.equalsIgnoreCase(rightName) =>
        fieldOrdinal(rightFields, column.getColumnName).map(ordinal => (false, ordinal))
      case Some(name) =>
        chain.sides.find(side => side.name.equalsIgnoreCase(name)).flatMap { side =>
          val columnName = column.getColumnName
          if columnName == null then None
          else
            ordinalNamed(chain, side, columnName)
              .orElse(keptPlace(chain, column))
              .map(ordinal => (true, ordinal))
        }
      case None =>
        val name = column.getColumnName
        if name == null then None
        else
          val leftHits = chain.sides.flatMap { side =>
            ordinalNamed(chain, side, name).map(ordinal => (true, ordinal))
          }
          val rightHit = fieldOrdinal(rightFields, name).map(ordinal => (false, ordinal))
          (leftHits ++ rightHit.toList) match
            case Vector(one) => Some(one)
            case many if many.nonEmpty => None
            case _ => keptPlace(chain, column).map(ordinal => (true, ordinal))

  /** The non-empty qualifier written on `column`, when it has one. */
  private def qualifier(column: Column): Option[String] =
    Option(column.getTable).flatMap(table => Option(table.getName)).filter(_.nonEmpty)

  private def fieldOrdinal(fields: Vector[ColumnField], name: String): Option[Int] =
    if name == null then None
    else
      val found = fields.indexWhere(field => field.name.equalsIgnoreCase(name))
      if found < 0 then None else Some(found)

  /** Outer ordinal, then inner ordinal, when the equality is the exists key. */
  private[sql] def equiLink(
      expr: Expression,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): Option[(Int, Int)] =
    SqlConvert.unwrap(expr) match
      case eq: EqualsTo =>
        (SqlConvert.unwrap(eq.getLeftExpression), SqlConvert.unwrap(eq.getRightExpression)) match
          case (left: Column, right: Column) => linkColumns(left, right, outer, inner)
          case _ => None
      case _ => None

  private def linkColumns(
      left: Column,
      right: Column,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): Option[(Int, Int)] =
    val (leftOuter, leftInner) = scope(left, outer, inner)
    val (rightOuter, rightInner) = scope(right, outer, inner)
    (leftOuter, rightInner, rightOuter, leftInner) match
      case (Some(outerKey), Some(innerKey), None, None) => Some((outerKey, innerKey))
      case (None, None, Some(outerKey), Some(innerKey)) => Some((outerKey, innerKey))
      case _ =>
        val shared = (leftOuter.isDefined && leftInner.isDefined) ||
          (rightOuter.isDefined && rightInner.isDefined)
        if shared then
          val name = Option(left.getColumnName).getOrElse(right.getColumnName)
          throw ScarletFailure.user(s"column $name is on both sides of the exists")
        else None

  /**
   * A qualifier that names the inner from stays inner, even when the outer query uses that name.
   * An unqualified name that the inner schema has stays inner. The outer query's column of that
   * name is a different row.
   */
  private def scope(
      column: Column,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (Option[Int], Option[Int]) =
    val outerHit = owned(outer, column)
    val innerHit = owned(inner, column)
    qualifier(column) match
      case Some(name) if inFrame(inner, name) => (None, innerHit)
      case Some(name) if inFrame(outer, name) => (outerHit, None)
      case _ =>
        val name = column.getColumnName
        (inSchema(outer, name), inSchema(inner, name)) match
          case (_, true) => (None, innerHit)
          case (true, false) => (outerHit, None)
          case _ => (outerHit, innerHit)

  private def inSchema(frame: SqlConvert.Frame, name: String): Boolean =
    name != null &&
      SqlConvert.schema(frame).exists(field => field.name.equalsIgnoreCase(name))

  private def inFrame(frame: SqlConvert.Frame, name: String): Boolean =
    frame.names.exists(known => known.equalsIgnoreCase(name))

  private[sql] def mentionsOuter(expr: Expression, outer: SqlConvert.Frame): Boolean =
    columnsIn(expr).exists(column => owned(outer, column).isDefined)

  /**
   * An extra outer reference. A column the inner from can resolve stays inner, including an
   * unqualified name that the outer query also has.
   */
  private[sql] def mentionsOuter(
      expr: Expression,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): Boolean =
    columnsIn(expr).exists { column =>
      owned(inner, column).isEmpty && owned(outer, column).isDefined
    }

  /** The message a correlated subquery that cannot be linked refuses with. */
  private[sql] val correlationRefused: String = "a correlated subquery is not supported"

  /**
   * Splits one correlation where-clause into its single equi-link and the predicates that stay. A
   * second link or a non-equi outer reference refuses with [[correlationRefused]].
   */
  private[sql] def correlationLink(
      where: Expression,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (Int, Int, Vector[Expression]) =
    val parts = if where == null then Nil else conjuncts(where)
    val (link, local) =
      parts.foldLeft((Option.empty[(Int, Int)], Vector.empty[Expression])) {
        case ((found, rest), part) =>
          equiLink(part, outer, inner) match
            case Some(pair) =>
              if found.isDefined then throw ScarletFailure.unsupported(correlationRefused)
              (Some(pair), rest)
            case None if mentionsOuter(part, outer, inner) =>
              throw ScarletFailure.unsupported(correlationRefused)
            case None =>
              (found, rest :+ part)
      }
    link match
      case Some((outerKey, innerKey)) => (outerKey, innerKey, local)
      case None => throw ScarletFailure.unsupported(correlationRefused)

  private[sql] def columnsIn(expr: Expression): List[Column] =
    if expr == null then Nil
    else
      SqlConvert.unwrap(expr) match
        case column: Column => List(column)
        case function: Function => SqlSubstring.expressions(function).flatMap(columnsIn)
        case trim: TrimFunction => SqlString.inputs(trim).flatMap(columnsIn)
        case casted: CastExpression => columnsIn(casted.getLeftExpression)
        case extract: ExtractExpression => columnsIn(extract.getExpression)
        case signed: SignedExpression => columnsIn(signed.getExpression)
        case choice: CaseExpression =>
          val clauses = choice.getWhenClauses
          columnsIn(choice.getSwitchExpression) ++ columnsIn(choice.getElseExpression) ++
            (if clauses == null then Nil else clauses.asScala.toList.flatMap(columnsIn))
        case when: WhenClause =>
          columnsIn(when.getWhenExpression) ++ columnsIn(when.getThenExpression)
        case between: Between =>
          columnsIn(between.getLeftExpression) ++
            columnsIn(between.getBetweenExpressionStart) ++
            columnsIn(between.getBetweenExpressionEnd)
        case included: InExpression =>
          columnsIn(included.getLeftExpression) ++ columnsIn(included.getRightExpression)
        case binary: BinaryExpression =>
          columnsIn(binary.getLeftExpression) ++ columnsIn(binary.getRightExpression)
        case not: NotExpression => columnsIn(not.getExpression)
        case _ => Nil

  private[sql] def owned(frame: SqlConvert.Frame, column: Column): Option[Int] =
    val name = column.getColumnName
    if name == null then None
    else if frame.scopes.nonEmpty then scoped(frame, column, name)
    else
      val qualifier = Option(column.getTable).flatMap(t => Option(t.getName))
      if qualifier.exists(q => !frame.names.exists(known => known.equalsIgnoreCase(q))) then None
      else
        val found = SqlConvert.schema(frame).indexWhere(field => field.name.equalsIgnoreCase(name))
        if found >= 0 then Some(found) else keptHit(frame, column, name)

  /** One alias makes each input's columns distinct. An unqualified tie names the join. */
  private def scoped(
      frame: SqlConvert.Frame,
      column: Column,
      name: String,
  ): Option[Int] =
    val fields = SqlConvert.schema(frame)
    def at(ordinals: Vector[Int]): Option[Int] =
      ordinals.find { ordinal =>
        fields.lift(ordinal).exists(field => field.name.equalsIgnoreCase(name))
      }
    qualifier(column) match
      case Some(qualifier) =>
        frame.scopes.find((side, _) => side.equalsIgnoreCase(qualifier)) match
          case Some((_, ordinals)) => at(ordinals).orElse(keptHit(frame, column, name))
          case None => None
      case None =>
        val hits =
          (frame.scopes.flatMap((_, ordinals) => at(ordinals)) ++ keptNames(frame, name)).distinct
        hits match
          case Vector(one) => Some(one)
          case more if more.size > 1 =>
            throw ScarletFailure.user(s"column $name is on both sides of the join")
          case _ => None

  /** The surviving left key for an inner join's dropped right key. */
  private[sql] def keptHit(
      frame: SqlConvert.Frame,
      column: Column,
      name: String,
  ): Option[Int] =
    val wanted = qualifier(column)
    val hits = frame.keptKeys.flatMap { (side, columnName, ordinal) =>
      val named = columnName.equalsIgnoreCase(name)
      val sided = wanted.forall(label => side.equalsIgnoreCase(label))
      if named && sided then Some(ordinal) else None
    }
    hits match
      case Vector(ordinal) => Some(ordinal)
      case many if many.size > 1 =>
        throw ScarletFailure.user(s"column $name is on both sides of the join")
      case _ => None

  private def keptNames(frame: SqlConvert.Frame, name: String): Vector[Int] =
    frame.keptKeys.flatMap { (_, columnName, ordinal) =>
      if columnName.equalsIgnoreCase(name) then Some(ordinal) else None
    }
