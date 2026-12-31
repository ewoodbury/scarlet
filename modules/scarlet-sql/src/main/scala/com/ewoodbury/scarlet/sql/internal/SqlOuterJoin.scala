package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.*
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.{FromItem, Join, ParenthesedSelect, PlainSelect}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Outer joins that give every column of both sides, the left ones first. The engine has a left
 * join that drops the right key. A right join is that one with the sides exchanged. A full join is
 * the left join, and then the right rows that match nothing.
 *
 * Keys are pairs at the same places of `leftKeys` and `rightKeys`, and a row matches when all of
 * them are equal.
 */
private[sql] object SqlOuterJoin:

  /** An inner join that keeps the right key too. */
  def inner(
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      leftKey: Int,
      rightKey: Int,
  ): Dataset[Row] =
    val dropped = SqlConvert.fieldsOf(rightRows).size
    SqlRel.join(leftRows, withKeyCopy(rightRows, rightKey), leftKey, dropped)

  def left(
      left: Dataset[Row],
      right: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
  ): Dataset[Row] =
    val copied = rightKeys.headOption.fold(right)(withKeyCopy(right, _))
    val dropped = SqlConvert.fieldsOf(right).size
    SqlRel.leftJoin(left, copied, leftKeys, dropped +: rightKeys.drop(1))

  def right(
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
  ): Dataset[Row] =
    val turned = left(rightRows, leftRows, rightKeys, leftKeys)
    val width = SqlConvert.fieldsOf(rightRows).size
    val (own, other) = SqlConvert.fieldsOf(turned).map(_.name).zipWithIndex.splitAt(width)
    SqlRel.project(turned, (other ++ own).map((name, at) => (at, name)))

  def full(
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
  ): Dataset[Row] =
    val matched = left(leftRows, rightRows, leftKeys, rightKeys)
    val turned = right(leftRows, rightRows, leftKeys, rightKeys)
    // A match has a left key, because null keys match nothing.
    val alone = leftKeys.headOption.fold(turned) { key =>
      val fields = SqlConvert.fieldsOf(turned)
      val flagged = SqlRel.compute(turned, ColumnExpr.IsNull(key), "unmatched#")
      val kept = SqlRel.filter(
        flagged,
        fields.size,
        ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
      )
      SqlRel.project(kept, fields.zipWithIndex.map((field, at) => (at, field.name)))
    }
    matched.union(alone)

  /**
   * The rows with a copy of the key where the key was, and the key itself last, under a name no
   * query can write. The join drops that one, and the copy is null on an unmatched row like the
   * columns beside it. The copy is a case, because a project may list a column only once.
   */
  def withKeyCopy(rows: Dataset[Row], key: Int): Dataset[Row] =
    val fields = SqlConvert.fieldsOf(rows)
    val name = fields.lift(key).map(_.name).getOrElse("")
    val absent = rows.compute(ColumnExpr.IsNull(key), s"$name#null")
    val copied =
      absent.compute(ColumnExpr.Case(fields.size, None, Some(key)), s"$name#copy")
    val spec = fields.zipWithIndex.map { (field, ordinal) =>
      (if ordinal == key then fields.size + 1 else ordinal, field.name)
    }
    SqlRel.project(copied, spec :+ (key, s"$name#key"))

/**
 * Comma joins that are not a bare column equated to a bare column.
 *
 * An expression on the new table is appended and becomes the right key, which the join drops. An
 * expression on both sides appends a key on each side, and the left key is dropped after the join.
 * An ungrouped aggregate is one row, so it can be attached without a predicate. A base table is
 * not that case.
 */
private[sql] object SqlCommaLink:

  /** A column appended on the left so the join can see it, then removed. */
  private[sql] val marker: String = "$comma"

  /** A comma join has no ON clause and is not outer, cross, semi, natural, or apply. */
  private[sql] def commaJoin(join: Join): Boolean =
    val expressions = join.getOnExpressions
    val missing = expressions == null || expressions.isEmpty
    missing && join.isSimple && join.getRightItem != null && !join.isRight && !join.isFull &&
    !join.isCross && !join.isSemi && !join.isNatural && !join.isApply

  private[sql] final case class Linked(
      equation: EqualsTo,
      kept: List[Expression],
      rows: Dataset[Row],
      fields: Vector[ColumnField],
      leftRows: Option[Dataset[Row]],
      leftKey: Option[Int],
  )

  def prepare(
      pending: List[Expression],
      rightName: String,
      right: Dataset[Row],
      left: SqlConvert.Frame,
      onLeft: Column => Boolean,
      onRight: Column => Boolean,
  ): Option[Linked] =
    val found = pending.zipWithIndex.flatMap { (part, index) =>
      attempt(part, rightName, right, left, onLeft, onRight).map(prepared => (prepared, index))
    }
    found match
      case (prepared, index) :: _ =>
        Some(prepared.copy(kept = pending.patch(index, Nil, 1)))
      case Nil => None

  /** Joins on `linked`, then drops a left key the expression append added. */
  def place(
      chain: SqlFrom.Chain,
      linked: Linked,
  )(
      joinWith: (SqlFrom.Chain, Dataset[Row], Vector[ColumnField], EqualsTo) => SqlFrom.Chain,
  ): SqlFrom.Chain =
    val base = (linked.leftRows, linked.leftKey) match
      case (Some(rows), Some(key)) =>
        chain.copy(
          frame = chain.frame.copy(rows = rows),
          sides = chain.sides :+ SqlFrom.Side(marker, Vector(key), true),
        )
      case _ => chain
    val joined = joinWith(base, linked.rows, linked.fields, linked.equation)
    linked.leftKey match
      case Some(key) => dropAppended(joined, key)
      case None => joined

  /** Attaches a one-row input. The constant keys used to pair the rows are not in the result. */
  def attach(
      chain: SqlFrom.Chain,
      rightName: String,
      rightAliased: Boolean,
      right: Dataset[Row],
  ): SqlFrom.Chain =
    val leftWidth = SqlConvert.fieldsOf(chain.frame.rows).size
    val rightWidth = SqlConvert.fieldsOf(right).size
    val leftKeyed =
      SqlRel.compute(chain.frame.rows, ColumnExpr.Lit(ColumnLiteral.Int32(1)), marker)
    val rightKeyed = SqlRel.compute(right, ColumnExpr.Lit(ColumnLiteral.Int32(1)), marker)
    val joined = SqlRel.join(leftKeyed, rightKeyed, leftWidth, rightWidth)
    val fields = SqlConvert.fieldsOf(joined)
    val spec = fields.zipWithIndex.collect {
      case (field, ordinal) if ordinal != leftWidth => (ordinal, field.name)
    }
    val rows = SqlRel.project(joined, spec)
    val ordinals = Vector.range(leftWidth, leftWidth + rightWidth)
    val sides = chain.sides :+ SqlFrom.Side(rightName, ordinals, rightAliased)
    chain.copy(
      frame = chain.frame.copy(
        rows = rows,
        names = chain.frame.names + rightName,
        scopes = sides.map(side => (side.name, side.ordinals)),
      ),
      sides = sides,
    )

  /** True when `item` is an ungrouped aggregate, which SQL defines as one row. */
  def oneRow(item: FromItem): Boolean =
    item match
      case select: ParenthesedSelect =>
        val plain = select.getPlainSelect
        plain != null && plain.getGroupBy == null && plain.getHaving == null &&
        plain.getLimit == null && aggregated(plain)
      case _ => false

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

  private def attempt(
      part: Expression,
      rightName: String,
      right: Dataset[Row],
      left: SqlConvert.Frame,
      onLeft: Column => Boolean,
      onRight: Column => Boolean,
  ): Option[Linked] =
    SqlConvert.unwrap(part) match
      case eq: EqualsTo =>
        val one = SqlConvert.unwrap(eq.getLeftExpression)
        val other = SqlConvert.unwrap(eq.getRightExpression)
        bind(one, other, rightName, right, onLeft, onRight)
          .orElse(bind(other, one, rightName, right, onLeft, onRight))
          .orElse(bindBoth(one, other, rightName, right, left, onLeft, onRight))
          .orElse(bindBoth(other, one, rightName, right, left, onLeft, onRight))
      case _ => None

  /** `bare` is one left column. `expr` mentions only the new table, and is not itself a column. */
  private def bind(
      bare: Expression,
      expr: Expression,
      rightName: String,
      right: Dataset[Row],
      onLeft: Column => Boolean,
      onRight: Column => Boolean,
  ): Option[Linked] =
    bare match
      case column: Column if onLeft(column) && sideOnly(expr, onRight) =>
        val before = SqlConvert.fieldsOf(right).size
        val frame = openSide(right, rightName)
        val (computed, ordinal) = SqlExpr.side(expr, frame)
        val (rows, fields, key) = onlyHelper(computed.rows, before, ordinal)
        fields.lift(key).map { field =>
          val helper = new Column(new Table(rightName), field.name)
          val equation = new EqualsTo()
          equation.setLeftExpression(column)
          equation.setRightExpression(helper)
          Linked(equation, Nil, rows, fields, None, None)
        }
      case _ => None

  /** Both sides are expressions. Each is appended, and the left key is dropped after the join. */
  private def bindBoth(
      leftExpr: Expression,
      rightExpr: Expression,
      rightName: String,
      right: Dataset[Row],
      left: SqlConvert.Frame,
      onLeft: Column => Boolean,
      onRight: Column => Boolean,
  ): Option[Linked] =
    if !sideOnly(leftExpr, onLeft) || !sideOnly(rightExpr, onRight) then None
    else
      val rightBefore = SqlConvert.fieldsOf(right).size
      val leftBefore = SqlConvert.fieldsOf(left.rows).size
      val rightFrame = openSide(right, rightName)
      val (rightComputed, rightOrdinal) = SqlExpr.side(rightExpr, rightFrame)
      val (leftComputed, leftOrdinal) = SqlExpr.side(leftExpr, openSide(left))
      val (rightTrimmed, _, rightAt) = onlyHelper(rightComputed.rows, rightBefore, rightOrdinal)
      val (leftTrimmed, _, leftAt) = onlyHelper(leftComputed.rows, leftBefore, leftOrdinal)
      val (rightRows, rightFields) = renamed(rightTrimmed, rightAt, "comma$right")
      val (leftRows, leftFields) = renamed(leftTrimmed, leftAt, "comma$left")
      for
        rightField <- rightFields.lift(rightAt)
        leftField <- leftFields.lift(leftAt)
      yield
        val equation = new EqualsTo()
        equation.setLeftExpression(new Column(leftField.name))
        equation.setRightExpression(new Column(new Table(rightName), rightField.name))
        Linked(equation, Nil, rightRows, rightFields, Some(leftRows), Some(leftAt))
      end for

  /**
   * Keeps the columns that were already there, plus the helper `side` appended. Intermediate
   * helpers would stay in the schema and the later select could not bind `e0`.
   */
  private def onlyHelper(
      rows: Dataset[Row],
      before: Int,
      ordinal: Int,
  ): (Dataset[Row], Vector[ColumnField], Int) =
    val fields = SqlConvert.fieldsOf(rows)
    if ordinal < before then (rows, fields, ordinal)
    else
      val kept = (0 until before).toList.flatMap { index =>
        fields.lift(index).map(field => (index, field.name))
      }
      val spec = kept ++ fields.lift(ordinal).toList.map(field => (ordinal, field.name))
      val projected = SqlRel.project(rows, spec.toVector)
      val after = SqlConvert.fieldsOf(projected)
      (projected, after, after.size - 1)

  /** The next helper is past every `eN` the schema already has. */
  private def openSide(rows: Dataset[Row], name: String): SqlConvert.Frame =
    val fields = SqlConvert.fieldsOf(rows)
    SqlConvert.Frame(rows, freeName(fields), Set(name), Map.empty)

  private def openSide(frame: SqlConvert.Frame): SqlConvert.Frame =
    frame.copy(next = freeName(SqlConvert.fieldsOf(frame.rows)))

  private def freeName(fields: Vector[ColumnField]): Int =
    val used = fields.flatMap(field => helperIndex(field.name))
    val floor = used.maxOption.map(_ + 1).getOrElse(0)
    Iterator.from(floor).find(index => !fields.exists(_.name == s"e$index")).getOrElse(floor)

  private def helperIndex(name: String): Option[Int] =
    if name.length > 1 && name.charAt(0) == 'e' && name.drop(1).forall(_.isDigit) then
      name.drop(1).toIntOption
    else None

  private def sideOnly(expr: Expression, onSide: Column => Boolean): Boolean =
    expr match
      case _: Column => false
      case _ =>
        val columns = columnsIn(expr)
        columns.nonEmpty && columns.forall(onSide)

  private def renamed(
      rows: Dataset[Row],
      ordinal: Int,
      name: String,
  ): (Dataset[Row], Vector[ColumnField]) =
    val fields = SqlConvert.fieldsOf(rows)
    val spec = fields.zipWithIndex.map { (field, index) =>
      (index, if index == ordinal then name else field.name)
    }
    val projected = SqlRel.project(rows, spec)
    (projected, SqlConvert.fieldsOf(projected))

  private def dropAppended(chain: SqlFrom.Chain, key: Int): SqlFrom.Chain =
    val fields = SqlConvert.fieldsOf(chain.frame.rows)
    val spec = fields.zipWithIndex.collect {
      case (field, ordinal) if ordinal != key => (ordinal, field.name)
    }
    def shift(ordinal: Int): Int = if ordinal > key then ordinal - 1 else ordinal
    val sides = chain.sides.collect {
      case side if side.name != marker => side.copy(ordinals = side.ordinals.map(shift))
    }
    val kept = chain.frame.keptKeys.collect {
      case (name, column, ordinal) if ordinal != key => (name, column, shift(ordinal))
    }
    chain.copy(
      frame = chain.frame.copy(
        rows = SqlRel.project(chain.frame.rows, spec),
        scopes = sides.map(side => (side.name, side.ordinals)),
        keptKeys = kept,
      ),
      sides = sides,
    )

  private def aggregated(plain: PlainSelect): Boolean =
    val items = plain.getSelectItems
    items != null && items.asScala.exists(item => SqlConvert.aggregate(item).isDefined)
