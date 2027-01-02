package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.Expression
import net.sf.jsqlparser.expression.operators.relational.EqualsTo
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.Join

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DecimalRules, JoinKey, ScarletFailure}

/**
 * A join equality whose sides each read one input, and at least one side is computed.
 *
 * The computed side becomes a hidden column under the join and an extra key. Plain column
 * equalities stay as they are. A pair whose kinds are not stored alike stays a filter: an inner
 * join checks it afterwards, and an outer join still refuses it. Null keys never match. An inner
 * join also keeps the predicate, because a unique primary key can build an index that ignores the
 * extra.
 */
private[sql] object SqlComputedKey:

  /** Widened inputs, extra key pairs, hidden names, and the predicates that were not keys. */
  private[sql] final case class Ready(
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      pairs: Vector[(Int, Int)],
      hidden: Vector[String],
      filters: List[Expression],
      absorbed: List[Expression],
  )

  /**
   * Computed equalities that cross the two inputs, then the rest. A bare column equated to a bare
   * column stays in the rest, so a plain key is unchanged.
   */
  def partition(
      parts: List[Expression],
      place: Column => Option[(Boolean, Int)],
  ): (List[Expression], List[Expression]) =
    parts.partition { part =>
      SqlConvert.unwrap(part) match
        case eq: EqualsTo => orient(eq, place).isDefined
        case _ => false
    }

  /** True when `part` is a computed equality of the outer row and the exists row. */
  def spansExists(
      part: Expression,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): Boolean =
    SqlConvert.unwrap(part) match
      case eq: EqualsTo if !SqlSubquery.nested(eq) =>
        val left = SqlConvert.unwrap(eq.getLeftExpression)
        val right = SqlConvert.unwrap(eq.getRightExpression)
        if left == null || right == null || bothColumns(left, right) then false
        else oriented(left, right, existsPlace(outer, inner)).isDefined
      case _ => false

  /**
   * Appends each computed exists equality that is stored alike. The new ordinals are added to
   * `links`. A pair that is not stored alike refuses, as a computed exists did before.
   */
  def bindExists(
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      parts: Vector[Expression],
      links: Vector[(Int, Int)],
  ): (Dataset[Row], SqlConvert.Frame, Vector[(Int, Int)]) =
    val lifted = lift(
      outer.rows,
      inner.rows,
      parts.toList,
      existsPlace(outer, inner),
      outer,
      inner,
    )
    if lifted.unconsumed.nonEmpty || lifted.pairs.isEmpty then
      throw ScarletFailure.user("exists needs one outer column")
    (lifted.leftRows, inner.copy(rows = lifted.rightRows), links ++ lifted.pairs)

  /**
   * Drops hidden key columns and reports where `ordinal` moved. No project when nothing is hidden.
   */
  def withoutHidden(frame: SqlConvert.Frame, ordinal: Int): (SqlConvert.Frame, Int) =
    val fields = SqlConvert.schema(frame)
    val spec = fields.zipWithIndex.collect {
      case (field, at) if !hiddenName(field.name) => (at, field.name)
    }
    if spec.sizeCompare(fields) == 0 then (frame, ordinal)
    else
      val shifted = fields.take(ordinal).count(field => !hiddenName(field.name))
      (frame.copy(rows = SqlRel.project(frame.rows, spec)), shifted)

  /**
   * Keys for an outer join whose ON clause has no bare column equality. None lets the caller
   * refuse the clause the way it does today.
   */
  def outerOnly(
      chain: SqlFrom.Chain,
      join: Join,
      rightName: String,
      right: Dataset[Row],
      rightAliased: Boolean,
      rightFields: Vector[ColumnField],
      parts: List[Expression],
      place: Column => Option[(Boolean, Int)],
  ): Option[SqlFrom.Chain] =
    val (taken, rest) = partition(parts, place)
    val crossing = rest.exists(part => SqlFrom.sideOf(part, chain, rightName, rightFields).isEmpty)
    if taken.isEmpty || crossing then None
    else
      val originalLeft = SqlConvert.fieldsOf(chain.frame.rows).size
      val originalRight = rightFields.size
      // The filters run first, so that no key is computed for a row that they drop.
      val (kept, keptRight) = SqlFrom.narrow(chain, right, rightName, rightFields, rest, join)
      val lifted = lift(
        kept.rows,
        keptRight,
        taken,
        place,
        kept,
        rightTemplate(keptRight, rightName, kept),
      )
      if lifted.pairs.isEmpty || lifted.unconsumed.nonEmpty then None
      else
        lifted.pairs match
          case (leftAt, rightAt) +: extra =>
            kindAt(lifted.leftRows, leftAt).zip(kindAt(lifted.rightRows, rightAt)).foreach {
              (leftKind, rightKind) => SqlFrom.requireJoinKey(leftKind, rightKind)
            }
            Some(
              outerChain(
                chain.copy(frame = kept),
                join,
                rightName,
                rightAliased,
                rightFields,
                rest,
                lifted,
                leftAt,
                rightAt,
                extra,
                originalLeft,
                originalRight,
              ),
            )
          case _ => None

  /** Column pairs, plus computed extras when the primary pair is stored alike after its cast. */
  def ready(
      outer: Boolean,
      left: SqlConvert.Frame,
      right: Dataset[Row],
      rightName: String,
      pool: List[Expression],
      leftKind: ColumnKind,
      rightKind: ColumnKind,
      place: Column => Option[(Boolean, Int)],
  ): Ready =
    if !castsTogether(leftKind, rightKind) || pool.isEmpty then
      Ready(left.rows, right, Vector.empty, Vector.empty, if outer then pool else Nil, Nil)
    else
      val lifted = lift(left.rows, right, pool, place, left, rightTemplate(right, rightName, left))
      val filtersNow = if outer then lifted.unconsumed else Nil
      Ready(
        lifted.leftRows,
        lifted.rightRows,
        lifted.pairs,
        lifted.hidden,
        filtersNow,
        lifted.absorbed,
      )

  /** True when an absorbed predicate reads the right key an inner join would drop. */
  def usesRightKey(
      parts: List[Expression],
      place: Column => Option[(Boolean, Int)],
      rightKey: Int,
  ): Boolean =
    parts.exists { part =>
      SqlCommaLink.columnsIn(part).exists { column =>
        place(column).exists { case (onLeft, ordinal) => !onLeft && ordinal == rightKey }
      }
    }

  /** The join, then the hidden columns removed. An empty extra list calls the join used today. */
  def present(
      outer: Boolean,
      copied: Boolean,
      full: Boolean,
      rightJoin: Boolean,
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
      pairs: Vector[(Int, Int)],
      hidden: Vector[String],
  ): Dataset[Row] =
    show(
      attach(outer, copied, full, rightJoin, leftRows, rightRows, leftKeys, rightKeys, pairs),
      hidden,
    )

  /** True when the two kinds still match after the cast an unlike primary key gets. */
  def castsTogether(left: ColumnKind, right: ColumnKind): Boolean =
    JoinKey.together(promoted(left, right), promoted(right, left))

  /** The column pairs of this join. An outer join needs every bare pair stored alike. */
  def columnPairs(
      outer: Boolean,
      leftKey: Int,
      rightKey: Int,
      more: List[EqualsTo],
      keysOf: EqualsTo => (Int, Int),
      same: ((Int, Int)) => Boolean,
      join: Join,
  ): Vector[(Int, Int)] =
    if !outer then Vector((leftKey, rightKey))
    else
      val found = (leftKey, rightKey) +: more.toVector.map(keysOf)
      if found.sizeIs > 1 && !found.forall(same) then SqlConvert.unsupported(join)
      found

  /**
   * The joined chain. A plain key is the join used today. Computed extras are hidden columns, and
   * an inner join still tests `above` so a unique primary key cannot ignore them.
   */
  def linked(
      chain: SqlFrom.Chain,
      join: Join,
      rightName: String,
      right: Dataset[Row],
      rightAliased: Boolean,
      rightFields: Vector[ColumnField],
      more: List[EqualsTo],
      filters: List[Expression],
      above: List[Expression],
      leftKey: Int,
      rightKey: Int,
      leftKind: ColumnKind,
      rightField: ColumnField,
      place: Column => Option[(Boolean, Int)],
      keysOf: EqualsTo => (Int, Int),
      same: ((Int, Int)) => Boolean,
  ): SqlFrom.Chain =
    val outer = join.isLeft || join.isOuter || join.isRight || join.isFull
    val leftFields = SqlConvert.fieldsOf(chain.frame.rows)
    val (leftKeys, rightKeys) =
      columnPairs(outer, leftKey, rightKey, more, keysOf, same, join).unzip
    // The filters run first, so that no key is computed for a row that they drop.
    val (pool, plain) = if outer then partition(filters, place) else (above, filters)
    val (keptLeft, keptRight) = SqlFrom.narrow(chain, right, rightName, rightFields, plain, join)
    val prepared =
      ready(outer, keptLeft, keptRight, rightName, pool, leftKind, rightField.kind, place)
    val (leftFrame, rightRows) = SqlFrom.narrow(
      chain.copy(frame = keptLeft.copy(rows = prepared.leftRows)),
      prepared.rightRows,
      rightName,
      rightFields,
      prepared.filters,
      join,
    )
    val computed = leftFields.lift(leftKey).exists(SqlNestedFrom.hidden) ||
      SqlNestedFrom.hidden(rightField)
    val turned = join.isRight || join.isFull
    val copied = turned || computed ||
      (outer || leftKind != rightField.kind || chain.reads.usesStar) &&
      chain.reads.rightKey(rightName, rightField.name, join) ||
      !outer && usesRightKey(prepared.absorbed, place, rightKey)
    val joined = present(
      outer,
      copied,
      join.isFull,
      join.isRight,
      leftFrame.rows,
      rightRows,
      leftKeys,
      rightKeys,
      prepared.pairs,
      prepared.hidden,
    )
    val width = leftFields.size
    val rightWidth = if copied then rightFields.size else rightFields.size - 1
    val rightOrdinals = Vector.range(width, width + rightWidth)
    val survived =
      if outer || copied then leftFrame.keptKeys
      else leftFrame.keptKeys :+ (rightName, rightField.name, leftKey)
    val sides = SqlFrom.notedSides(chain, rightName, rightFields, filters) :+ SqlFrom.Side(
      rightName,
      rightOrdinals,
      rightAliased,
      filtered = filters.exists { part =>
        SqlFrom.sideOf(part, chain, rightName, rightFields).contains(false)
      },
    )
    val built = SqlFrom.Chain(
      SqlConvert.Frame(
        joined,
        leftFrame.next,
        leftFrame.names + rightName,
        leftFrame.tables,
        sides.map(side => (side.name, side.ordinals)),
        survived,
      ),
      sides,
      chain.reads,
    )
    if above.isEmpty then built
    else built.copy(frame = built.frame.copy(rows = SqlPred.keep(built.scoped, above).rows))

  private def outerChain(
      chain: SqlFrom.Chain,
      join: Join,
      rightName: String,
      rightAliased: Boolean,
      rightFields: Vector[ColumnField],
      filters: List[Expression],
      lifted: Lifted,
      leftAt: Int,
      rightAt: Int,
      extra: Vector[(Int, Int)],
      originalLeft: Int,
      originalRight: Int,
  ): SqlFrom.Chain =
    val userRight = rightAt < originalRight
    val turned = join.isRight || join.isFull
    val copied = userRight && rightFields.lift(rightAt).exists { field =>
      turned || chain.reads.rightKey(rightName, field.name, join)
    }
    val leftFrame = chain.frame.copy(rows = lifted.leftRows)
    val joined = present(
      true,
      copied,
      join.isFull,
      join.isRight,
      leftFrame.rows,
      lifted.rightRows,
      Vector(leftAt),
      Vector(rightAt),
      extra,
      lifted.hidden,
    )
    val rightWidth = if copied || !userRight then originalRight else originalRight - 1
    val rightOrdinals = Vector.range(originalLeft, originalLeft + rightWidth)
    val sides = SqlFrom.notedSides(chain, rightName, rightFields, filters) :+ SqlFrom.Side(
      rightName,
      rightOrdinals,
      rightAliased,
      filtered = filters.exists { part =>
        SqlFrom.sideOf(part, chain, rightName, rightFields).contains(false)
      },
    )
    SqlFrom.Chain(
      SqlConvert.Frame(
        joined,
        leftFrame.next,
        leftFrame.names + rightName,
        leftFrame.tables,
        sides.map(side => (side.name, side.ordinals)),
        leftFrame.keptKeys,
      ),
      sides,
      chain.reads,
    )

  private final case class Lifted(
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      pairs: Vector[(Int, Int)],
      hidden: Vector[String],
      absorbed: List[Expression],
      unconsumed: List[Expression],
  )

  private final case class State(
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      pairs: Vector[(Int, Int)],
      hidden: Vector[String],
      absorbed: List[Expression],
      rest: List[Expression],
  )

  private def lift(
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      parts: List[Expression],
      place: Column => Option[(Boolean, Int)],
      left: SqlConvert.Frame,
      right: SqlConvert.Frame,
  ): Lifted =
    val start = State(leftRows, rightRows, Vector.empty, Vector.empty, Nil, Nil)
    val done = parts.foldLeft(start) { (state, part) =>
      absorb(state, part, place, left, right) match
        case Some(next) => next
        case None => state.copy(rest = part :: state.rest)
    }
    Lifted(
      done.leftRows,
      done.rightRows,
      done.pairs,
      done.hidden,
      done.absorbed.reverse,
      done.rest.reverse,
    )

  private def absorb(
      state: State,
      part: Expression,
      place: Column => Option[(Boolean, Int)],
      left: SqlConvert.Frame,
      right: SqlConvert.Frame,
  ): Option[State] =
    SqlConvert.unwrap(part) match
      case eq: EqualsTo =>
        orient(eq, place) match
          case None => None
          case Some((leftExpr, rightExpr)) =>
            val (leftRows, leftAt, leftName) =
              materialize(state.leftRows, leftExpr, true, left, state.hidden.size, place)
            val next = state.hidden.size + leftName.size
            val (rightRows, rightAt, rightName) =
              materialize(state.rightRows, rightExpr, false, right, next, place)
            val kinds = kindAt(leftRows, leftAt).zip(kindAt(rightRows, rightAt))
            kinds match
              case Some((one, other)) if kept(one, other) =>
                Some(
                  state.copy(
                    leftRows = leftRows,
                    rightRows = rightRows,
                    pairs = state.pairs :+ (leftAt, rightAt),
                    hidden = state.hidden ++ leftName ++ rightName,
                    absorbed = part :: state.absorbed,
                  ),
                )
              case _ => None
      case _ => None

  private def kept(left: ColumnKind, right: ColumnKind): Boolean =
    SqlFrom.joinKey(left) && SqlFrom.joinKey(right) && JoinKey.together(left, right)

  /** Left expression, then right expression. None when the equality is not one computed key. */
  private def orient(
      eq: EqualsTo,
      place: Column => Option[(Boolean, Int)],
  ): Option[(Expression, Expression)] =
    val left = SqlConvert.unwrap(eq.getLeftExpression)
    val right = SqlConvert.unwrap(eq.getRightExpression)
    if left == null || right == null || SqlSubquery.nested(eq) || bothColumns(left, right) then
      None
    else oriented(left, right, place)

  private def oriented(
      left: Expression,
      right: Expression,
      place: Column => Option[(Boolean, Int)],
  ): Option[(Expression, Expression)] =
    (side(left, place), side(right, place)) match
      case (Some(true), Some(false)) => Some((left, right))
      case (Some(false), Some(true)) => Some((right, left))
      case _ => None

  /**
   * Some(true) when every column is on the left input. Some(false) when every column is on the
   * right.
   */
  private def side(
      expr: Expression,
      place: Column => Option[(Boolean, Int)],
  ): Option[Boolean] =
    val columns = SqlCommaLink.columnsIn(expr)
    if columns.isEmpty then None
    else
      val placed = columns.map(place)
      if placed.exists(_.isEmpty) then None
      else
        val onLeft = placed.flatten.map(_._1)
        if onLeft.forall(identity) then Some(true)
        else if onLeft.forall(flag => !flag) then Some(false)
        else None

  private def bothColumns(left: Expression, right: Expression): Boolean =
    SqlConvert.unwrap(left).isInstanceOf[Column] && SqlConvert.unwrap(right).isInstanceOf[Column]

  private def existsPlace(
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): Column => Option[(Boolean, Int)] =
    column =>
      SqlFrom.owned(inner, column) match
        case Some(ordinal) => Some((false, ordinal))
        case None => SqlFrom.owned(outer, column).map(ordinal => (true, ordinal))

  /** The rows, the key ordinal, and a hidden name when a column was appended. */
  private def materialize(
      rows: Dataset[Row],
      expr: Expression,
      onLeft: Boolean,
      frame: SqlConvert.Frame,
      tick: Int,
      place: Column => Option[(Boolean, Int)],
  ): (Dataset[Row], Int, Vector[String]) =
    SqlConvert.unwrap(expr) match
      case column: Column =>
        place(column) match
          case Some((left, ordinal)) if left == onLeft => (rows, ordinal, Vector.empty[String])
          case _ => SqlConvert.unsupported(column)
      case _ =>
        val before = SqlConvert.fieldsOf(rows).size
        val host = frame.copy(rows = rows, next = SqlConvert.freeName(SqlConvert.fieldsOf(rows)))
        val (computed, ordinal) = SqlExpr.side(expr, host)
        if ordinal < before then (computed.rows, ordinal, Vector.empty[String])
        else
          val fields = SqlConvert.fieldsOf(computed.rows)
          val name = s"k${SqlNestedFrom.Hidden}$tick"
          val kept = (0 until before).toVector.flatMap { index =>
            fields.lift(index).map(field => (index, field.name))
          }
          val spec = kept ++ fields.lift(ordinal).toVector.map(_ => (ordinal, name))
          (SqlRel.project(computed.rows, spec), before, Vector(name))

  private def kindAt(rows: Dataset[Row], ordinal: Int): Option[ColumnKind] =
    SqlConvert.fieldsOf(rows).lift(ordinal).map(_.kind)

  private def rightTemplate(
      rows: Dataset[Row],
      name: String,
      left: SqlConvert.Frame,
  ): SqlConvert.Frame =
    val fields = SqlConvert.fieldsOf(rows)
    SqlConvert.Frame(rows, SqlConvert.freeName(fields), Set(name), left.tables)

  private def show(rows: Dataset[Row], hidden: Vector[String]): Dataset[Row] =
    if hidden.isEmpty then rows
    else
      val hide = hidden.toSet
      val fields = SqlConvert.fieldsOf(rows)
      val spec = fields.zipWithIndex.collect {
        case (field, at) if !hide.contains(field.name) => (at, field.name)
      }
      SqlRel.project(rows, spec)

  private def hiddenName(name: String): Boolean =
    name.startsWith("k") && name.contains(SqlNestedFrom.Hidden)

  private def attach(
      outer: Boolean,
      copied: Boolean,
      full: Boolean,
      rightJoin: Boolean,
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
      pairs: Vector[(Int, Int)],
  ): Dataset[Row] =
    val allLeft = leftKeys ++ pairs.map(_._1)
    val allRight = rightKeys ++ pairs.map(_._2)
    (leftKeys, rightKeys) match
      case (l +: _, r +: _) if pairs.isEmpty =>
        if !outer && copied then SqlOuterJoin.inner(leftRows, rightRows, l, r)
        else if !outer then SqlRel.join(leftRows, rightRows, l, r)
        else if full then SqlOuterJoin.full(leftRows, rightRows, leftKeys, rightKeys)
        else if rightJoin then SqlOuterJoin.right(leftRows, rightRows, leftKeys, rightKeys)
        else if copied then SqlOuterJoin.left(leftRows, rightRows, leftKeys, rightKeys)
        else SqlRel.leftJoin(leftRows, rightRows, leftKeys, rightKeys)
      case (_ +: _, r +: _) =>
        if !outer && copied then
          val dropped = SqlConvert.fieldsOf(rightRows).size
          SqlRel.joinMore(
            leftRows,
            SqlOuterJoin.withKeyCopy(rightRows, r),
            allLeft,
            dropped +: allRight.drop(1),
          )
        else if !outer then SqlRel.joinMore(leftRows, rightRows, allLeft, allRight)
        else if full then SqlOuterJoin.full(leftRows, rightRows, allLeft, allRight)
        else if rightJoin then SqlOuterJoin.right(leftRows, rightRows, allLeft, allRight)
        else if copied then SqlOuterJoin.left(leftRows, rightRows, allLeft, allRight)
        else SqlRel.leftJoin(leftRows, rightRows, allLeft, allRight)
      case _ => throw new IllegalArgumentException("a join needs pairs of keys")

  /** The kind `own` is cast to beside `other`, or `own` when the join does not cast it. */
  private def promoted(own: ColumnKind, other: ColumnKind): ColumnKind =
    (own, other) match
      case (ColumnKind.Int32, ColumnKind.Int64) => ColumnKind.Int64
      case (ColumnKind.Int32, ColumnKind.Decimal(_, _)) =>
        ColumnKind.Decimal(DecimalRules.Int32Precision, 0)
      case (ColumnKind.Int64, ColumnKind.Decimal(_, _)) =>
        ColumnKind.Decimal(DecimalRules.MaxPrecision, 0)
      case _ => own
