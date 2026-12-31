package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.*
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{JoinKey, ScarletFailure}

/**
 * Left-deep equi-joins in the written order, plus exists.
 *
 * Each right key is dropped, so earlier columns keep their ordinals. A left outer join keeps an
 * unmatched left row, and carries a second copy of the right key when the select reads it. A
 * parenthesized FROM item runs as its own select, and its alias is the table name. A conjunct that
 * names the right side filters that side before the join, so a rejected right row does not remove
 * the left row. A left-side conjunct on an outer join names the join. Not exists keeps that
 * unmatched row. One extra inequality still emits each outer row once. A qualifier that names the
 * inner from stays inner when that same name is also outside. A comma join takes one equality from
 * the where clause and does not filter on it again. When several equalities link the new table,
 * the one into an already filtered input is that key. A conjunct written after IN is still that
 * where clause. The membership keeps only its list or its subquery. A comma table with no equality
 * yet waits, and a later comma table that does connect joins first. A table alias is that input's
 * name. Each input of a join keeps its own columns. An inner join still drops the right key
 * column, and a later reference to that column reads the surviving left key. A left join does not,
 * because the two keys differ on an unmatched row. An OR whose every arm has the same comma
 * equality joins on it. The other predicates stay a filter.
 */
private[sql] object SqlFrom:

  private[sql] final case class Side(
      name: String,
      ordinals: Vector[Int],
      aliased: Boolean,
      filtered: Boolean = false,
  )

  private[sql] final case class Chain(
      frame: SqlConvert.Frame,
      sides: Vector[Side],
      reads: SqlReads = SqlReads.all,
  ):
    /** The joined rows, with each input's own columns under its name. */
    def scoped: SqlConvert.Frame =
      if sides.sizeIs > 1 || sides.exists(_.aliased) then
        frame.copy(scopes = sides.map(side => (side.name, side.ordinals)))
      else frame

  /** The joined rows, and the where clause after a comma join took its equality. */
  private[sql] final case class Read(frame: SqlConvert.Frame, where: Option[Expression])

  private val FirstOrdinals = Vector.range(0, 1024)

  /** 0 until `count`. Every statement asks for the ordinals of its first table. */
  private def ordinals(count: Int): Vector[Int] =
    if count <= FirstOrdinals.size then FirstOrdinals.take(count) else Vector.range(0, count)

  /**
   * The same joins. A comma join consumes one where-clause equality, and that equality is not
   * applied again after its right key is dropped. A join or an alias publishes each input's
   * columns.
   */
  private[sql] def read(
      from: FromItem,
      joins: java.util.List[Join],
      tables: Map[String, Dataset[Row]],
      where: Expression,
      reads: SqlReads,
  ): Read =
    val (leftName, left, leftAliased) = opened(from, tables)
    val start = Chain(
      SqlConvert.Frame(left, 0, Set(leftName), tables),
      Vector(Side(leftName, ordinals(SqlConvert.fieldsOf(left).size), leftAliased)),
      reads,
    )
    val list = if joins == null then Nil else joins.asScala.toList
    val pending = if where == null then Nil else conjuncts(where)
    val (chain, rest) = foldJoins(start, list, tables, pending)
    val kept = if sameList(rest, pending) then Option(where) else combine(rest)
    Read(chain.scoped, kept)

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
      val (next, kept) = step(chain, chosen, tables, rest, pending)
      foldJoins(next, pending, tables, kept)

  /** True when this comma table has no equality into the rows already joined. */
  private def defer(
      chain: Chain,
      join: Join,
      tables: Map[String, Dataset[Row]],
      rest: List[Expression],
  ): Boolean = SqlCommaLink.commaJoin(join) && !attached(chain, join, tables, rest)

  private def pull(
      chain: Chain,
      tail: List[Join],
      tables: Map[String, Dataset[Row]],
      rest: List[Expression],
  ): Option[(Join, List[Join])] =
    val prefix = tail.takeWhile(SqlCommaLink.commaJoin)
    val found = prefix.indexWhere(join => attached(chain, join, tables, rest))
    prefix.lift(found).map { chosen =>
      (chosen, prefix.patch(found, Nil, 1) ::: tail.drop(prefix.size))
    }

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
        case table: TableFunction => SqlUnnest.reads(chain.scoped, table)
        case _ =>
          val (rightName, right, _) = opened(rightItem, tables)
          rest.exists(part => linksTables(part, chain, rightName, SqlConvert.fieldsOf(right)))

  private def step(
      chain: Chain,
      join: Join,
      tables: Map[String, Dataset[Row]],
      rest: List[Expression],
      later: List[Join],
  ): (Chain, List[Expression]) =
    if SqlUnnest.called(join) then
      return (unnested(chain, join, rest ++ later.flatMap(SqlUnnest.onOf)), rest)
    if join.isCross || join.isSemi || join.isNatural || join.isApply then
      SqlConvert.unsupported(join)
    // A right or full join keeps rows that a filter below it would seem to have no match for.
    val open = !later.exists(turned)
    val rightItem = join.getRightItem
    if rightItem == null then SqlConvert.unsupported(join)
    else if missingOn(join) then
      if join.isSimple && open then comma(chain, join, tables, rightItem, rest)
      else SqlConvert.unsupported(join)
    else link(chain, join, tables, rest, open && !outer(join))

  private def unnested(chain: Chain, join: Join, reading: List[Expression]): Chain =
    val (frame, name, ordinals) = SqlUnnest.join(chain.scoped, join, reading)
    Chain(frame, chain.sides :+ Side(name, ordinals, aliased = true), chain.reads)

  private def turned(join: Join): Boolean = join.isRight || join.isFull

  private def outer(join: Join): Boolean = join.isLeft || join.isOuter || turned(join)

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
    val on = splitOn(join, chain, rightName, rightFields)
    val linked = linkOn(
      chain,
      join,
      rightName,
      right,
      rightAliased,
      rightFields,
      on.copy(filters = on.filters ::: pushed),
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
    val linked =
      if links.nonEmpty || shared.isDefined then None
      else
        SqlCommaLink.prepare(
          pending,
          rightName,
          right,
          chain.scoped,
          column => placed(column, chain, rightName, rightFields).exists(_._1),
          column => placed(column, chain, rightName, rightFields).exists { place => !place._1 },
        )
    val scalar =
      if linked.isDefined || links.nonEmpty || shared.isDefined || pushed.nonEmpty then None
      else if SqlCommaLink.oneRow(rightItem) then
        Some(SqlCommaLink.attach(chain, rightName, rightAliased, right))
      else None
    if links.isEmpty && shared.isEmpty && linked.isEmpty && scalar.isEmpty then
      SqlConvert.unsupported(join)
    linked match
      case Some(found) =>
        val joined = SqlCommaLink.place(chain, found) { (base, rows, fields, equation) =>
          linkOn(
            base,
            join,
            rightName,
            rows,
            rightAliased,
            fields,
            On(equation, Nil, pushed, Nil),
          )
        }
        (joined, found.kept)
      case None =>
        scalar match
          case Some(attached) => (attached, pending)
          case None =>
            val (equation, kept, rows, fields) = shared match
              case Some((equation, kept)) => (equation, kept, right, rightFields)
              case None =>
                val chosen = links match
                  case Nil => SqlConvert.unsupported(join)
                  case head :: tail =>
                    tail.foldLeft(head) { (best, candidate) =>
                      val bestRank = linkRank(best._1, chain, rightName, rightFields)
                      val rank = linkRank(candidate._1, chain, rightName, rightFields)
                      val tighter =
                        rank > bestRank || (rank == bestRank && candidate._2 < best._2)
                      if tighter then candidate else best
                    }
                val equation = pending
                  .lift(chosen._2)
                  .flatMap(equationOf)
                  .getOrElse(SqlConvert.unsupported(join))
                (equation, pending.patch(chosen._2, Nil, 1), right, rightFields)
            (
              linkOn(
                chain,
                join,
                rightName,
                rows,
                rightAliased,
                fields,
                On(equation, Nil, pushed, Nil),
              ),
              kept,
            )

  private def linkOn(
      chain: Chain,
      join: Join,
      rightName: String,
      right: Dataset[Row],
      rightAliased: Boolean,
      rightFields: Vector[ColumnField],
      on: On,
  ): Chain =
    val On(equation, more, filters, above) = on
    val (leftKey, rightKey) = equiKeys(equation, chain, rightName, rightFields)
    val leftFields = SqlConvert.fieldsOf(chain.frame.rows)
    val leftKind = leftFields.lift(leftKey).map(_.kind).getOrElse(SqlConvert.unsupported(equation))
    val rightField = rightFields.lift(rightKey).getOrElse(SqlConvert.unsupported(equation))
    val rightKind = rightField.kind
    requireJoinKey(leftKind, rightKind)
    val outer = this.outer(join)
    val (leftFrame, rightRows) = narrow(chain, right, rightName, rightFields, filters, join)
    // An inner join gives one key for both, unless they are of two kinds.
    val computed = leftFields.lift(leftKey).exists(SqlNestedFrom.hidden) ||
      SqlNestedFrom.hidden(rightField)
    val copied = turned(join) || computed || (outer || leftKind != rightKind) &&
      chain.reads.rightKey(rightName, rightField.name, join)
    val joined =
      if !outer && copied then SqlOuterJoin.inner(leftFrame.rows, rightRows, leftKey, rightKey)
      else if !outer then SqlRel.join(leftFrame.rows, rightRows, leftKey, rightKey)
      else
        val pairs =
          (leftKey, rightKey) +: more.toVector.map(equiKeys(_, chain, rightName, rightFields))
        if pairs.sizeIs > 1 && !pairs.forall(together(leftFields, rightFields)) then
          SqlConvert.unsupported(join)
        val (leftKeys, rightKeys) = pairs.unzip
        if join.isFull then SqlOuterJoin.full(leftFrame.rows, rightRows, leftKeys, rightKeys)
        else if join.isRight then
          SqlOuterJoin.right(leftFrame.rows, rightRows, leftKeys, rightKeys)
        else if copied then SqlOuterJoin.left(leftFrame.rows, rightRows, leftKeys, rightKeys)
        else SqlRel.leftJoin(leftFrame.rows, rightRows, leftKeys, rightKeys)
    val width = leftFields.size
    val rightWidth = if copied then rightFields.size else rightFields.size - 1
    val rightOrdinals = Vector.range(width, width + rightWidth)
    val survived =
      if outer || copied then leftFrame.keptKeys
      else leftFrame.keptKeys :+ (rightName, rightField.name, leftKey)
    val sides = notedSides(chain, rightName, rightFields, filters) :+ Side(
      rightName,
      rightOrdinals,
      rightAliased,
      filtered = filters.exists { part =>
        sideOf(part, chain, rightName, rightFields).contains(false)
      },
    )
    val linked = Chain(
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
    if above.isEmpty then linked
    else
      val kept = SqlPred.keep(linked.scoped, above)
      linked.copy(frame = linked.frame.copy(rows = kept.rows))

  private def together(left: Vector[ColumnField], right: Vector[ColumnField])(
      pair: (Int, Int),
  ): Boolean =
    left.lift(pair._1).exists { field =>
      right.lift(pair._2).exists(other => JoinKey.together(field.kind, other.kind))
    }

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
  private[sql] def opened(
      item: FromItem,
      tables: Map[String, Dataset[Row]],
  ): (String, Dataset[Row], Boolean) = item match
    case lateral: LateralSubSelect =>
      // The body binds on its own here, so a column of an outer table is unknown to it.
      try
        val (name, rows) = SqlDerived.open(lateral, tables)
        (name, rows, false)
      catch
        case failed: ScarletUserFailure =>
          throw ScarletFailure.unsupported(
            s"JOIN is not supported with this LATERAL subquery: ${failed.getMessage}",
            failed,
          )
    case derived: ParenthesedSelect =>
      val (name, rows) = SqlDerived.open(derived, tables)
      (name, rows, false)
    case values: Values =>
      val (name, rows) = SqlValues.valuesOf(values, values.getAlias)
      (name, rows, false)
    case par: ParenthesedFromItem =>
      par.getFromItem match
        case values: Values =>
          val (name, rows) = SqlValues.valuesOf(values, par.getAlias)
          (name, rows, false)
        case _ =>
          val found = SqlConvert.relation(item)
          (found.name, SqlConvert.resolve(tables, found.stored), found.aliased)
    case _ =>
      val found = SqlConvert.relation(item)
      (found.name, SqlConvert.resolve(tables, found.stored), found.aliased)

  /**
   * An ON clause: the equality that is the join key, `more` keys of an outer join, `filters` that
   * read one side, and what an inner join tests `above` it.
   */
  private final case class On(
      equation: EqualsTo,
      more: List[EqualsTo],
      filters: List[Expression],
      above: List[Expression],
  )

  /**
   * An equality of a column of each side is a key. An inner join uses one, best not a text, and
   * tests the others above it. An outer join needs all of them, and every other conjunct has to
   * name one side.
   */
  private def splitOn(
      join: Join,
      chain: Chain,
      rightName: String,
      rightFields: Vector[ColumnField],
  ): On =
    val onExpressions = join.getOnExpressions
    val onExpression =
      if onExpressions == null || onExpressions.isEmpty then SqlConvert.unsupported(join)
      else onExpressions.iterator.next()
    val parts = conjuncts(onExpression)
    val (links, rest) = parts.partition(linksTables(_, chain, rightName, rightFields))
    val equations = links.flatMap(equationOf)
    val chosen = equations
      .find { eq =>
        val (_, key) = equiKeys(eq, chain, rightName, rightFields)
        !rightFields.lift(key).exists(_.kind == ColumnKind.Utf8)
      }
      .orElse(equations.headOption)
      .getOrElse {
        rest.flatMap(equationOf) match
          case List(computed) =>
            // Keep the named ambiguity error for a bare column written on both sides.
            val _ = equiKeys(computed, chain, rightName, rightFields)
            SqlConvert.unsupported(computed)
          case _ => SqlConvert.unsupported(join)
      }
    val others = equations.filterNot(_ eq chosen)
    if outer(join) then On(chosen, others, rest, Nil)
    else
      val (filters, crossing) =
        rest.partition(part => sideOf(part, chain, rightName, rightFields).isDefined)
      if crossing.exists(part => columnsIn(part).isEmpty || SqlSubquery.nested(part)) then
        SqlConvert.unsupported(join)
      On(chosen, Nil, filters, others ::: crossing)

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
      join: Join,
  ): (SqlConvert.Frame, Dataset[Row]) =
    val (leftRev, rightRev) =
      filters.foldLeft((List.empty[Expression], List.empty[Expression])) { (state, part) =>
        val (lefts, rights) = state
        sideOf(part, chain, rightName, rightFields) match
          case Some(true) if join.isFull => SqlConvert.unsupported(join)
          case Some(true) if outer(join) && !join.isRight =>
            throw ScarletFailure.user("a left join filter must name the right side")
          case Some(false) if turned(join) => SqlConvert.unsupported(join)
          case Some(true) => (part :: lefts, rights)
          case Some(false) => (lefts, part :: rights)
          case None =>
            part match
              case _: EqualsTo => SqlConvert.unsupported(join)
              case _ => throw ScarletFailure.unsupported("JOIN is not supported")
      }
    val leftFrame = applyFilters(chain.scoped, leftRev.reverse)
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
      val before = SqlConvert.fieldsOf(current.rows)
      val next = SqlPred.predicate(part, current)
      val after = SqlConvert.fieldsOf(next.rows)
      if after.size == before.size then next
      else if after.size > before.size && after.take(before.size) == before then
        next.copy(rows = SqlRel.project(next.rows, SqlConvert.identitySpec(before)))
      else SqlConvert.unsupported(part)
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
        ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Utf8 | ColumnKind.Binary |
        ColumnKind.Uuid =>
      true
    case _ => false

  private[sql] def requireJoinKey(leftKind: ColumnKind, rightKind: ColumnKind): Unit =
    if !joinKey(leftKind) || !joinKey(rightKind) then
      throw ScarletFailure.user(
        "a join key must be an int, a long, a decimal, a date, a timestamp, a time, " +
          s"a text, a binary, or a uuid, found $leftKind and $rightKind",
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
    val joined = joins != null && !joins.isEmpty && joins.asScala.forall(SqlCommaLink.commaJoin)
    if joins != null && !joins.isEmpty && !joined then SqlConvert.unsupported(joins.get(0))
    if plain.getGroupBy != null then SqlConvert.unsupported(plain.getGroupBy)
    if plain.getHaving != null then SqlConvert.unsupported(plain.getHaving)
    val ordering = plain.getOrderByElements
    if ordering != null && !ordering.isEmpty then SqlConvert.unsupported(ordering.get(0))
    if plain.getLimit != null then SqlConvert.unsupported(plain.getLimit)
    SqlClauses.refuseTail(plain)
    val from = plain.getFromItem
    if from == null then SqlConvert.unsupported(plain)
    val inner =
      if joined then SqlSubquery.joinedExists(plain, frame)
      else SqlConvert.bind(frame.tables, from)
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
    val filtered =
      if joined then inner
      else
        local.foldLeft(inner) { (current, part) =>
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
          frame.copy(rows = SqlRel.join(frame.rows, built, outerKey, 0))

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

  /** The ordinal of a column written with its table's name. None when it has no qualifier. */
  private[sql] def qualified(frame: SqlConvert.Frame, column: Column): Option[Int] =
    qualifier(column).flatMap(_ => owned(frame, column))

  private[sql] def isQualified(column: Column): Boolean = qualifier(column).isDefined

  /** A column written with a table that FROM does not have is refused, not read by its name. */
  private[sql] def requireTable(from: SqlConvert.Frame, column: Column): Unit =
    val frame = from.groups.fold(from)(_.input)
    val known = frame.scopes.map(_._1) ++ frame.names
    qualifier(column).foreach { table =>
      if known.nonEmpty && !known.exists(_.equalsIgnoreCase(table)) then
        throw ScarletFailure.user(
          s"column $table.${column.getColumnName} is not in the tables of the query",
        )
    }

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

  private[sql] def columnsIn(expr: Expression): List[Column] = SqlCommaLink.columnsIn(expr)

  private[sql] def owned(frame: SqlConvert.Frame, column: Column): Option[Int] =
    val name = column.getColumnName
    if name == null then None
    else if frame.groups.isDefined then
      frame.groups.flatMap(groups => owned(groups.input, column).flatMap(groups.key))
    else if frame.scopes.nonEmpty then scoped(frame, column, name)
    else
      val qualifier = Option(column.getTable).flatMap(t => Option(t.getName))
      if qualifier.exists(q => !frame.names.exists(known => known.equalsIgnoreCase(q))) then None
      else
        val found = SqlConvert.schema(frame).indexWhere(field => field.name.equalsIgnoreCase(name))
        if found >= 0 then Some(found) else keptHit(frame, column, name)

  /**
   * A join or an alias makes each input's columns distinct. An unqualified tie names the join. A
   * column this binder computed belongs to no input.
   */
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
          case _ =>
            val inputs = frame.scopes.flatMap(_._2).toSet
            fields.indices.find { ordinal =>
              !inputs.contains(ordinal) &&
              fields.lift(ordinal).exists(field => field.name.equalsIgnoreCase(name))
            }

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
