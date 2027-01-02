package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.{
  Between,
  ExpressionList,
  IsNullExpression,
}
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.sql.internal.SqlConvert.{Frame, Origin, Prepared}

/**
 * Any expression over the result of a group: `coalesce(sum(x), 0)`, `CASE WHEN count(*) > 5 ...`,
 * `sum(sum(x)) OVER (...)`, a key that is not selected, or the same in `HAVING` and `ORDER BY`.
 *
 * The aggregates that the statement mentions are grouped first, as if they and the keys were the
 * whole select list, by the same code that runs such a list. The statement's own expressions are
 * then lowered on those rows like the expressions of any other select, where [[Groups]] tells
 * which column holds a key or an aggregate. A list that [[SqlGroup]] runs as it is stays there.
 */
@SuppressWarnings(Array("org.wartremover.warts.ToString")) // The parser prints every expression.
private[sql] object SqlGroupScope:

  /** Rows that hold one column for each of `keys`, then one for each of `calls`. */
  final case class Groups(input: Frame, keys: Vector[Expression], calls: Vector[Expression]):

    /** The column of an aggregate, or of a key that is more than a column. */
    def find(expr: Expression): Option[Int] =
      SqlConvert.unwrap(expr) match
        case _: Column | _: LongValue | _: StringValue => None
        case bare =>
          at(calls.indexWhere(same(_, bare)), keys.size).orElse(at(keys.indexWhere(same(_, bare))))

    /** The key that is column `source` of the input. */
    def key(source: Int): Option[Int] =
      at(keys.indexWhere(key => SqlConvert.plainColumn(key, input).contains(source)))

    private def at(index: Int, from: Int = 0): Option[Int] =
      Option.when(index >= 0)(from + index)

    private def same(left: Expression, right: Expression): Boolean =
      SqlGroupScope.same(left, right, input)

  private def same(left: Expression, right: Expression, input: Frame): Boolean =
    left.toString == right.toString || SqlConvert.sameExpression(left, right, input)

  private val aggregates =
    Vector(
      "count",
      "sum",
      "min",
      "max",
      "avg",
      "stddev",
      "stddev_samp",
      "stddev_pop",
      "variance",
      "var_samp",
      "var_pop",
      "any_value",
      "first",
      "last",
      "string_agg",
      "listagg",
      "median",
      "quantile_cont",
      "quantile_disc",
      "percentile_cont",
      "percentile_disc",
    )

  /** Those that no select can hold yet are collected too, so that the refusal names them. */
  private val collected = aggregates ++ Vector("grouping")

  private[sql] def aggregate(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case function: Function => named(function, aggregates)
    case analytic: AnalyticExpression => SqlQuantile.nameOf(analytic).isDefined
    case _ => false

  private def named(function: Function, names: Vector[String]): Boolean =
    named(function.getName, names)

  private def named(name: String, names: Vector[String]): Boolean =
    names.exists(_.equalsIgnoreCase(name))

  /** Collects the aggregates of an expression, without those inside another or a subquery. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class Calls extends ExpressionVisitorAdapter[Unit]:
    var found: Vector[Expression] = Vector.empty

    override def visit[S](function: Function, context: S): Unit =
      if named(function, collected) then found = found :+ function
      else super.visit(function, context)

    override def visit[S](analytic: AnalyticExpression, context: S): Unit =
      if SqlQuantile.nameOf(analytic).isDefined then found = found :+ analytic
      else if filtered(analytic) then found = found :+ analytic
      else
        val order = Option(analytic.getOrderByElements).toList.flatMap(_.asScala)
        val partition = Option(analytic.getPartitionExpressionList).toList.flatMap(_.asScala)
        (Option(analytic.getExpression) ++ partition ++ order.map(_.getExpression)).foreach {
          read => found = found ++ callsIn(read)
        }

    override def visit[S](select: ParenthesedSelect, context: S): Unit = ()
    override def visit[S](select: Select, context: S): Unit = ()

  /** `sum(x) FILTER (WHERE p)`, an aggregate and not a window. */
  private def filtered(analytic: AnalyticExpression): Boolean =
    analytic.getType == AnalyticType.FILTER_ONLY && analytic.getFilterExpression != null &&
      named(analytic.getName, aggregates)

  /** A filtered aggregate as the same aggregate of a `CASE` without an `ELSE`. */
  private def grouped(call: Expression): Expression = call match
    case analytic: AnalyticExpression if analytic.getType == AnalyticType.WITHIN_GROUP =>
      analytic
    case analytic: AnalyticExpression =>
      val name = String.valueOf(analytic.getName)
      val lower = name.toLowerCase(java.util.Locale.ROOT)
      if SqlConvert.pickName(name).isDefined then
        if analytic.isDistinct then
          throw ScarletFailure.unsupported(s"$lower(distinct) is not supported")
        if analytic.getOrderByElements != null && !analytic.getOrderByElements.isEmpty then
          throw ScarletFailure.unsupported(s"$lower(order by) is not supported")
      if lower == "first" || lower == "last" then
        val plain = new Function
        plain.setName(s"__scarlet_filtered_$lower")
        plain.setParameters(
          new ExpressionList[Expression](analytic.getExpression, analytic.getFilterExpression),
        )
        plain
      else
        val star = analytic.isAllColumns || analytic.getExpression == null ||
          analytic.getExpression.isInstanceOf[AllColumns]
        val value = if star then new LongValue(1L) else analytic.getExpression
        val choice = new CaseExpression(new WhenClause(analytic.getFilterExpression, value))
        val args = choice :: Option(analytic.getOffset).toList
        val plain = new Function
        plain.setName(analytic.getName)
        plain.setDistinct(analytic.isDistinct)
        plain.setParameters(new ExpressionList[Expression](args.asJava))
        if analytic.getFuncOrderBy != null then plain.setOrderByElements(analytic.getFuncOrderBy)
        plain
    case other => other

  private def callsIn(expr: Expression): Vector[Expression] =
    if expr == null then Vector.empty
    else
      val calls = new Calls
      expr.accept(calls, ())
      calls.found

  private def holds(expr: Expression): Boolean = callsIn(expr).nonEmpty

  /** Whether an ungrouped select computes over an aggregate, which makes it one group. */
  def oneGroup(plain: PlainSelect): Boolean =
    SqlConvert.itemsOf(plain).map(SqlConvert.expressionOf) match
      // One bare aggregate, which is common and computes nothing over it.
      case item :: Nil if plain.getHaving == null && aggregate(item) => false
      case items =>
        (plain.getHaving != null && (items.exists(holds) || holds(plain.getHaving))) ||
        items.exists(item => !strictItem(item) && holds(item)) ||
        (items.exists(strictItem) && items.sizeIs > 1 && !items.forall(aggregate))

  private def strictItem(expr: Expression): Boolean =
    aggregate(expr) || SqlFormula.matches(expr) || sumRatio(expr)

  /** `sum(left) / sum(right)`, which [[SqlGroup]] runs as one column. */
  private def sumRatio(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case div: operators.arithmetic.Division =>
      plainSum(div.getLeftExpression) && plainSum(div.getRightExpression)
    case _ => false

  private def plainSum(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case function: Function => named(function, Vector("sum")) && !function.isDistinct
    case _ => false

  /**
   * The statement over its groups, or `None` when [[SqlGroup]] runs the list as it is. `group`
   * prepares a statement whose list is only keys and aggregates.
   */
  def prepare(
      plain: PlainSelect,
      keyed: Frame,
      ordinals: List[Int],
      keys: List[Expression],
  )(group: PlainSelect => Prepared): Option[Prepared] =
    if !needed(plain, keyed, ordinals, keys) then None
    else
      val asked = SqlConvert.itemsOf(plain).map(SqlConvert.expressionOf) ++
        Option(plain.getHaving) ++ orderKeys(plain) ++ windowKeys(plain)
      val calls = asked.flatMap(callsIn).foldLeft(Vector.empty[Expression]) { (done, call) =>
        if done.exists(same(_, call, keyed)) then done else done :+ call
      }
      // A group that asks for no aggregate still needs one to be a group.
      val counted = if calls.exists(call => !grouping(call)) then calls else calls :+ countStar
      group(listing(plain, keys.toVector ++ counted.map(grouped))) match
        case Prepared.Value(_) => None
        case Prepared.Rows(rows, spec, _) =>
          val grouped = SqlConvert.frameOf(listed(rows, spec))
          val over = grouped.copy(
            next = math.max(grouped.next, keyed.next + counted.size),
            tables = keyed.tables,
            windows = keyed.windows,
            groups = Some(Groups(keyed, keys.toVector, counted)),
          )
          val kept = Option(plain.getHaving).fold(over)(SqlPred.predicate(_, over))
          val (built, output) = SqlConvert.project(SqlConvert.itemsOf(plain), kept)
          Some(Prepared.Rows(built.rows, output, Origin.Input(built)))

  private def listed(rows: Dataset[Row], spec: Vector[(Int, String)]): Dataset[Row] =
    if spec == SqlConvert.identitySpec(SqlConvert.fieldsOf(rows)) then rows
    else SqlRel.project(rows, spec)

  private def countStar: Function =
    val call = new Function
    call.setName("count")
    call.setParameters(new ExpressionList[Expression](new AllColumns))
    call

  /** `plain` with another select list, and without what runs after the group. */
  private def listing(plain: PlainSelect, exprs: Vector[Expression]): PlainSelect =
    val inner = new PlainSelect
    inner.setSelectItems(exprs.map(expr => SelectItem.from(expr)).asJava)
    inner.setFromItem(plain.getFromItem)
    inner.setJoins(plain.getJoins)
    inner.setWhere(plain.getWhere)
    inner.setGroupByElement(plain.getGroupBy)
    inner

  private def orderKeys(plain: PlainSelect): List[Expression] =
    Option(plain.getOrderByElements).toList
      .flatMap(_.asScala)
      .flatMap(e => Option(e.getExpression))

  /** What the `WINDOW` clause partitions and orders by. */
  private def windowKeys(plain: PlainSelect): List[Expression] =
    Option(plain.getWindowDefinitions).toList.flatMap(_.asScala).flatMap { window =>
      Option(window.getPartitionExpressionList).toList.flatMap(_.asScala) ++
        Option(window.getOrderByElements).toList.flatMap(_.asScala.map(_.getExpression))
    }

  private def needed(
      plain: PlainSelect,
      keyed: Frame,
      ordinals: List[Int],
      keys: List[Expression],
  ): Boolean =
    val items = SqlConvert.itemsOf(plain)
    val exprs = items.map(SqlConvert.expressionOf)
    val pairs = ordinals.zip(keys)
    def isKey(expr: Expression, pair: (Int, Expression)): Boolean =
      SqlConvert.selectsKey(expr, pair._1, pair._2, keyed)
    val rest = exprs.filterNot(expr => aggregate(expr) || strictItem(expr) || grouping(expr))
    val listed = rest.forall(expr => pairs.exists(isKey(expr, _))) &&
      pairs.forall(pair => rest.exists(isKey(_, pair))) && rest.sizeIs == pairs.size
    val star = exprs.exists(_.isInstanceOf[AllColumns])
    !star && (!listed || (keys.isEmpty && plain.getHaving != null) || !exprs.exists(aggregate) &&
      !exprs.exists(strictItem) || Option(plain.getHaving).exists(looseHaving) ||
      orderKeys(plain).exists(looseOrder(_, items)))

  private def grouping(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case function: Function => named(function, Vector("grouping"))
    case _ => false

  /** Whether `HAVING` does more than compare one aggregate or key with a constant. */
  private def looseHaving(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case and: AndExpression =>
      looseHaving(and.getLeftExpression) || looseHaving(and.getRightExpression)
    case or: OrExpression =>
      looseHaving(or.getLeftExpression) || looseHaving(or.getRightExpression)
    case not: NotExpression => looseHaving(not.getExpression)
    case isNull: IsNullExpression => looseSides(List(isNull.getLeftExpression))
    case between: Between =>
      looseSides(
        List(
          between.getLeftExpression,
          between.getBetweenExpressionStart,
          between.getBetweenExpressionEnd,
        ),
      )
    case _: JdbcParameter => false
    case other if SqlUserCall.contains(other) => false
    case other =>
      SqlPred.comparison(other).forall((_, left, right) => looseSides(List(left, right)))

  private def looseSides(sides: List[Expression]): Boolean =
    val read = sides.filter(side => holds(side) || SqlCommaLink.columnsIn(side).nonEmpty)
    read.sizeIs != 1 || read.exists { side =>
      !aggregate(side) && !SqlConvert.unwrap(side).isInstanceOf[Column]
    } || sides.exists(overSubquery)

  /** Arithmetic on a subquery's value, such as `0.9 * (SELECT avg(x) FROM t)`. */
  private def overSubquery(side: Expression): Boolean = SqlConvert.unwrap(side) match
    case math: BinaryExpression =>
      List(math.getLeftExpression, math.getRightExpression).exists { part =>
        SqlConvert.unwrap(part).isInstanceOf[Select] || overSubquery(part)
      }
    case _ => false

  /** Whether a sort key is something else than a select item, its alias or its position. */
  private def looseOrder(expr: Expression, items: List[SelectItem[?]]): Boolean =
    def listed: Boolean = items.exists { item =>
      SqlConvert.unwrap(SqlConvert.expressionOf(item)).toString == expr.toString
    }
    SqlConvert.unwrap(expr) match
      case _: LongValue => false
      case column: Column =>
        val name = SqlNames.column(column)
        !listed && !items.exists { item =>
          Option(item.getAlias).exists(alias => SqlNames.alias(alias).equalsIgnoreCase(name)) ||
          (SqlConvert.unwrap(SqlConvert.expressionOf(item)) match
            case other: Column => SqlNames.column(other).equalsIgnoreCase(name)
            case _ => false)
        }
      case _ => !listed
