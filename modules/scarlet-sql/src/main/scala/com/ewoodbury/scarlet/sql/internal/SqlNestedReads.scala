package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.ExistsExpression
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.*

/** The columns that expressions read, and the subqueries in them. */
@SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
private[sql] object SqlNestedReads:

  /** `star` is a subquery that gives all columns of its tables, so that none may be added. */
  final case class Subquery(body: PlainSelect, star: Boolean):

    /** The columns in it that do not name a table of its own FROM. */
    def outside: Vector[Column] =
      val own = SqlNestedFrom.names(body)
      val within = in(SqlNestedFrom.all(body))
      (within.columns ++ within.subqueries.flatMap(_.outside)).filter { column =>
        !SqlNested
          .qualifiers(column)
          .headOption
          .exists(name => own.exists(_.equalsIgnoreCase(name)))
      }

  /** An index comes before the list that it reads. */
  final case class Within(columns: Vector[Column], subqueries: Vector[Subquery])

  def in(exprs: Vector[Expression]): Within =
    val visitor = new Visitor
    exprs.filter(_ != null).foreach { expr =>
      val _ = expr.accept(visitor, ())
    }
    Within(visitor.columns, visitor.subqueries)

  /**
   * Whether `expr` can have neither an access nor a subquery. Every statement is asked, and most
   * have only expressions such as `name` and `count(*)`, for which a visitor costs more.
   */
  def simple(expr: Expression): Boolean = expr match
    case column: Column => column.getTable == null && column.getArrayConstructor == null
    case _: AllTableColumns => false
    case _: AllColumns | _: LongValue | _: StringValue => true
    case call: Function =>
      call.getNamedParameters == null && call.getKeep == null && call.getOrderByElements == null &&
      Option(call.getParameters).forall(_.asScala.forall(simple))
    case _ => false

  private final class Visitor extends ExpressionVisitorAdapter[Unit]:
    var columns: Vector[Column] = Vector.empty
    var subqueries: Vector[Subquery] = Vector.empty

    private def enter(exprs: Vector[Expression]): Unit =
      val within = in(exprs)
      // The same node can be in a window and in its definition, and is one column.
      columns = columns ++ within.columns.filter(column => !columns.exists(_ eq column))
      subqueries = subqueries ++ within.subqueries

    override def visit[S](column: Column, context: S): Unit =
      enter(
        Option(column.getArrayConstructor)
          .flatMap(array => Option(array.getExpressions))
          .toVector
          .flatMap(_.asScala),
      )
      columns = columns :+ column

    override def visit[S](trim: TrimFunction, context: S): Unit =
      enter(SqlString.inputs(trim).toVector)

    override def visit[S](analytic: AnalyticExpression, context: S): Unit =
      enter(
        Vector(
          analytic.getExpression,
          analytic.getFilterExpression,
          analytic.getOffset,
          analytic.getDefaultValue,
        ) ++ Option(analytic.getPartitionExpressionList).toVector.flatMap(_.asScala) ++
          Option(analytic.getOrderByElements).toVector.flatMap(_.asScala).map(_.getExpression) ++
          Option(analytic.getWindowDefinition).toVector.flatMap(SqlNested.windowed),
      )

    override def visit[S](exists: ExistsExpression, context: S): Unit =
      SqlConvert.unwrap(exists.getRightExpression) match
        case select: Select => subqueries = subqueries ++ bodies(select, exists = true)
        case other => enter(Vector(other))

    override def visit[S](select: ParenthesedSelect, context: S): Unit =
      subqueries = subqueries ++ bodies(select, exists = false)

    override def visit[S](select: Select, context: S): Unit =
      subqueries = subqueries ++ bodies(select, exists = false)

  private def bodies(select: Select, exists: Boolean): Vector[Subquery] = select match
    case plain: PlainSelect =>
      val star = SqlConvert.itemsOf(plain).exists(_.getExpression.isInstanceOf[AllColumns])
      Vector(Subquery(plain, star && !exists))
    case brackets: ParenthesedSelect => bodies(brackets.getSelect, exists)
    case set: SetOperationList => set.getSelects.asScala.toVector.flatMap(bodies(_, exists))
    case _ => Vector.empty[Subquery]
