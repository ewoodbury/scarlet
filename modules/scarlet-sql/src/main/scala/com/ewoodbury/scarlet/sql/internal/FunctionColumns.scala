package com.ewoodbury.scarlet.sql.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.javaapi.sql.SqlFunction

/**
 * Vectorized user-function columns over a wide Scala `Dataset[Row]` (a `Table`).
 *
 * Each call lowers to the same [[ColumnExpr.UserCall]] node and per-function hidden loop the SQL
 * binder uses. Input columns are matched by name and resolved once when the plan is built. Only
 * the lossless argument conversions (`int` to `long` and `int` to `double`) are added as casts. A
 * missing column, a wrong arity, an unconvertible argument, or a non-boolean filter function is
 * refused before any action runs.
 */
private[scarlet] object FunctionColumns:

  def append(
      table: Dataset[Row],
      name: String,
      function: SqlFunction,
      columns: Vector[String],
  ): Dataset[Row] =
    val checkedTable = Option(table).getOrElse {
      throw ScarletFailure.user("table must not be null")
    }
    val checkedName = Option(name).filter(_.nonEmpty).getOrElse {
      throw ScarletFailure.user("a function column name must not be empty")
    }
    val checkedFunction = Option(function).getOrElse {
      throw ScarletFailure.user(s"SQL function $checkedName must not be null")
    }
    val checkedColumns = checkColumns(columns)
    val user = SqlFunction.resolve(checkedName, checkedFunction)
    val plan = DatasetPlans.plan(checkedTable)
    val fields = fieldsOf(plan)
    if fields.exists(_.name == checkedName) then
      throw ScarletFailure.user(s"column $checkedName already exists")
    val argument = call(user, fields, checkedColumns)
    val kept = fields.zipWithIndex.map((field, ordinal) => Expr.Col(ordinal) -> field.name)
    val kind = Expr
      .kind(argument, fields)
      .getOrElse(
        throw ScarletFailure.user(s"function ${user.name} does not apply to the input columns"),
      )
    val (rel, sources) = WideRel.of(plan)
    val built = Rel.Project(rel, kept :+ (argument -> checkedName))
    WideFields.remember(built, fields :+ ColumnField(checkedName, kind))
    DatasetPlans(Plan.RelOp(built, sources))

  def filter(
      table: Dataset[Row],
      function: SqlFunction,
      columns: Vector[String],
  ): Dataset[Row] =
    val checkedTable = Option(table).getOrElse {
      throw ScarletFailure.user("table must not be null")
    }
    val checkedFunction = Option(function).getOrElse {
      throw ScarletFailure.user("SQL function filter must not be null")
    }
    val checkedColumns = checkColumns(columns)
    val user = SqlFunction.resolve("filter", checkedFunction)
    if user.resultKind != ColumnKind.Bool then
      throw ScarletFailure.user(
        s"filter function ${user.name} must return boolean, found ${user.resultKind}",
      )
    val plan = DatasetPlans.plan(checkedTable)
    val fields = fieldsOf(plan)
    val argument = call(user, fields, checkedColumns)
    val kept = fields.zipWithIndex.map((field, ordinal) => Expr.Col(ordinal) -> field.name)
    val (rel, sources) = WideRel.of(plan)
    val temp = tempName(fields)
    val withFlag = Rel.Project(rel, kept :+ (argument -> temp))
    val flagFields = fields :+ ColumnField(temp, ColumnKind.Bool)
    WideFields.remember(withFlag, flagFields)
    val filtered = Rel.Filter(
      withFlag,
      fields.size,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
    )
    WideFields.remember(filtered, flagFields)
    val dropped = Rel.Project(filtered, kept)
    WideFields.remember(dropped, fields)
    DatasetPlans(Plan.RelOp(dropped, sources))

  private def fieldsOf(plan: Plan[Row]): Vector[ColumnField] =
    WideFields
      .known(plan)
      .getOrElse(
        throw ScarletFailure.user("a function column needs known input columns"),
      )

  private def call(
      user: UserFunction,
      fields: Vector[ColumnField],
      columns: Vector[String],
  ): Expr =
    if columns.length != user.arguments.length then
      throw ScarletFailure.user(
        s"function ${user.name} expects ${user.arguments.length} arguments, found ${columns.length}",
      )
    val arguments = columns.zipWithIndex.map { (columnName, index) =>
      val ordinal = fields.indexWhere(_.name == columnName)
      if ordinal < 0 then throw ScarletFailure.user(s"column $columnName does not exist")
      val actual = fields.lift(ordinal).map(_.kind).getOrElse(ColumnKind.Int32)
      expectedArgument(user, index, actual) match
        case target if target == actual => Expr.Col(ordinal)
        case target => Expr.Call(ColumnExpr.Cast(0, target), Vector(Expr.Col(ordinal)))
    }
    Expr.Call(ColumnExpr.UserCall(user, user.arguments.indices.toVector, None), arguments)

  private def expectedArgument(
      user: UserFunction,
      index: Int,
      actual: ColumnKind,
  ): ColumnKind =
    val expected = user.arguments
      .lift(index)
      .getOrElse(throw ScarletFailure.user(s"function ${user.name} has no argument $index"))
    user.argumentTarget(index, actual) match
      case Some(target) => target
      case None =>
        throw ScarletFailure.unsupported(
          s"function ${user.name} argument ${index + 1} is $actual; expected ${expected.javaClass.getSimpleName}",
        )

  private def tempName(fields: Vector[ColumnField]): String =
    Iterator
      .from(0)
      .map(index => s"__function_filter$index")
      .find(name => !fields.exists(_.name == name))
      .getOrElse("__function_filter")

  private def checkColumns(columns: Vector[String]): Vector[String] =
    val checked = Option(columns).getOrElse {
      throw ScarletFailure.user("column names must not be null")
    }
    checked.map { name =>
      Option(name).getOrElse {
        throw ScarletFailure.user("a column name must not be null")
      }
    }
