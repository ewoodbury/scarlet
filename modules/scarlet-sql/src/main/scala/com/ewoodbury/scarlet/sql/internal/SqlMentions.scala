package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.Function
import net.sf.jsqlparser.statement.Statement
import net.sf.jsqlparser.statement.select.{AllColumns, AllTableColumns, FunctionAllColumns}
import net.sf.jsqlparser.util.deparser.{ExpressionDeParser, SelectDeParser, StatementDeParser}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, Row}

/**
 * The column names a statement can read. A statement reaches a table column only by its name, by
 * `*`, or by a natural join, so a table column whose name is nowhere in the text is never read.
 */
private[sql] final class SqlMentions private (val rendering: String, wildcard: Boolean):

  private val text = rendering.toLowerCase(Locale.ENGLISH)
  private val everything = wildcard || text.contains("natural")

  /**
   * Ordinals of `rows` that hold a table column the statement never names. A computed or renamed
   * column is never one of them.
   */
  def unread(rows: Dataset[Row]): Set[Int] =
    if everything then Set.empty
    else
      SqlMentions.tableColumns(DatasetPlans.plan(rows)).fold(Set.empty[Int]) { columns =>
        columns.zipWithIndex.collect {
          case (Some(name), ordinal) if !mayName(name) => ordinal
        }.toSet
      }

  /** A name inside a longer word counts, and so does one the text may spell with an escape. */
  private def mayName(name: String): Boolean =
    val plain = name.nonEmpty && name.forall { letter =>
      letter == '_' || (letter < 128 && Character.isLetterOrDigit(letter))
    }
    !plain || text.contains(name.toLowerCase(Locale.ENGLISH))

private[sql] object SqlMentions:

  /** The statement rendered the way the parser prints it. */
  def of(statement: Statement): SqlMentions =
    val buffer = new java.lang.StringBuilder
    val expressions = new Stars
    val selects = new SelectDeParser(expressions, buffer)
    expressions.setSelectVisitor(selects)
    expressions.setBuilder(buffer)
    val statements = new StatementDeParser(expressions, selects, buffer)
    val _ = statement.accept(statements)
    new SqlMentions(buffer.toString, expressions.found)

  /** Notes a `*` that stands for columns. The one in `count(*)` does not. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  private final class Stars extends ExpressionDeParser:
    var found = false

    override def visit[S](all: AllColumns, context: S): java.lang.StringBuilder =
      found = true
      super.visit(all, context)

    override def visit[S](all: AllTableColumns, context: S): java.lang.StringBuilder =
      found = true
      super.visit(all, context)

    override def visit[S](all: FunctionAllColumns, context: S): java.lang.StringBuilder =
      found = true
      super.visit(all, context)

    override def visit[S](function: Function, context: S): java.lang.StringBuilder =
      val before = found
      val out = super.visit(function, context)
      val arguments = function.getParameters
      if "count".equalsIgnoreCase(function.getName) && arguments != null &&
        arguments.size == 1 && isStar(arguments.get(0))
      then found = before
      out

    private def isStar(argument: AnyRef): Boolean = argument match
      case _: AllTableColumns => false
      case _: AllColumns => true
      case _ => false

  /** For each output column, the table column it holds unchanged and under the same name. */
  private def tableColumns(plan: Plan[?]): Option[Vector[Option[String]]] = plan match
    case Plan.RelOp(rel, _) => passed(rel)
    case Plan.TableScan(source) => Some(named(source.schema))
    case _ => None

  private def named(fields: Vector[ColumnField]): Vector[Option[String]] =
    fields.map(field => Some(field.name))

  private def passed(rel: Rel): Option[Vector[Option[String]]] = rel match
    case Rel.Scan(schema, _) if schema.fields.nonEmpty => Some(named(schema.fields))
    case Rel.Filter(input, _, _) => passed(input)
    case Rel.Sort(input, _, None) => passed(input)
    case Rel.Limit(input, _, _) => passed(input)
    case Rel.Project(input, spec, None) =>
      passed(input).map { from =>
        spec.map {
          case (Expr.Col(source), name) => from.lift(source).flatten.filter(_ == name)
          case _ => None
        }
      }
    case Rel.Join(left, right, _, rightKey, _, _, JoinPlace.Wide, _) =>
      for
        first <- passed(left)
        second <- passed(right)
      yield first ++ second.patch(rightKey.ordinal, Nil, 1)
    case other => WideFields.knownRel(other).map(_.map(_ => None))
