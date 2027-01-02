package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.OldOracleJoinBinaryExpression
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.Statement
import net.sf.jsqlparser.statement.create.table.ColDataType
import net.sf.jsqlparser.statement.select.*
import net.sf.jsqlparser.util.deparser.{ExpressionDeParser, SelectDeParser, StatementDeParser}

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * Clauses the parser accepts and the binder never reads.
 *
 * The parser knows many dialects, and it stores a clause in a field the binder may not look at.
 * The query would then run as if the clause were not there. Each such field is refused by name
 * here, once per parse, wherever it is in the statement. A hint comment is not a clause.
 */
private[sql] object SqlClauses:

  def check(statement: Statement): Unit =
    val buffer = new java.lang.StringBuilder
    val expressions = new Expressions
    val selects = new Selects(expressions, buffer)
    expressions.setSelectVisitor(selects)
    expressions.setBuilder(buffer)
    val _ = statement.accept(new StatementDeParser(expressions, selects, buffer))

  /**
   * For a subquery that is rewritten as a join instead of run as a select. That rewrite reads the
   * select list, FROM, and WHERE, so anything that would drop or change a row is refused.
   */
  def refuseTail(plain: PlainSelect): Unit =
    refuse(present(plain.getWithItemsList), "WITH in this subquery")
    refuseRowTail(plain)

  /** [[refuseTail]], for a rewrite that binds the subquery's own WITH. */
  def refuseRowTail(plain: PlainSelect): Unit =
    refuse(plain.getQualify != null, "QUALIFY in this subquery")
    refuse(plain.getLimit != null, "LIMIT in this subquery")
    refuse(plain.getOffset != null, "OFFSET in this subquery")
    refuse(plain.getFetch != null, "FETCH in this subquery")

  /** [[refuseTail]], for a rewrite that does not read GROUP BY or HAVING either. */
  def refuseGroupedTail(plain: PlainSelect): Unit =
    refuse(plain.getGroupBy != null, "GROUP BY in this subquery")
    refuse(plain.getHaving != null, "HAVING in this subquery")
    refuseTail(plain)

  /** One arm of a recursive WITH. The parser puts a last LIMIT on the arm, not on the union. */
  def refuseArmTail(plain: PlainSelect): Unit =
    refuse(plain.getLimit != null, "LIMIT in a recursive WITH")
    refuse(plain.getOffset != null, "OFFSET in a recursive WITH")
    refuse(plain.getFetch != null, "FETCH in a recursive WITH")

  /** The steps of a recursive WITH run one at a time, so nothing reads a clause after the last. */
  def refuseSetTail(set: SetOperationList): Unit =
    refuse(present(set.getOrderByElements), "ORDER BY in a recursive WITH")
    refuse(set.getLimit != null, "LIMIT in a recursive WITH")
    refuse(set.getOffset != null, "OFFSET in a recursive WITH")
    refuse(set.getFetch != null, "FETCH in a recursive WITH")
    refuse(present(set.getWithItemsList), "WITH inside a recursive WITH")

  private def refuse(found: Boolean, clause: String): Unit =
    if found then throw ScarletFailure.unsupported(s"$clause is not supported")

  private def present(list: java.util.List[?]): Boolean = list != null && !list.isEmpty

  /** Fields every kind of select has. */
  private def select(node: Select): Unit =
    if node.getForMode != null then refuse(true, s"FOR ${node.getForMode.getValue}")
    refuse(node.getForClause != null, "a FOR clause")
    refuse(node.getIsolation != null, "WITH isolation")
    refuse(node.getLimitBy != null, "LIMIT BY")
    refuse(node.getLimit != null && node.getLimit.getByExpressions != null, "LIMIT BY")
    refuse(node.isOracleSiblings, "ORDER SIBLINGS BY")
    refuse(node.getPivot != null, "PIVOT")
    refuse(node.getUnPivot != null, "UNPIVOT")

  /** FINAL is a no-op after the last relation of a comma list, as DuckDB allows. */
  private def finalRelation(item: FromItem): Boolean =
    item match
      case _: Table | _: ParenthesedSelect => item.getAlias == null
      case _ => false

  private def bareFinal(plain: PlainSelect): Boolean =
    val joins = plain.getJoins
    if joins == null || joins.isEmpty then finalRelation(plain.getFromItem)
    else
      val all = joins.asScala.toList
      all.forall(_.isSimple) && all.lastOption.exists(j => finalRelation(j.getRightItem))

  private def plainSelect(plain: PlainSelect): Unit =
    refuse(present(plain.getIntoTables) || plain.getIntoTempTable != null, "SELECT INTO")
    refuse(present(plain.getLateralViews), "LATERAL VIEW")
    refuse(plain.isUsingFinal && !bareFinal(plain), "FINAL")
    refuse(plain.isUsingOnly, "FROM ONLY")
    refuse(plain.getSampleClause != null, "SAMPLE")
    refuse(plain.getOptimizeFor != null, "OPTIMIZE FOR")
    refuse(plain.getTop != null, "TOP")
    refuse(plain.getSkip != null, "SKIP")
    refuse(plain.getFirst != null, "FIRST")
    refuse(plain.getMySqlHintStraightJoin, "STRAIGHT_JOIN")
    refuse(plain.getMySqlSqlCalcFoundRows, "SQL_CALC_FOUND_ROWS")
    refuse(plain.getMySqlSqlCacheFlag != null, "SQL_CACHE")
    refuse(plain.getBigQuerySelectQualifier != null, "SELECT AS STRUCT or AS VALUE")
    refuse(plain.getOracleHierarchical != null, "CONNECT BY")
    refuse(plain.getPreferringClause != null, "PREFERRING")
    refuse(plain.getForXmlPath != null, "FOR XML PATH")
    refuse(plain.getKsqlWindow != null, "a stream WINDOW")
    refuse(plain.isEmitChanges, "EMIT CHANGES")

  /** The binder reads only the select or the values inside the brackets. */
  private def bracketed(node: Select): Unit =
    refuse(present(node.getWithItemsList), "WITH before a bracketed query")
    refuse(present(node.getOrderByElements), "ORDER BY after a bracketed query")
    refuse(node.getLimit != null, "LIMIT after a bracketed query")
    refuse(node.getOffset != null, "OFFSET after a bracketed query")
    refuse(node.getFetch != null, "FETCH after a bracketed query")

  private def fromItem(item: FromItem): Unit = item match
    case table: Table =>
      refuse(qualifiedTable(table), "a schema or database name")
      refuse(table.getIndexHint != null, "an index hint")
      refuse(table.getSqlServerHints != null, "a table hint")
      refuse(table.getSampleClause != null, "SAMPLE")
    case values: Values =>
      refuse(values.getSampleClause != null, "SAMPLE")
    case brackets: ParenthesedFromItem =>
      refuse(present(brackets.getJoins), "a bracketed join")
      refuse(brackets.getSampleClause != null, "SAMPLE")
      refuse(brackets.getPivot != null, "PIVOT")
      refuse(brackets.getUnPivot != null, "UNPIVOT")
    case _ => ()

  /** With no `@`, the parser gives the table's own name as the link name. */
  private def qualifiedTable(table: Table): Boolean =
    named(table.getSchemaName) || named(table.getDatabaseName) ||
      (named(table.getDBLinkName) && table.getDBLinkName != table.getName)

  private def named(part: String): Boolean = part != null && part.nonEmpty

  private def join(node: Join): Unit =
    val on = node.getOnExpressions
    refuse(on != null && on.size > 1, "a join with several ON clauses")
    refuse(node.isGlobal, "GLOBAL JOIN")
    refuse(node.isStraight, "STRAIGHT_JOIN")
    refuse(node.isWindowJoin, "a JOIN with WITHIN")
    refuse(node.getJoinHint != null, "a join hint")
    refuse(
      node.isOuter && !node.isLeft && !node.isRight && !node.isFull && !node.isApply,
      "OUTER JOIN without LEFT",
    )

  private val orderFree: Set[String] =
    Set(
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
    )

  private def lower(name: String): String =
    Option(name).getOrElse("").toLowerCase(java.util.Locale.ROOT)

  /** `N'a'` is `'a'`, and so is `E'a'` until it holds an escape. */
  private def prefixed(value: StringValue): Boolean =
    Option(value.getPrefix).map(lower) match
      case None | Some("n") => false
      case Some("e") => value.getValue.contains("\\")
      case _ => true

  private def function(node: Function): Unit =
    refuse(
      present(node.getOrderByElements) && !orderFree.contains(lower(node.getName)),
      "ORDER BY in this function",
    )
    refuse(node.getLimit != null, "LIMIT in a function")
    refuse(node.getHavingClause != null, "HAVING in a function")
    refuse(node.getKeep != null, "KEEP")
    refuse(
      node.getNullHandling != null || node.isIgnoreNullsOutside,
      "IGNORE NULLS or RESPECT NULLS here",
    )
    refuse(node.getOnOverflowTruncate != null, "ON OVERFLOW")
    refuse(node.getExtraKeyword != null, "a keyword before a function argument")
    refuse(node.getAttribute != null, "an attribute of a function's result")

  private def cast(node: CastExpression): Unit =
    val keyword = Option(node.keyword).getOrElse("").toUpperCase(java.util.Locale.ROOT)
    refuse(keyword == "SAFE_CAST", keyword)
    refuse(present(node.getColumnDefinitions), "CAST to ROW")
    Option(node.getColDataType).foreach(dataType)

  private def dataType(typ: ColDataType): Unit =
    val fixed = Option(typ.getArrayData).exists(dims => dims.asScala.exists(_ != null))
    refuse(fixed, "a fixed-size array type")
    refuse(typ.getCharacterSet != null, "CHARACTER SET")

  private final class Selects(expressions: Expressions, buffer: java.lang.StringBuilder)
      extends SelectDeParser(expressions, buffer):

    override def visit[S](plain: PlainSelect, context: S): java.lang.StringBuilder =
      select(plain)
      plainSelect(plain)
      Option(plain.getWindowDefinitions).foreach(_.asScala.foreach(expressions.window))
      super.visit(plain, context)

    override def visit[S](item: WithItem[?], context: S): java.lang.StringBuilder =
      item.getParenthesedStatement match
        case _: ParenthesedSelect => ()
        case _ => refuse(true, "a WITH that is not a select")
      super.visit(item, context)

    override def visit[S](set: SetOperationList, context: S): java.lang.StringBuilder =
      select(set)
      super.visit(set, context)

    override def visit[S](node: ParenthesedSelect, context: S): java.lang.StringBuilder =
      select(node)
      bracketed(node)
      refuse(node.getSampleClause != null, "SAMPLE")
      super.visit(node, context)

    override def visit[S](values: Values, context: S): java.lang.StringBuilder =
      select(values)
      bracketed(values)
      fromItem(values)
      super.visit(values, context)

    override def visit[S](table: Table, context: S): java.lang.StringBuilder =
      fromItem(table)
      super.visit(table, context)

    override def visit[S](table: TableFunction, context: S): java.lang.StringBuilder =
      refuse(!Option(table.getPrefix).forall(lower(_) == "lateral"), table.getPrefix)
      refuse(table.getWithClause != null, s"WITH ${table.getWithClause}")
      val _ = table.getFunction.accept(expressions, context)
      super.visit(table, context)

    override def visit[S](brackets: ParenthesedFromItem, context: S): java.lang.StringBuilder =
      fromItem(brackets)
      super.visit(brackets, context)

    override def deparseJoin(node: Join): Unit =
      join(node)
      super.deparseJoin(node)

  private final class Expressions extends ExpressionDeParser:

    override def visit[S](column: Column, context: S): java.lang.StringBuilder =
      refuse(column.getCommentText != null, "a column comment")
      SqlNested.mark(column)
      super.visit(column, context)

    override def visit[S](node: Function, context: S): java.lang.StringBuilder =
      function(node)
      super.visit(node, context)

    override def visit[S](node: CastExpression, context: S): java.lang.StringBuilder =
      cast(node)
      super.visit(node, context)

    override def visit[S](value: StringValue, context: S): java.lang.StringBuilder =
      refuse(prefixed(value), "a string prefix")
      super.visit(value, context)

    override def visit[S](node: AnalyticExpression, context: S): java.lang.StringBuilder =
      refuse(
        present(node.getFuncOrderBy) && !orderFree.contains(lower(node.getName)),
        "ORDER BY in a window function",
      )
      refuse(node.getOnOverflowTruncate != null, "ON OVERFLOW")
      Option(node.getWindowDefinition).foreach(window)
      super.visit(node, context)

    /** The renderer prints a window without visiting what is in it. */
    def window(definition: WindowDefinition): Unit =
      Option(definition.getPartitionExpressionList).foreach(_.asScala.foreach { expression =>
        val _ = expression.accept(this, ())
      })
      Option(definition.getOrderByElements).foreach(_.asScala.foreach { element =>
        val _ = element.getExpression.accept(this, ())
      })

    override def deparse[S](
        node: OldOracleJoinBinaryExpression,
        operator: String,
        context: S,
    ): java.lang.StringBuilder =
      refuse(node.getOldOracleJoinSyntax != 0, "a (+) join")
      refuse(node.getOraclePriorPosition != 0, "PRIOR")
      super.deparse(node, operator, context)
