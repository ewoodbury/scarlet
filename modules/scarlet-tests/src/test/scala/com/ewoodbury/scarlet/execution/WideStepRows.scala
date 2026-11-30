package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Test oracle for a wide filter or compute. Filter is a row-wise [[ColumnCompare.allows]] check
 * and then [[ColumnCompare.matches]], keeping a null when the compare is an absence test. Compute
 * evaluates one cell at a time. This does not call [[WidePack.stepPartition]] or the
 * [[WideColumns]] kernels.
 */
private[execution] object WideStepRows:

  def filter(plan: Plan.WideFilterOp): Seq[Partition[WideRow]] =
    val fields = schema(plan.source, "wide filter")
    val kind = fields.lift(plan.ordinal).map(_.kind).getOrElse {
      throw new IllegalArgumentException(
        s"column ${plan.ordinal} outside width ${fields.size}",
      )
    }
    if (!plan.compare.allows(kind)) then
      throw new IllegalArgumentException(
        s"${plan.compare} does not apply to $kind column ${fields.lift(plan.ordinal).map(_.name).getOrElse(String.valueOf(plan.ordinal))}",
      )
    val keepAbsent = plan.compare.keepsAbsent(kind)
    ExecutionService.get.executePartitions(plan.source).map { part =>
      Partition(part.data.iterator.toVector.filter(row => passes(row, plan.ordinal, plan.compare, keepAbsent)))
    }

  def compute(plan: Plan.WideComputeOp): Seq[Partition[WideRow]] =
    val fields = schema(plan.source, "wide compute")
    val kind = ColumnExpr.checked(plan.expr, fields, plan.name)
    val outFields = fields :+ ColumnField(plan.name, kind)
    ExecutionService.get.executePartitions(plan.source).map { part =>
      Partition(
        part.data.iterator.toVector.map { row =>
          WideRow(outFields, row.cells :+ eval(plan.expr, row, kind))
        },
      )
    }

  private def passes(
      row: WideRow,
      ordinal: Int,
      compare: ColumnCompare,
      keepAbsent: Boolean,
  ): Boolean =
    val cell = row.cells.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")
    }
    cell match
      case Cell.Null if keepAbsent => true
      case _ => compare.matches(cell)

  private def eval(expr: ColumnExpr, row: WideRow, kind: ColumnKind): Cell = expr match
    case ColumnExpr.Add(left, right) => arith(row, left, right, kind, "+")
    case ColumnExpr.Sub(left, right) => arith(row, left, right, kind, "-")
    case ColumnExpr.Mul(left, right) => arith(row, left, right, kind, "*")
    case ColumnExpr.Div(left, right) => arith(row, left, right, kind, "/")
    case ColumnExpr.Lit(value) => literal(value)
    case other =>
      throw new IllegalArgumentException(s"test oracle does not evaluate $other")

  private def arith(
      row: WideRow,
      leftAt: Int,
      rightAt: Int,
      kind: ColumnKind,
      op: String,
  ): Cell =
    val left = cellAt(row, leftAt)
    val right = cellAt(row, rightAt)
    (left, right) match
      case (Cell.Null, _) | (_, Cell.Null) => Cell.Null
      case (Cell.Decimal(lp, ls, lv), Cell.Decimal(rp, rs, rv)) =>
        decimal(lv, lp, ls, rv, rp, rs, op)
      case (Cell.Decimal(lp, ls, lv), other) =>
        val (rp, rs, rv) = asDecimal(other)
        decimal(lv, lp, ls, rv, rp, rs, op)
      case (other, Cell.Decimal(rp, rs, rv)) =>
        val (lp, ls, lv) = asDecimal(other)
        decimal(lv, lp, ls, rv, rp, rs, op)
      case _ =>
        kind match
          case ColumnKind.Int32 => Cell.Int32(intOp(asInt(left), asInt(right), op))
          case ColumnKind.Int64 => Cell.Int64(longOp(asLong(left), asLong(right), op))
          case ColumnKind.Float32 => Cell.Float32(floatOp(asFloat(left), asFloat(right), op))
          case ColumnKind.Float64 => Cell.Float64(doubleOp(asDouble(left), asDouble(right), op))
          case ColumnKind.Decimal(_, _) =>
            val (lp, ls, lv) = asDecimal(left)
            val (rp, rs, rv) = asDecimal(right)
            decimal(lv, lp, ls, rv, rp, rs, op)
          case other => throw new IllegalArgumentException(s"compute of $other is not supported")

  private def decimal(
      left: Long,
      leftPrecision: Int,
      leftScale: Int,
      right: Long,
      rightPrecision: Int,
      rightScale: Int,
      op: String,
  ): Cell =
    val (value, kind) = op match
      case "+" => DecimalRules.add(left, leftPrecision, leftScale, right, rightPrecision, rightScale)
      case "-" =>
        DecimalRules.subtract(left, leftPrecision, leftScale, right, rightPrecision, rightScale)
      case "*" =>
        DecimalRules.multiply(left, leftPrecision, leftScale, right, rightPrecision, rightScale)
      case "/" =>
        DecimalRules.divide(left, leftPrecision, leftScale, right, rightPrecision, rightScale)
      case other => throw new IllegalArgumentException(s"decimal op $other is not supported")
    kind match
      case ColumnKind.Decimal(precision, scale) => Cell.Decimal(precision, scale, value)
      case other => throw new IllegalArgumentException(s"decimal result was $other")

  private def literal(value: ColumnLiteral): Cell = value match
    case ColumnLiteral.Int32(v) => Cell.Int32(v)
    case ColumnLiteral.Int64(v) => Cell.Int64(v)
    case ColumnLiteral.Float64(v) => Cell.Float64(v)
    case ColumnLiteral.Utf8(v) => Cell.Utf8(v)
    case ColumnLiteral.Bool(v) => Cell.Bool(v)
    case ColumnLiteral.Decimal(precision, scale, v) => Cell.Decimal(precision, scale, v)
    case other => throw new IllegalArgumentException(s"literal $other is a list, not a cell")

  private def intOp(left: Int, right: Int, op: String): Int = op match
    case "+" => left + right
    case "-" => left - right
    case "*" => left * right
    case "/" =>
      if right == 0 then throw new IllegalArgumentException("divide by zero") else left / right
    case other => throw new IllegalArgumentException(s"int op $other is not supported")

  private def longOp(left: Long, right: Long, op: String): Long = op match
    case "+" => left + right
    case "-" => left - right
    case "*" => left * right
    case "/" =>
      if right == 0L then throw new IllegalArgumentException("divide by zero") else left / right
    case other => throw new IllegalArgumentException(s"long op $other is not supported")

  private def floatOp(left: Float, right: Float, op: String): Float = op match
    case "+" => left + right
    case "-" => left - right
    case "*" => left * right
    case "/" =>
      if right == 0.0f then throw new IllegalArgumentException("divide by zero")
      else left / right
    case other => throw new IllegalArgumentException(s"float op $other is not supported")

  private def doubleOp(left: Double, right: Double, op: String): Double = op match
    case "+" => left + right
    case "-" => left - right
    case "*" => left * right
    case "/" =>
      if right == 0.0 then throw new IllegalArgumentException("divide by zero") else left / right
    case other => throw new IllegalArgumentException(s"double op $other is not supported")

  private def asInt(cell: Cell): Int = cell match
    case Cell.Int32(value) => value
    case other => throw new IllegalArgumentException(s"expected int, found $other")

  private def asLong(cell: Cell): Long = cell match
    case Cell.Int32(value) => value.toLong
    case Cell.Int64(value) => value
    case other => throw new IllegalArgumentException(s"expected long, found $other")

  private def asFloat(cell: Cell): Float = cell match
    case Cell.Float32(value) => value
    case Cell.Int32(value) => value.toFloat
    case Cell.Int64(value) => value.toFloat
    case other => throw new IllegalArgumentException(s"expected float, found $other")

  private def asDouble(cell: Cell): Double = cell match
    case Cell.Float64(value) => value
    case Cell.Float32(value) => value.toDouble
    case Cell.Int32(value) => value.toDouble
    case Cell.Int64(value) => value.toDouble
    case other => throw new IllegalArgumentException(s"expected double, found $other")

  private def asDecimal(cell: Cell): (Int, Int, Long) = cell match
    case Cell.Decimal(precision, scale, value) => (precision, scale, value)
    case Cell.Int32(value) => (10, 0, value.toLong)
    case Cell.Int64(value) => (18, 0, value)
    case other => throw new IllegalArgumentException(s"expected decimal, found $other")

  private def cellAt(row: WideRow, ordinal: Int): Cell =
    row.cells.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")
    }

  private def schema(plan: Plan[WideRow], what: String): Vector[ColumnField] =
    WideFields.known(plan).getOrElse {
      throw new IllegalArgumentException(s"$what has no schema")
    }
