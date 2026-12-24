package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.internal.Plan

/**
 * The stable, readable string `explain` returns: the plan as the collection holds it, the path
 * [[PhysicalPlanner.lower]] chooses for it, and — when the plan is refused — the one-line refusal
 * reason [[LoweringTrace]] records, captured without printing to stderr and without the trace
 * flag. Nothing here executes the plan: `lower` decides, it does not run.
 *
 * The plan tree masks what varies per run or holds data: functions, partitions, and other
 * collections render as their simple class name, so the string stays deterministic. Case names and
 * primitive fields render as they are.
 */
private[execution] object QueryExplain:

  def of(plan: Plan[?], query: QueryContext): String =
    val decided =
      LoweringTrace.captured(plan)(candidate => PhysicalPlanner.lower(candidate, query))
    val planPart = ("plan:" +: lines(plan, 0)).mkString("\n") + pushdownLines(plan)
    decided._1 match
      case Some(physical) =>
        planPart + "\npath: columnar\nphysical:\n" + PhysicalOpShape.of(physical)
      case None =>
        planPart + "\npath: row fallback\nreason: " + decided._2

  /** Pushed hints per table scan, omitted when the plan has no table scan. */
  private def pushdownLines(plan: Plan[?]): String =
    val scans = TableScanRun.pushdowns(plan)
    if scans.isEmpty then ""
    else
      val rows = scans.flatMap { scan =>
        val projection = scan.projection.fold("none")(_.mkString(", "))
        val predicates = scan.predicate.fold("none")(TableScanRun.describePredicate)
        val limit = scan.limit.fold("none")(_.toString)
        Vector(
          s"  scan ${scan.index}:",
          s"    projection: $projection",
          s"    predicates: $predicates",
          s"    limit: $limit",
        )
      }
      "\npushdown:\n" + rows.mkString("\n")

  /** One value per line, two spaces per depth. Only products, primitives, and plans recurse. */
  private def lines(value: Any, depth: Int): List[String] =
    val pad = "  " * depth
    value match
      case product: Product if product.productArity > 0 =>
        val fields: List[Any] = product.productIterator.toList
        (pad + product.productPrefix) +: fields.flatMap((field: Any) => lines(field, depth + 1))
      case product: Product => List(pad + product.productPrefix)
      case boolean: Boolean => List(pad + boolean.toString)
      case int: Int => List(pad + int.toString)
      case long: Long => List(pad + long.toString)
      case double: Double => List(pad + double.toString)
      case text: String => List(pad + "\"" + text + "\"")
      case char: Char => List(pad + char.toString)
      case plans: Iterable[?] if plans.nonEmpty && plans.forall(isPlan) =>
        plans.toList.flatMap((field: Any) => lines(field, depth))
      case other => List(pad + opaque(other))

  /** `null` renders as itself; anything else masks to its simple class name. */
  private def opaque(value: Any): String =
    value match
      case ref: AnyRef => named(ref)
      case _ => "null"

  private def named(ref: AnyRef): String =
    val name = ref.getClass.getSimpleName
    // A synthetic lambda carries a per-run identity, so it renders as one stable token.
    if name.contains("$Lambda") then "<function>" else s"<$name>"

  private def isPlan(value: Any): Boolean = value match
    case _: Plan[?] => true
    case _ => false
