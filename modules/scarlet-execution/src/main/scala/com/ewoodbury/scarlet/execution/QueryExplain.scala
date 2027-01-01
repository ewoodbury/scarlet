package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.internal.{JoinKey, Plan, StreamedPartitions, UserFunction}

/**
 * The stable, readable string `explain` returns: the bound plan as execution lowers it, the path
 * [[PhysicalPlanner.lower]] chooses for it, and — when the plan is refused — the one-line refusal
 * reason [[LoweringTrace]] records, captured without printing to stderr and without the trace
 * flag. Nothing here executes the plan: `lower` decides, it does not run, and binding a table scan
 * only opens its streamed cursor lazily, so a later action still reads the scan once.
 *
 * The plan tree masks what varies per run or holds data: functions, partitions, and other
 * collections render as their simple class name, so the string stays deterministic. Case names and
 * primitive fields render as they are. A [[StreamedPartitions]] cursor renders as a token: it is
 * one-shot, so rendering must never iterate it.
 */
private[execution] object QueryExplain:

  def of(plan: Plan[?], query: QueryContext): String =
    // Pushdown hints and cardinality come from the plan as held: binding replaces table scans
    // with streamed sources, which carry neither.
    val hints = pushdownLines(plan) + cardinalityLines(plan)
    TableScanRun.withBound(plan) { bound =>
      val decided =
        LoweringTrace.captured(bound)(candidate => PhysicalPlanner.lower(candidate, query))
      val functions = functionNames(bound)
      val functionPart =
        if functions.isEmpty then ""
        else "\nfunctions:\n" + functions.map(name => s"  $name").mkString("\n")
      val planPart = ("plan:" +: lines(bound, 0)).mkString("\n") + functionPart + hints
      decided._1 match
        case Some(physical) =>
          planPart + "\npath: columnar\nphysical:\n" + PhysicalOpShape.of(physical)
        case None =>
          planPart + "\npath: row fallback\nreason: " + decided._2
    }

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

  /**
   * Estimated row counts (`~rows`) for every plan node that has one: a `RelOp` from
   * [[Cardinality]], a table scan from its source's `estimatedRows`. Omitted when no node in the
   * plan knows an estimate.
   */
  private def cardinalityLines(plan: Plan[?]): String =
    val estimates = plansOf(plan).flatMap {
      case op: Plan.RelOp[?] =>
        val estimate = Cardinality.estimate(op.rel)
        if estimate == Cardinality.Unknown then Nil
        else Vector(s"  ${op.rel.productPrefix}: ~$estimate rows")
      case scan: Plan.TableScan =>
        scan.source.estimatedRows.map(rows => s"  TableScan: ~$rows rows").toVector
      case _ => Vector.empty[String]
    }
    if estimates.isEmpty then "" else "\ncardinality:\n" + estimates.mkString("\n")

  /** Every plan node in `plan`, parents before children, without reading any partitions. */
  private def plansOf(plan: Plan[?]): List[Plan[?]] = plan match
    case _: Plan.Source[?] | _: Plan.TableScan => List(plan)
    case op: Plan.RelOp[?] => plan +: op.sources.toList.flatMap(plansOf)
    case op: Plan.CoGroupOp[?, ?, ?] => plan +: (plansOf(op.left) ++ plansOf(op.right))
    case op: Plan.MapOp[?, ?] => plan +: plansOf(op.source)
    case op: Plan.FilterOp[?] => plan +: plansOf(op.source)
    case op: Plan.FlatMapOp[?, ?] => plan +: plansOf(op.source)
    case op: Plan.FlatMapValuesOp[?, ?, ?] => plan +: plansOf(op.source)
    case op: Plan.MapPartitionsOp[?, ?] => plan +: plansOf(op.source)
    case op: Plan.RepartitionOp[?] => plan +: plansOf(op.source)
    case op: Plan.CoalesceOp[?] => plan +: plansOf(op.source)
    case op: Plan.PartitionByOp[?, ?] => plan +: plansOf(op.source)
    case op: Plan.SortByOp[?, ?] => plan +: plansOf(op.source)

  /** One value per line, two spaces per depth. Only products, primitives, and plans recurse. */
  private def lines(value: Any, depth: Int): List[String] =
    val pad = "  " * depth
    value match
      // A one-shot cursor: render as a token, never iterate it.
      case _: StreamedPartitions => List(pad + "<StreamedPartitions>")
      case key: JoinKey =>
        (pad + "JoinKey") +: (key.ordinal +: key.more).toList.map(pad + "  " + _)
      case function: UserFunction => List(pad + function.name)
      // A collection of plans recurses; any other collection holds data or varies per run, so
      // it renders as its size only, never as a nested `::` tree or a class name.
      case iterable: Iterable[?] if iterable.nonEmpty && iterable.forall(isPlan) =>
        iterable.toList.flatMap((field: Any) => lines(field, depth))
      case iterable: Iterable[?] if iterable.nonEmpty =>
        List(pad + s"<${iterable.size} items>")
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
      case other => List(pad + opaque(other))

  /** User function names in a plan, in first-seen order, without duplicates. */
  private def functionNames(plan: Plan[?]): Vector[String] =
    plansOf(plan)
      .collect { case op: Plan.RelOp[?] => op.rel }
      .flatMap(functionsIn)
      .toVector
      .distinct

  private def functionsIn(value: Any): Vector[String] = value match
    case function: UserFunction => Vector(function.name)
    case product: Product => product.productIterator.toVector.flatMap(functionsIn)
    case items: Iterable[?] => items.toVector.flatMap(functionsIn)
    case _ => Vector.empty[String]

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
