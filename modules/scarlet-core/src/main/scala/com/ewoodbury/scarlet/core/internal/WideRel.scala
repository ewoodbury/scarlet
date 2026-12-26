package com.ewoodbury.scarlet.core.internal

import java.util.IdentityHashMap

import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * The relational tree stored on a wide collection, plus the scans that feed it.
 *
 * A source with a schema is a scan of its partitions. A source with no schema, and a typed row
 * child, is a scan whose schema is discovered when the job runs. A [[Plan.RelOp]] is already that
 * tree. An older wide node is read once. Nothing is executed.
 */
private[scarlet] object WideRel:

  def of(plan: Plan[Row]): (Rel, Vector[Plan[?]]) = plan match
    case Plan.RelOp(rel, sources, _) => (rel, sources)
    case scan: Plan.TableScan =>
      (Rel.Scan(Schema(scan.source.schema), scan.source.estimatedRows), Vector(scan))
    case source: Plan.Source[Row] =>
      val schema = WideFields.known(source).map(Schema.apply).getOrElse(Schema.empty)
      (Rel.Scan(schema, knownRows(source)), Vector(source))
    case other =>
      RelOf.fromWide(other) match
        case Some(rel) => (rel, PlanOf.sources(other))
        case None => (Rel.Scan(Schema.empty), Vector(other))

  /** Sum of stored partition sizes. Unknown when any partition does not know its size. */
  private def knownRows(source: Plan.Source[Row]): Option[Long] =
    source.partitions match
      case _: StreamedPartitions => None
      case _ =>
        source.partitions.foldLeft(Option(0L)) { (total, part) =>
          val size = part.data.knownSize
          if size < 0 then None else total.map(_ + size.toLong)
        }

  /** The simplify memo carried by a `RelOp` plan, or a fresh one for any other plan shape. */
  def simplifyCacheOf(plan: Plan[?]): IdentityHashMap[Rel, Rel] = plan match
    case op: Plan.RelOp[?] => op.simplifyCache
    case _ => new IdentityHashMap[Rel, Rel]()

  def map(plan: Plan[Row])(wrap: Rel => Rel): Plan[Row] =
    val (rel, sources) = of(plan)
    val wrapped = wrap(rel)
    // Every Scala wide transformation is built here, so the rules run over the stored tree the
    // way the SQL binder runs them (SqlBind), under the same flag; with the flag off the plan
    // stays exactly as the wrap produced it. The memo is shared with the input plan, so a step
    // does not re-walk a subtree an earlier step already simplified.
    val cache = simplifyCacheOf(plan)
    val simplified =
      if EngineConfig.get.optimize then Optimize.simplify(wrapped, cache) else wrapped
    Plan.RelOp(simplified, sources, cache)

  def join(left: Plan[Row], right: Plan[Row])(wrap: (Rel, Rel) => Rel): Plan[Row] =
    val (leftRel, leftSources) = of(left)
    val (rightRel, rightSources) = of(right)
    val cache = new IdentityHashMap[Rel, Rel]()
    cache.putAll(simplifyCacheOf(left))
    cache.putAll(simplifyCacheOf(right))
    Plan.RelOp(wrap(leftRel, rightRel), leftSources ++ rightSources, cache)
