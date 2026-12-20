package com.ewoodbury.scarlet.core

/**
 * The relational tree stored on a wide collection, plus the scans that feed it.
 *
 * A source with a schema is a scan of its partitions. A source with no schema, and a typed row
 * child, is a scan whose schema is discovered when the job runs. A [[Plan.RelOp]] is already that
 * tree. An older wide node is read once. Nothing is executed.
 */
private[scarlet] object WideRel:

  def of(plan: Plan[WideRow]): (Rel, Vector[Plan[?]]) = plan match
    case Plan.RelOp(rel, sources) => (rel, sources)
    case scan: Plan.TableScan =>
      (Rel.Scan(Schema(scan.source.schema), scan.source.estimatedRows), Vector(scan))
    case source: Plan.Source[WideRow] =>
      val schema = WideFields.known(source).map(Schema.apply).getOrElse(Schema.empty)
      (Rel.Scan(schema, knownRows(source)), Vector(source))
    case other =>
      RelOf.fromWide(other) match
        case Some(rel) => (rel, PlanOf.sources(other))
        case None => (Rel.Scan(Schema.empty), Vector(other))

  /** Sum of stored partition sizes. Unknown when any partition does not know its size. */
  private def knownRows(source: Plan.Source[WideRow]): Option[Long] =
    source.partitions.foldLeft(Option(0L)) { (total, part) =>
      val size = part.data.knownSize
      if size < 0 then None else total.map(_ + size.toLong)
    }

  def map(plan: Plan[WideRow])(wrap: Rel => Rel): Plan[WideRow] =
    val (rel, sources) = of(plan)
    val wrapped = wrap(rel)
    // Every Scala wide transformation is built here, so the rules run over the stored tree the
    // way the SQL binder runs them (SqlBind), under the same flag; with the flag off the plan
    // stays exactly as the wrap produced it.
    val simplified = if ScarletConf.get.optimize then Optimize.simplify(wrapped) else wrapped
    Plan.RelOp(simplified, sources)

  def join(left: Plan[WideRow], right: Plan[WideRow])(wrap: (Rel, Rel) => Rel): Plan[WideRow] =
    val (leftRel, leftSources) = of(left)
    val (rightRel, rightSources) = of(right)
    Plan.RelOp(wrap(leftRel, rightRel), leftSources ++ rightSources)
