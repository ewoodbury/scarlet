package com.ewoodbury.scarlet.core

/**
 * The relational tree stored on a wide collection, plus the scans that feed it.
 *
 * A source with a schema is a scan of its own partitions. A [[Plan.RelOp]] is already that tree.
 * An older wide node is read once. A typed child, or a source with no schema, is [[None]] so the
 * caller keeps the wide plan node. Nothing is executed.
 */
private[scarlet] object WideRel:

  def of(plan: Plan[WideRow]): Option[(Rel, Vector[Plan[WideRow]])] = plan match
    case Plan.RelOp(rel, sources) => Some((rel, sources))
    case source: Plan.Source[WideRow] =>
      WideFields.known(source).map(fields => (Rel.Scan(Schema(fields)), Vector(source)))
    case other =>
      RelOf.fromWide(other).map(rel => (rel, PlanOf.sources(other)))

  def map(plan: Plan[WideRow])(wrap: Rel => Rel): Option[Plan[WideRow]] =
    of(plan).map { (rel, sources) =>
      Plan.RelOp(wrap(rel), sources)
    }

  def join(left: Plan[WideRow], right: Plan[WideRow])(
      wrap: (Rel, Rel) => Rel,
  ): Option[Plan[WideRow]] =
    (of(left), of(right)) match
      case (Some((leftRel, leftSources)), Some((rightRel, rightSources))) =>
        Some(Plan.RelOp(wrap(leftRel, rightRel), leftSources ++ rightSources))
      case _ => None
