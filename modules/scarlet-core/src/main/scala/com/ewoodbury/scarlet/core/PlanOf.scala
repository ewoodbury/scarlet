package com.ewoodbury.scarlet.core

/**
 * The scans that feed a wide plan, in left-to-right order. Nothing is executed.
 */
private[scarlet] object PlanOf:

  def sources(plan: Plan[WideRow]): Vector[Plan[?]] = plan match
    case source: Plan.Source[WideRow] => Vector(source)
    case scan: Plan.TableScan => Vector(scan)
    case Plan.RelOp(_, sources) => sources
    case _ => throw new IllegalArgumentException("plan has no rel source")
