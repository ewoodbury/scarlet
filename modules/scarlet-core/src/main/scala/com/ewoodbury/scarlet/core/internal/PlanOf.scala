package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.Row

/**
 * The scans that feed a wide plan, in left-to-right order. Nothing is executed.
 */
private[scarlet] object PlanOf:

  def sources(plan: Plan[Row]): Vector[Plan[?]] = plan match
    case source: Plan.Source[Row] => Vector(source)
    case scan: Plan.TableScan => Vector(scan)
    case Plan.RelOp(_, sources, _) => sources
    case _ => throw new IllegalArgumentException("plan has no rel source")
