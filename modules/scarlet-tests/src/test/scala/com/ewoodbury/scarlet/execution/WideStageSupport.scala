package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

import org.scalatest.Assertions
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalShuffleService

/** Shared helpers for wide spill and exchange tests. */
private[execution] trait WideStageSupport extends Assertions with Matchers:

  def cellsInOrder(parts: Seq[Partition[WideRow]]): List[Vector[Cell]] =
    parts.iterator.flatMap(_.data.iterator).map(_.cells).toList

  def checksum(
      planned: DistCollection[WideRow],
      oracleParts: Seq[Partition[WideRow]],
      ordered: Boolean = false,
  ): Unit =
    val staged = ExecutionService.get.executePartitions(planned.plan)
    val stagedSum = PlanParity.checksumCells(cellsInOrder(staged), ordered)
    val oracleSum = PlanParity.checksumCells(cellsInOrder(oracleParts), ordered)
    stagedSum shouldBe oracleSum

  def groupOp(planned: DistCollection[WideRow]): Plan.WideGroupOp =
    planned.plan match
      case op: Plan.WideGroupOp => op
      case Plan.RelOp(Rel.Aggregate(input, keys, measures), sources) =>
        Plan.WideGroupOp(Plan.RelOp(input, sources), keys, measures)
      case other => fail(s"expected a wide group, found $other")

  def sortOp(planned: DistCollection[WideRow]): Plan.WideSortOp =
    planned.plan match
      case op: Plan.WideSortOp => op
      case Plan.RelOp(Rel.Sort(input, keys), sources) =>
        Plan.WideSortOp(Plan.RelOp(input, sources), keys)
      case other => fail(s"expected a wide sort, found $other")

  def joinOp(planned: DistCollection[WideRow]): Plan.WideJoinOp =
    planned.plan match
      case op: Plan.WideJoinOp => op
      case Plan.RelOp(Rel.Join(left, right, leftKey, rightKey, broadcast, false), sources) =>
        val (leftSources, rightSources) = sources.splitAt(scans(left))
        Plan.WideJoinOp(
          Plan.RelOp(left, leftSources),
          Plan.RelOp(right, rightSources),
          leftKey,
          rightKey,
          broadcast,
        )
      case other => fail(s"expected a wide join, found $other")

  def leftOp(planned: DistCollection[WideRow]): Plan.WideLeftJoinOp =
    planned.plan match
      case op: Plan.WideLeftJoinOp => op
      case Plan.RelOp(Rel.Join(left, right, leftKey, rightKey, broadcast, true), sources) =>
        val (leftSources, rightSources) = sources.splitAt(scans(left))
        Plan.WideLeftJoinOp(
          Plan.RelOp(left, leftSources),
          Plan.RelOp(right, rightSources),
          leftKey,
          rightKey,
          broadcast,
        )
      case other => fail(s"expected a wide left join, found $other")

  private def scans(rel: Rel): Int = rel match
    case Rel.Scan(_) => 1
    case Rel.Filter(input, _, _) => scans(input)
    case Rel.Project(input, _) => scans(input)
    case Rel.Compute(input, _, _) => scans(input)
    case Rel.Aggregate(input, _, _) => scans(input)
    case Rel.Sort(input, _) => scans(input)
    case Rel.Limit(input, _, _) => scans(input)
    case Rel.Distinct(input) => scans(input)
    case Rel.Window(input, _, _, _, _) => scans(input)
    case Rel.Join(left, right, _, _, _, _) => scans(left) + scans(right)
    case Rel.Union(left, right) => scans(left) + scans(right)
    case Rel.Intersect(left, right, _) => scans(left) + scans(right)
    case Rel.Except(left, right, _) => scans(left) + scans(right)

  def storedCount: Int =
    ScarletRuntime.get.shuffle match
      case local: LocalShuffleService => local.storedCount
      case _ => fail("expected LocalShuffleService")

  def listed(dir: Path): Vector[Path] =
    if !Files.exists(dir) || !Files.isDirectory(dir) then Vector.empty[Path]
    else
      val stream = Files.list(dir)
      try stream.iterator.asScala.toVector
      finally stream.close()
