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

  def cellsUnordered(parts: Seq[Partition[WideRow]]): List[Vector[Cell]] =
    cellsInOrder(parts).sortBy(_.toString)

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
      case other => fail(s"expected WideGroupOp, found $other")

  def sortOp(planned: DistCollection[WideRow]): Plan.WideSortOp =
    planned.plan match
      case op: Plan.WideSortOp => op
      case other => fail(s"expected WideSortOp, found $other")

  def joinOp(planned: DistCollection[WideRow]): Plan.WideJoinOp =
    planned.plan match
      case op: Plan.WideJoinOp => op
      case other => fail(s"expected WideJoinOp, found $other")

  def leftOp(planned: DistCollection[WideRow]): Plan.WideLeftJoinOp =
    planned.plan match
      case op: Plan.WideLeftJoinOp => op
      case other => fail(s"expected WideLeftJoinOp, found $other")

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
