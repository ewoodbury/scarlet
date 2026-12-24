package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

import org.scalatest.Assertions
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ExecutionService, Partition}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalShuffleService

/** Shared helpers for wide spill and exchange tests. */
private[execution] trait WideStageSupport extends Assertions with Matchers:

  def cellsInOrder(parts: Seq[Partition[Row]]): List[Vector[Cell]] =
    parts.iterator.flatMap(_.data.iterator).map(_.cells).toList

  def checksum(
      planned: Dataset[Row],
      oracleParts: Seq[Partition[Row]],
      ordered: Boolean = false,
  ): Unit =
    val staged = ExecutionService.get.executePartitions(planned.plan)
    val stagedSum = PlanParity.checksumCells(cellsInOrder(staged), ordered)
    val oracleSum = PlanParity.checksumCells(cellsInOrder(oracleParts), ordered)
    stagedSum shouldBe oracleSum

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
