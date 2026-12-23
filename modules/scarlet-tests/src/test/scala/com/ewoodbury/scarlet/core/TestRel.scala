package com.ewoodbury.scarlet.core

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/** A wide plan reads as Rel. The wrapper is not an execution path. */
class TestRel extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(original.copy(columnarExecution = true, spillEnabled = false))

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  private val fields = Vector(ColumnField("n", ColumnKind.Int32))
  private val scan = Rel.Scan(Schema(fields), Some(2L))

  "a wide sort" should "read as a sort over a scan" in {
    val planned = source.sortColumn(0, descending = false)
    RelOf.fromWide(planned.plan) shouldBe Some(Rel.Sort(scan, Vector(SortKey(0, false))))
  }

  "a wide join" should "read as an inner join of two scans" in {
    val planned = source.joinColumns(source, 0, 0)
    RelOf.fromWide(planned.plan) shouldBe Some(
      Rel.Join(scan, scan, JoinKey(0), JoinKey(0), None, outer = false),
    )
  }

  "a wrapped scan" should "keep its schema and refuse execution" in {
    val planned = DatasetPlans[Row](Plan.RelOp(scan))
    WideFields.known(planned.plan) shouldBe Some(fields)
    an[IllegalArgumentException] should be thrownBy planned.count()
  }

  private def source: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("n", Array(1, 0))), 1)
