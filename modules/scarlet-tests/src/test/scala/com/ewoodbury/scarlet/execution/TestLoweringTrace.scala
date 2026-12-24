package com.ewoodbury.scarlet.execution
import java.util.concurrent.CopyOnWriteArrayList
import java.util.logging.{Handler, Level, LogRecord, Logger}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Plan, TypedJoin}
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * `SCARLET_TRACE_LOWERING` logs one refusal line through `ScarletLogger` and nothing for a plan
 * that lowers. The flag does not change the `lower` / `tryRun` result.
 */
class TestLoweringTrace
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycle:

  private val sortLine =
    "lowering refused node=SortByIntKeyOp kind=Pairs lowering=SortLowering"

  private val mapLine =
    "lowering refused node=MapOp kind=none lowering=PhysicalPlanner"

  "lowering trace" should "print one line for a refused plan and none for a plan that lowers" in {
    val kept = DatasetPlans.fromIterable(Seq(1, 2, 3, 4), 2).filter(_ > 1).plan
    val sorted = DatasetPlans
      .fromIterable(Seq(1 -> 2, 3 -> 4), 1)
      .reduceByKey[Int, Int](_ + _)
      .sortByIntKey
      .plan
    val widened = DatasetPlans.fromIterable(Seq(1, 2, 3), 1).map(_.toLong).plan
    val offKept = withFlag(false)(values(kept))

    withFlag(false)(PhysicalPlanner.lower(sorted)).shouldBeEmpty
    withFlag(false)(traceLines {
      val _ = PhysicalPlanner.lower(sorted)
      val _ = PhysicalPlanner.lower(widened)
      val _ = PhysicalPlanner.lower(kept)
    }) shouldBe Vector.empty[String]

    withFlag(true)(traceLines {
      val _ = PhysicalPlanner.lower(sorted)
      val _ = PhysicalPlanner.lower(kept)
      val _ = PhysicalPlanner.lower(sorted)
    }) shouldBe Vector(sortLine, sortLine)

    withFlag(true)(traceLines {
      val _ = PhysicalPlanner.lower(widened)
    }) shouldBe Vector(mapLine)

    val left = DatasetPlans.fromIterable(Seq("a" -> 1), 1).plan
    val right = DatasetPlans.fromIterable(Seq("b" -> 2), 1).plan
    val outer = TypedJoin.leftOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    val outerLines = withFlag(true)(traceLines { val _ = PhysicalPlanner.lower(outer) })
    outerLines shouldBe Vector.empty[String]
    withFlag(true)(PhysicalPlanner.lower(outer)).isDefined shouldBe true

    withFlag(true)(traceLines { val _ = values(kept) }) shouldBe Vector.empty[String]
    withFlag(true)(values(kept)) shouldBe offKept
    withFlag(true)(PhysicalPlanner.lower(sorted)).shouldBeEmpty
    withFlag(false)(values(kept)) shouldBe offKept
  }

  it should "stay quiet when columnar execution is off" in {
    val kept = DatasetPlans.fromIterable(Seq(1, 2, 3), 1).filter(_ > 0).plan
    EngineConfig.set(originalConf.copy(columnarExecution = false, traceLowering = true))
    traceLines { val _ = PhysicalPlanner.lower(kept) } shouldBe Vector.empty[String]
    PhysicalPlanner.lower(kept).shouldBeEmpty
  }

  private def withFlag[A](enabled: Boolean)(body: => A): A =
    val saved = EngineConfig.get
    EngineConfig.set(saved.copy(columnarExecution = true, traceLowering = enabled))
    try body
    finally EngineConfig.set(saved)

  private def values[A](plan: Plan[A]): Option[List[A]] =
    TypedActs.tryRun(plan).map(_.flatMap(_.data).toList)

  /** The trace lines logged on the `LoweringTrace` logger while `body` runs, in record order. */
  private def traceLines(body: => Unit): Vector[String] =
    val logger = Logger.getLogger("com.ewoodbury.scarlet.execution.LoweringTrace")
    val records = new CopyOnWriteArrayList[LogRecord]
    val handler = new Handler:
      override def publish(record: LogRecord): Unit =
        val _ = records.add(record)
      override def flush(): Unit = ()
      override def close(): Unit = ()
    handler.setLevel(Level.ALL)
    logger.addHandler(handler)
    try
      body
      records.iterator.asScala.toVector.map(_.getMessage)
    finally
      logger.removeHandler(handler)
      handler.close()
