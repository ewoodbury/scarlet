package com.ewoodbury.scarlet.execution

import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{Partition, Plan}

/**
 * The source plans the binding suites repeated, and the plan-and-expected-shape runner the shared
 * positive cases use. A suite runs the cases that belonged to it once, so every case still runs in
 * every suite that originally had it. [[run]] asserts through [[PhysicalPlanner.lower]]: the shape
 * string and the root class, which is the tag the binder returned for that plan. The binder-only
 * facts (the ask counters, the asked records, the synthetic-child refusals) stay in their suites.
 */
object BindingCases extends Matchers:

  val intPairs: Plan[(Int, Int)] = Plan.Source(
    Seq(Partition(Seq((1, 10), (2, 20)))),
    Plan.SourceDescriptor.Pairs,
  )

  val longPairs: Plan[(Long, Long)] = Plan.Source(
    Seq(Partition(Seq((1L, 10L), (2L, 20L)))),
    Plan.SourceDescriptor.LongPairs,
  )

  val stringPairs: Plan[(String, Int)] = Plan.Source(
    Seq(Partition(Seq("b" -> 2, "a" -> 1))),
  )

  /** One plan, the shape it lowers to, and the root class the binder's tag built. */
  final case class Case(label: String, plan: Plan[?], shape: String, root: PhysicalOp => Unit)

  /** Asserts every case's shape and root class, then returns the lowered roots. */
  def run(cases: Seq[Case]): Seq[PhysicalOp] =
    cases.map { testCase =>
      val lowered = PhysicalPlanner.lower(testCase.plan)
      withClue(s"${testCase.label}: ") {
        lowered.map(_.shape) shouldBe Some(testCase.shape)
      }
      val root = lowered.getOrElse(fail(s"${testCase.label}: expected a lowered root"))
      testCase.root(root)
      root
    }
