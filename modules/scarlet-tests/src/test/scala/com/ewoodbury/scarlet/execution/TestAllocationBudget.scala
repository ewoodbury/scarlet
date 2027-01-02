package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicReference

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * The allocation gate. Decision tests run on every JDK. The measured runs need
 * `getTotalThreadAllocatedBytes`. JDK 21 has it, and so does JDK 17 since 17.0.11, which is the
 * JDK 17 CI runs. A JVM without the method reports nothing.
 */
class TestAllocationBudget extends AnyFlatSpec with Matchers:

  private def jdkMajor: Int =
    System.getProperty("java.specification.version").takeWhile(_.isDigit).toIntOption.getOrElse(0)

  "parse" should "keep a limit and reject a bad line" in {
    val file = AllocationBudget.parse("# comment\n\ncount-star 13  # observed 10\n")
    file.errors.isEmpty shouldBe true
    file.rows.length shouldBe 1
    file.rows.lift(0).map(_.bytesPerRow) shouldBe Some(13L)
    file.rows.lift(0).map(_.note) shouldBe Some("observed 10")
    AllocationBudget.parse("count-star nope\n").errors.nonEmpty shouldBe true
    AllocationBudget.parse("a 1\na 2\n").errors.nonEmpty shouldBe true
    AllocationBudget.timesRatio(10L) shouldBe 13L
    AllocationBudget.perRow(500L, 10L) shouldBe 50L
    AllocationBudget.perRow(500L, 0L) shouldBe 500L
  }

  "judge" should "fail only when every measured run is over the limit" in {
    val under = AllocationBudget.Sample(100L, 10L, 1L)
    val over = AllocationBudget.Sample(1000L, 10L, 1L)
    AllocationBudget.judge(20L, Vector(under)) shouldBe true
    AllocationBudget.judge(20L, Vector(over, under)) shouldBe true
    AllocationBudget.judge(20L, Vector(over, over)) shouldBe false
    AllocationBudget.judge(20L, Vector.empty) shouldBe false
    val hugeLive = AllocationBudget.Sample(100L, 10L, Long.MaxValue / 4L)
    AllocationBudget.judge(20L, Vector(hugeLive)) shouldBe true
  }

  "totalThreadAllocatedBytes" should "follow the JVM" in {
    val present = scala.util
      .Try(
        classOf[com.sun.management.ThreadMXBean].getMethod("getTotalThreadAllocatedBytes"),
      )
      .isSuccess
    AllocationBudget.totalThreadAllocatedBytes().isDefined shouldBe present
  }

  "the slice" should "match DuckDB on nulls, an empty table, and more than one batch" in {
    AllocationSlice.rowCount should be > 131072
    AllocationSlice.withEngine {
      val loaded = AllocationSlice.tables()
      val answers = AllocationSlice.specs.map { spec =>
        spec.name -> (
          AllocationSlice.consume(spec.sql, loaded),
          AllocationSlice.duck(spec.duckSql),
        )
      }
      answers.foreach { case (name, (got, expected)) =>
        withClue(name) {
          got shouldBe expected
        }
      }
      val byName = answers.toMap
      byName.get("count-star").map(_._1) shouldBe Some(AllocationSlice.rowCount.toLong)
      byName.get("empty-count").map(_._1) shouldBe Some(0L)
      val counted = byName.get("count-value").map(_._1).getOrElse(-1L)
      counted should be > 0L
      counted should be < AllocationSlice.rowCount.toLong
    }
  }

  "the resource" should "list every gated query" in {
    val file = AllocationBudget.parse(AllocationBudget.resourceText())
    file.errors.isEmpty shouldBe true
    AllocationSlice.specs.foreach { spec =>
      file.rows.exists(_.name == spec.name) shouldBe true
    }
    AllocationSlice.specs.length shouldBe 20
    file.rows.foreach { row =>
      row.bytesPerRow should be > 0L
      row.bytesPerRow should not be 100000000L
    }
  }

  "unchanged queries" should "pass the budget ten times" in {
    assume(jdkMajor >= 21, "getTotalThreadAllocatedBytes needs JDK 21; CI uses JDK 25")
    val file = AllocationBudget.parse(AllocationBudget.resourceText())
    val limits = file.rows.map(row => row.name -> row.bytesPerRow).toMap
    val started = System.nanoTime()
    AllocationSlice.withEngine {
      val loaded = AllocationSlice.tables()
      val ranked = AllocationSlice.specs.map { spec =>
        val limit = limits.getOrElse(spec.name, 0L)
        val verdict =
          AllocationBudget.check(spec.name, limit, AllocationSlice.warmups, spec.inputRows) {
            val _ = AllocationSlice.consume(spec.sql, loaded)
          }
        withClue(spec.name) {
          verdict.passed shouldBe true
          verdict.detail shouldBe "pass"
        }
        (spec, verdict)
      }
      val countLimit = limits.getOrElse("count-star", 0L)
      val repeats = (1 to 10).map { _ =>
        val verdict = AllocationBudget.check(
          "count-star",
          countLimit,
          AllocationSlice.warmups,
          AllocationSlice.rowCount.toLong,
        ) {
          val _ = AllocationSlice.consume("select count(*) from t", loaded)
        }
        verdict.passed shouldBe true
        verdict.samples
      }
      val maxBytes =
        repeats.flatten.foldLeft(0L)((highest, sample) => math.max(highest, sample.bytesPerRow))
      println(
        "SUGGEST count-star " + AllocationBudget.timesRatio(maxBytes).toString +
          " observed " + maxBytes.toString,
      )
      ranked.foreach { case (spec, verdict) =>
        val observed = verdict.samples.lift(0).map(_.bytesPerRow).getOrElse(0L)
        println(
          "RANK " + spec.name + " bytesPerRow=" + observed.toString +
            " liveAfterGc=" + verdict.samples.lift(0).map(_.liveBytes).getOrElse(0L).toString +
            " SUGGEST " + AllocationBudget.timesRatio(observed).toString,
        )
      }
      def peakBytes(item: (AllocationSlice.Spec, AllocationBudget.Verdict)): Long =
        item._2.samples.foldLeft(0L)((highest, sample) => math.max(highest, sample.bytesPerRow))
      // An empty input keeps its whole allocation as the per-row figure, so a 16 KB
      // query outranks one that allocates more for each real row. Record the latter.
      val withRows = ranked.filter(_._1.inputRows > 0L)
      val pool = if withRows.nonEmpty then withRows else ranked
      val top = pool.foldLeft(pool.lift(0)) { (best, item) =>
        if peakBytes(item) > best.fold(0L)(peakBytes) then Some(item) else best
      }
      top match
        case Some((spec, _)) =>
          val hottest = AllocationBudget.hottestAllocatedClass {
            val _ = AllocationSlice.consume(spec.sql, loaded)
          }
          println("HOTTEST " + spec.name + " " + hottest.getOrElse("none"))
          hottest.isDefined shouldBe true
        case None =>
          fail("no query to record")
    }
    val elapsed = (System.nanoTime() - started) / 1000000L
    println("ALLOC_CI_MS=" + elapsed.toString)
    elapsed should be < 90000L
    elapsed should be < 60000L
  }

  "boxing one value per row" should "fail the budget after one more measurement" in {
    assume(jdkMajor >= 21, "getTotalThreadAllocatedBytes needs JDK 21; CI uses JDK 25")
    AllocationSlice.withEngine {
      val loaded = AllocationSlice.tables()
      val rows = AllocationSlice.rowCount
      val unboxed = AllocationBudget.measure(AllocationSlice.warmups, rows.toLong) {
        val _ = AllocationSlice.consume("select count(*) from t", loaded)
      }
      val base = unboxed.getOrElse(AllocationBudget.Sample(0L, rows.toLong, 0L))
      assume(unboxed.isDefined, AllocationBudget.Unavailable)
      base.allocatedBytes should be > 0L
      val limit = AllocationBudget.timesRatio(base.bytesPerRow)
      val sink = new AtomicReference[Array[Object]]()
      val boxed =
        AllocationBudget.check("count-star-boxed", limit, AllocationSlice.warmups, rows.toLong) {
          val _ = AllocationSlice.consume("select count(*) from t", loaded)
          val held = new Array[Object](rows)
          (0 until rows).foreach { index =>
            held(index) = java.lang.Long.valueOf(index.toLong + 1000L)
          }
          sink.set(held)
        }
      val _ = sink.get
      println(
        AllocationBudget.format(
          "count-star-boxed",
          boxed.samples.lift(0).getOrElse(base),
          limit,
          boxed.passed,
        ),
      )
      boxed.passed shouldBe false
      boxed.samples.length shouldBe 2
      boxed.samples.foreach(sample => sample.bytesPerRow should be > limit)
    }
  }
