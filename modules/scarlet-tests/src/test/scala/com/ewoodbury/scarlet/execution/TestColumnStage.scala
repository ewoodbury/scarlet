package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalShuffleService
import com.ewoodbury.scarlet.support.Check

/** A column stage matches WideRun. Join and sort stay out. */
class TestColumnStage extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val greater = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0))

  "a filter and project" should "match WideRun and keep the scan partitions" in {
    val planned = source.filterColumn(0, greater).projectColumns(Vector(0 -> "kept"))
    val (staged, direct) = both(planned)
    staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    staged.size shouldBe direct.size
  }

  "a compute and limit" should "match WideRun in one partition" in {
    val planned = source.compute(ColumnExpr.Lit(ColumnLiteral.Int32(1)), "one").limitColumns(2, 1)
    val (staged, direct) = both(planned)
    staged.size shouldBe 1
    staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
  }

  "a filter and limit" should "match WideRun in one partition without a shuffle gather" in {
    val planned = source.filterColumn(0, greater).limitColumns(2, 0)
    val (staged, direct) = both(planned)
    staged.size shouldBe 1
    staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
  }

  "a ColumnSlice at a stage boundary" should "keep the same batch without decoding rows" in {
    val fields = Vector(ColumnField("n", ColumnKind.Int32))
    val columns = WideColumns(Vector(WideInput.ints("n", Array(1, 2))))
    val encoded = com.ewoodbury.scarlet.columnar.WideBatch.encode(columns)
    val slice = WideColumnExchange.ColumnSlice(fields, encoded)
    val again = WideColumnExchange.slicesOf(Partition(Seq(slice)))
    again.size shouldBe 1
    again.lift(0).map(_.fields) shouldBe Some(fields)
    Check.ref(again.lift(0).map(_.batch).orNull, encoded) shouldBe true
  }

  "a limit under a filter" should "limit before the filter, matching WideRun" in {
    val planned = source.limitColumns(2, 1).filterColumn(0, greater)
    val (staged, direct) = both(planned)
    staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
  }

  "a sort" should "merge to one partition and match WideRun" in {
    withShuffleWidth(4) {
      val planned = source.sortColumn(0, descending = false)
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a descending sort" should "match WideRun and keep nulls last" in {
    withShuffleWidth(4) {
      val planned = nullable.sortColumn(0, descending = true)
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a two-key sort" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = probes.sortColumn(0, descending = false, second = Some(1))
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a string sort" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = phrases.sortColumn(0, descending = false)
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a filter then sort" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = source.filterColumn(0, greater).sortColumn(0, descending = false)
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a sort then limit" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = source.sortColumn(0, descending = false).limitColumns(2, 1)
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a group then sort" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = keyed.groupColumns(0, 1).sortColumn(0, descending = false)
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "an empty sort" should "stay one empty partition" in {
    withShuffleWidth(4) {
      val planned = emptyProbes.sortColumn(0, descending = false)
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a hash join" should "match WideRun partitions after a ShuffleService exchange" in {
    withShuffleWidth(4) {
      val planned = probes.hashJoinColumns(builds, 0, 0)
      val (staged, direct) = both(planned)
      staged.size shouldBe 4
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a broadcast join" should "match WideRun after materializing the build through the shuffle" in {
    withShuffleWidth(4) {
      val planned = probes.broadcastJoinColumns(builds, 0, 0)
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "an unhinted join of a small build" should "broadcast, matching JoinCost" in {
    withShuffleWidth(4) {
      val planned = probes.joinColumns(builds, 0, 0)
      val physical = lowered(planned)
      physical shouldBe a[PhysicalOp.WideBroadcastJoin]
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a hash left join" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = probes.hashLeftJoinColumns(builds, 0, 0)
      val (staged, direct) = both(planned)
      staged.size shouldBe 4
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a broadcast left join" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = probes.broadcastLeftJoinColumns(builds, 0, 0)
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a filter then hash join" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = probes.filterColumn(1, greater).hashJoinColumns(builds, 0, 0)
      val (staged, direct) = both(planned)
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a hash join then filter" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = probes.hashJoinColumns(builds, 0, 0).filterColumn(1, greater)
      val (staged, direct) = both(planned)
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "an empty hash join" should "emit one empty partition per shuffle bucket" in {
    withShuffleWidth(4) {
      val planned = emptyProbes.hashJoinColumns(emptyBuilds, 0, 0)
      val (staged, direct) = both(planned)
      staged.size shouldBe 4
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a group then hash join" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = keyed.groupColumns(0, 1).hashJoinColumns(builds, 0, 0)
      val (staged, direct) = both(planned)
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a hash join then group" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = probes.hashJoinColumns(builds, 0, 0).groupColumns(0, 1)
      val (staged, direct) = both(planned)
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a decimal-key hash join" should "match WideRun" in {
    withShuffleWidth(4) {
      val left = DistCollection.ofColumns(
        Vector(
          WideInput.decimals("k", 4, 2, Array(100L, 200L, 200L, 300L)),
          WideInput.ints("p", Array(10, 20, 21, 30)),
        ),
        2,
      )
      val right = DistCollection.ofColumns(
        Vector(
          WideInput.decimals("k", 4, 2, Array(200L, 300L, 400L)),
          WideInput.ints("b", Array(200, 300, 400)),
        ),
        1,
      )
      val planned = left.hashJoinColumns(right, 0, 0)
      val (staged, direct) = both(planned)
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a keyed group" should "match WideRun partitions after a ShuffleService exchange" in {
    withShuffleWidth(4) {
      val planned = keyed.groupColumns(0, 1)
      val (staged, direct) = both(planned)
      staged.size shouldBe 4
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a filter then group" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = keyed.filterColumn(1, greater).groupColumns(0, 1)
      val (staged, direct) = both(planned)
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a group then filter" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = keyed.groupColumns(0, 1).filterColumn(0, greater)
      val (staged, direct) = both(planned)
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "an empty keyed group" should "emit one empty partition per shuffle bucket" in {
    withShuffleWidth(4) {
      val empty = DistCollection.ofColumns(
        Vector(WideInput.ints("k", Array.empty[Int]), WideInput.ints("q", Array.empty[Int])),
        1,
      )
      val (staged, direct) = both(empty.groupColumns(0, 1))
      staged.size shouldBe 4
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a global group" should "stay one partition and match WideRun" in {
    withShuffleWidth(4) {
      val planned = keyed.groupColumns(Vector.empty, Vector(Measure.Sum(1)))
      val (staged, direct) = both(planned)
      staged.size shouldBe 1
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a decimal-key group" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = DistCollection
        .ofColumns(
          Vector(
            WideInput.decimals("k", 4, 2, Array(100L, 100L, 250L, 1000L)),
            WideInput.ints("q", Array(1, 2, 3, 4)),
          ),
          2,
        )
        .groupColumns(0, 1)
      val (staged, direct) = both(planned)
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "a group list" should "match WideRun" in {
    withShuffleWidth(4) {
      val planned = keyed.groupColumns(Vector(0), Vector(Measure.Sum(1), Measure.Min(1)))
      val (staged, direct) = both(planned)
      staged.size shouldBe direct.size
      staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    }
  }

  "PhysicalOp.Columns" should "decline in ColumnStage and WideRun" in {
    val op = PhysicalOp.Columns(ColumnOp.Scan(Schema(Vector(ColumnField("n", ColumnKind.Int32)))))
    val query = QueryContext.compatibility
    ColumnStage.run(op, query) shouldBe Option.empty[Seq[Partition[WideRow]]]
    val thrown = intercept[IllegalStateException] {
      WideRun.partitions(op, query)
    }
    thrown.getMessage shouldBe "wide run declines PhysicalOp.Columns"
  }

  "the flag" should "match the default path for a filter, an empty source, a null, and a decimal" in {
    val saved = ScarletConf.get
    try
      sameWhenStaged(source.filterColumn(0, greater))
      val empty = DistCollection.ofColumns(Vector(WideInput.ints("n", Array.empty[Int])), 1)
      sameWhenStaged(empty.filterColumn(0, greater))
      val nullable = DistCollection.ofColumns(
        Vector(WideInput.nullableInts("n", Array(0, 2, 0, 3), Array(false, true, true, true))),
        1,
      )
      sameWhenStaged(nullable.filterColumn(0, greater))
      val money = DistCollection.ofColumns(
        Vector(WideInput.decimals("v", 4, 2, Array(100L, -250L))),
        1,
      )
      sameWhenStaged(money.projectColumns(Vector(0 -> "v")))
      sameWhenStaged(source.sortColumn(0, descending = true))
      sameWhenStaged(source.limitColumns(2, 1))
      sameWhenStaged(keyed.groupColumns(0, 1))
      sameWhenStaged(probes.hashJoinColumns(builds, 0, 0))
      sameWhenStaged(probes.broadcastJoinColumns(builds, 0, 0))
      sameWhenStaged(probes.hashLeftJoinColumns(builds, 0, 0))
      stored shouldBe 0
    finally ScarletConf.set(saved)
  }

  private def sameWhenStaged(planned: DistCollection[WideRow]): Unit =
    val saved = ScarletConf.get
    ScarletConf.set(saved.copy(columnStage = false, columnarExecution = true))
    val off = planned.collect()
    ScarletConf.set(saved.copy(columnStage = true, columnarExecution = true))
    val on = planned.collect()
    on shouldBe off

  private def both(
      planned: DistCollection[WideRow],
  ): (Seq[Partition[WideRow]], Seq[Partition[WideRow]]) =
    val physical = lowered(planned)
    val staged =
      ColumnStage.run(physical, QueryContext.compatibility).getOrElse(fail("did not stage"))
    val direct = WideRun.partitions(physical, QueryContext.compatibility)
    (staged, direct)

  private def lowered(planned: DistCollection[WideRow]): PhysicalOp =
    ColumnarPlanner
      .lower(planned.plan, QueryContext.compatibility)
      .getOrElse(fail("did not lower"))

  private def stored: Int =
    ScarletRuntime.get.shuffle match
      case local: LocalShuffleService => local.storedCount
      case _ => fail("expected LocalShuffleService")

  private def withShuffleWidth(width: Int)(body: => Unit): Unit =
    val saved = ScarletConf.get
    ScarletConf.set(
      saved.copy(
        defaultShufflePartitions = width,
        threadPoolSize = 2,
        spillEnabled = false,
        columnarExecution = true,
      ),
    )
    try body
    finally ScarletConf.set(saved)

  private def keyed: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput
          .nullableInts("k", Array(1, 1, 0, 2, 2, 3), Array(true, true, false, true, true, true)),
        WideInput.ints("q", Array(10, 1, 99, 4, 5, 7)),
      ),
      2,
    )

  private def probes: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 2, 3)),
        WideInput.ints("p", Array(10, 20, 21, 30)),
      ),
      2,
    )

  private def builds: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(2, 3, 4)),
        WideInput.ints("b", Array(200, 300, 400)),
      ),
      1,
    )

  private def emptyProbes: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array.empty[Int]),
        WideInput.ints("p", Array.empty[Int]),
      ),
      1,
    )

  private def emptyBuilds: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array.empty[Int]),
        WideInput.ints("b", Array.empty[Int]),
      ),
      1,
    )

  private def nullable: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("n", Array(2, 0, 0, -1, 4), Array(true, true, false, true, true)),
        WideInput.ints("id", Array(0, 1, 2, 3, 4)),
      ),
      2,
    )

  private def phrases: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.strings("s", Array("b", "a", "c", "a", "d"))),
      2,
    )

  private def source: DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.ints("n", Array(2, 0, 1, -1, 4))), 2)
