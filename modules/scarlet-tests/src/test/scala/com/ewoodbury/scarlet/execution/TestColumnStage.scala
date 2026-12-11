package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalShuffleService
import com.ewoodbury.scarlet.support.Check

/**
 * A column stage emits the rows written out by hand below, with the partition count each node
 * promises: narrow steps keep the scan partitions; a limit, sort, broadcast join, and global group
 * gather to one; a keyed group and a hash join emit one partition per shuffle bucket. Ordered
 * outputs compare in order; bucketed outputs compare as a bag.
 */
class TestColumnStage extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val greater = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0))

  "a filter and project" should "keep the scan partitions and rename the column" in {
    val staged = stage(source.filterColumn(0, greater).projectColumns(Vector(0 -> "kept")))
    staged.size shouldBe 2
    rows(staged) shouldBe Vector(Vector(i(2)), Vector(i(1)), Vector(i(4)))
    names(staged) shouldBe Vector("kept")
  }

  "a compute and limit" should "skip then keep in one partition" in {
    val planned = source.compute(ColumnExpr.Lit(ColumnLiteral.Int32(1)), "one").limitColumns(2, 1)
    val staged = stage(planned)
    staged.size shouldBe 1
    rows(staged) shouldBe Vector(Vector(i(0), i(1)), Vector(i(1), i(1)))
  }

  "a filter and limit" should "keep the first rows in one partition without a shuffle gather" in {
    val staged = stage(source.filterColumn(0, greater).limitColumns(2, 0))
    staged.size shouldBe 1
    rows(staged) shouldBe Vector(Vector(i(2)), Vector(i(1)))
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

  "a limit under a filter" should "limit before the filter" in {
    rows(stage(source.limitColumns(2, 1).filterColumn(0, greater))) shouldBe Vector(Vector(i(1)))
  }

  "a sort" should "merge to one partition in key order" in {
    withShuffleWidth(4) {
      val staged = stage(source.sortColumn(0, descending = false))
      staged.size shouldBe 1
      rows(staged) shouldBe Vector(i(-1), i(0), i(1), i(2), i(4)).map(Vector(_))
    }
  }

  "a descending sort" should "keep nulls last" in {
    withShuffleWidth(4) {
      val staged = stage(nullable.sortColumn(0, descending = true))
      staged.size shouldBe 1
      rows(staged) shouldBe Vector(
        Vector(i(4), i(4)),
        Vector(i(2), i(0)),
        Vector(i(0), i(1)),
        Vector(i(-1), i(3)),
        Vector(Cell.Null, i(2)),
      )
    }
  }

  "a two-key sort" should "order ties by the second key" in {
    withShuffleWidth(4) {
      val tied = DistCollection.ofColumns(
        Vector(WideInput.ints("k", Array(2, 1, 2, 1)), WideInput.ints("p", Array(21, 11, 20, 10))),
        2,
      )
      val staged = stage(tied.sortColumn(0, descending = true, second = Some(1)))
      staged.size shouldBe 1
      rows(staged) shouldBe Vector(
        Vector(i(2), i(20)),
        Vector(i(2), i(21)),
        Vector(i(1), i(10)),
        Vector(i(1), i(11)),
      )
    }
  }

  "a string sort" should "order text" in {
    withShuffleWidth(4) {
      val staged = stage(phrases.sortColumn(0, descending = false))
      staged.size shouldBe 1
      rows(staged) shouldBe Vector("a", "a", "b", "c", "d").map(text => Vector(Cell.Utf8(text)))
    }
  }

  "a filter then sort" should "sort the kept rows" in {
    withShuffleWidth(4) {
      val staged = stage(source.filterColumn(0, greater).sortColumn(0, descending = false))
      staged.size shouldBe 1
      rows(staged) shouldBe Vector(i(1), i(2), i(4)).map(Vector(_))
    }
  }

  "a sort then limit" should "skip and keep in key order" in {
    withShuffleWidth(4) {
      val staged = stage(source.sortColumn(0, descending = false).limitColumns(2, 1))
      staged.size shouldBe 1
      rows(staged) shouldBe Vector(i(0), i(1)).map(Vector(_))
    }
  }

  "a group then sort" should "emit the groups in key order" in {
    withShuffleWidth(4) {
      val staged = stage(keyed.groupColumns(0, 1).sortColumn(0, descending = false))
      staged.size shouldBe 1
      rows(staged) shouldBe keyedGroups
    }
  }

  "an empty sort" should "stay one empty partition" in {
    withShuffleWidth(4) {
      val staged = stage(emptyProbes.sortColumn(0, descending = false))
      staged.size shouldBe 1
      rows(staged) shouldBe Vector.empty[Vector[Cell]]
    }
  }

  "WideJoinKind" should "name each strategy and expose broadcast and outer" in {
    val cases = Vector(
      (WideJoinKind.HashInner, false, false, "WideHashJoin"),
      (WideJoinKind.BroadcastInner, true, false, "WideBroadcastJoin"),
      (WideJoinKind.HashLeft, false, true, "WideHashLeftJoin"),
      (WideJoinKind.BroadcastLeft, true, true, "WideBroadcastLeftJoin"),
    )
    cases.foreach { case (kind, broadcast, outer, tag) =>
      kind.broadcast shouldBe broadcast
      kind.outer shouldBe outer
      kind.tag shouldBe tag
    }
  }

  "a hash join" should "emit one partition per bucket after an in-memory hash" in {
    withShuffleWidth(4) {
      val staged = stage(probes.hashJoinColumns(builds, 0, 0))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(joined)
      names(staged) shouldBe Vector("k", "p", "b")
    }
  }

  "a broadcast join" should "probe in order in one partition" in {
    withShuffleWidth(4) {
      val staged = stage(probes.broadcastJoinColumns(builds, 0, 0))
      staged.size shouldBe 1
      rows(staged) shouldBe joined
    }
  }

  "an unhinted join of a small build" should "broadcast, matching JoinCost" in {
    withShuffleWidth(4) {
      val planned = probes.joinColumns(builds, 0, 0)
      lowered(planned) match
        case PhysicalOp.WideJoin(_, _, _, _, WideJoinKind.BroadcastInner) => ()
        case other => fail(s"expected an inner broadcast wide join, got $other")
      val staged = stage(planned)
      staged.size shouldBe 1
      rows(staged) shouldBe joined
    }
  }

  "a hash left join" should "keep the unmatched probe with a null payload" in {
    withShuffleWidth(4) {
      val staged = stage(probes.hashLeftJoinColumns(builds, 0, 0))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(leftJoined)
    }
  }

  "a broadcast left join" should "keep the unmatched probe in one partition" in {
    withShuffleWidth(4) {
      val staged = stage(probes.broadcastLeftJoinColumns(builds, 0, 0))
      staged.size shouldBe 1
      bag(staged) shouldBe sorted(leftJoined)
    }
  }

  "a filter then hash join" should "join the kept probes" in {
    withShuffleWidth(4) {
      val positive = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(20))
      val staged = stage(probes.filterColumn(1, positive).hashJoinColumns(builds, 0, 0))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(Vector(Vector(i(2), i(21), i(200)), Vector(i(3), i(30), i(300))))
    }
  }

  "a hash join then filter" should "filter the joined rows" in {
    withShuffleWidth(4) {
      val above = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(20))
      val staged = stage(probes.hashJoinColumns(builds, 0, 0).filterColumn(1, above))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(Vector(Vector(i(2), i(21), i(200)), Vector(i(3), i(30), i(300))))
    }
  }

  "an empty hash join" should "emit one empty partition per shuffle bucket" in {
    withShuffleWidth(4) {
      val staged = stage(emptyProbes.hashJoinColumns(emptyBuilds, 0, 0))
      staged.size shouldBe 4
      rows(staged) shouldBe Vector.empty[Vector[Cell]]
    }
  }

  "a group then hash join" should "join the group rows" in {
    withShuffleWidth(4) {
      val staged = stage(keyed.groupColumns(0, 1).hashJoinColumns(builds, 0, 0))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(
        Vector(
          Vector(i(2), l(2), l(9), i(4), i(5), i(200)),
          Vector(i(3), l(1), l(7), i(7), i(7), i(300)),
        ),
      )
    }
  }

  "a hash join then group" should "group the joined rows" in {
    withShuffleWidth(4) {
      val staged = stage(probes.hashJoinColumns(builds, 0, 0).groupColumns(0, 1))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(
        Vector(
          Vector(i(2), l(2), l(41), i(20), i(21)),
          Vector(i(3), l(1), l(30), i(30), i(30)),
        ),
      )
    }
  }

  "a decimal-key hash join" should "match equal decimal keys" in {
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
      val staged = stage(left.hashJoinColumns(right, 0, 0))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(
        Vector(
          Vector(dec(200L), i(20), i(200)),
          Vector(dec(200L), i(21), i(200)),
          Vector(dec(300L), i(30), i(300)),
        ),
      )
    }
  }

  "a keyed group" should "drop the null key and emit one partition per bucket" in {
    withShuffleWidth(4) {
      val staged = stage(keyed.groupColumns(0, 1))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(keyedGroups)
      names(staged) shouldBe Vector("k", "count", "sum", "min", "max")
    }
  }

  "a filter then group" should "group the kept rows" in {
    withShuffleWidth(4) {
      val small = ColumnCompare(CompareOp.Lt, ColumnLiteral.Int32(10))
      val staged = stage(keyed.filterColumn(1, small).groupColumns(0, 1))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(
        Vector(
          Vector(i(1), l(1), l(1), i(1), i(1)),
          Vector(i(2), l(2), l(9), i(4), i(5)),
          Vector(i(3), l(1), l(7), i(7), i(7)),
        ),
      )
    }
  }

  "a fused filter then long group" should "match the staged group over the same survivors" in {
    val rows = 40000
    val keys = Array.tabulate(rows)(row => (row * 7919L) % 613L - 300L)
    val keyed = Array.tabulate(rows)(row => row % 11 != 0)
    val values = Array.tabulate(rows)(row => (row * 31L) % 1000L - 500L)
    val valued = Array.tabulate(rows)(row => row % 13 != 0)
    val gate = Array.tabulate(rows)(row => (row * 17) % 100)
    val kept = (0 until rows).filter(row => gate(row) < 60).toArray
    val fused = DistCollection
      .ofColumns(
        Vector(
          WideInput.nullableLongs("k", keys, keyed),
          WideInput.nullableLongs("v", values, valued),
          WideInput.ints("g", gate),
        ),
        3,
      )
      .filterColumn(2, ColumnCompare(CompareOp.Lt, ColumnLiteral.Int32(60)))
      .groupColumns(0, 1)
    val staged = DistCollection
      .ofColumns(
        Vector(
          WideInput.nullableLongs("k", kept.map(keys), kept.map(keyed)),
          WideInput.nullableLongs("v", kept.map(values), kept.map(valued)),
          WideInput.ints("g", kept.map(gate)),
        ),
        3,
      )
      .groupColumns(0, 1)
    withShuffleWidth(4) {
      val expected = bag(stage(staged))
      expected.size shouldBe 613
      bag(stage(fused)) shouldBe expected
    }
    val saved = ScarletConf.get
    ScarletConf.set(
      saved.copy(
        defaultShufflePartitions = 4,
        threadPoolSize = 2,
        spillEnabled = true,
        spillBudgetBytes = 1024L,
        columnarExecution = true,
      ),
    )
    try sorted(collected(fused)) shouldBe sorted(collected(staged))
    finally ScarletConf.set(saved)
  }

  "a group then filter" should "filter the group rows" in {
    withShuffleWidth(4) {
      val big = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(1))
      val staged = stage(keyed.groupColumns(0, 1).filterColumn(0, big))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(keyedGroups.drop(1))
    }
  }

  "an empty keyed group" should "emit one empty partition per shuffle bucket" in {
    withShuffleWidth(4) {
      val empty = DistCollection.ofColumns(
        Vector(WideInput.ints("k", Array.empty[Int]), WideInput.ints("q", Array.empty[Int])),
        1,
      )
      val staged = stage(empty.groupColumns(0, 1))
      staged.size shouldBe 4
      rows(staged) shouldBe Vector.empty[Vector[Cell]]
    }
  }

  "a global group" should "stay one partition and count every row" in {
    withShuffleWidth(4) {
      val staged = stage(keyed.groupColumns(Vector.empty, Vector(Measure.Sum(1))))
      staged.size shouldBe 1
      rows(staged) shouldBe Vector(Vector(l(6), l(126)))
    }
  }

  "a decimal-key group" should "group equal decimal keys" in {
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
      val staged = stage(planned)
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(
        Vector(
          Vector(dec(100L), l(2), l(3), i(1), i(2)),
          Vector(dec(250L), l(1), l(3), i(3), i(3)),
          Vector(dec(1000L), l(1), l(4), i(4), i(4)),
        ),
      )
    }
  }

  "a group list" should "emit count then each measure" in {
    withShuffleWidth(4) {
      val staged = stage(keyed.groupColumns(Vector(0), Vector(Measure.Sum(1), Measure.Min(1))))
      staged.size shouldBe 4
      bag(staged) shouldBe sorted(
        Vector(
          Vector(i(1), l(2), l(11), i(1)),
          Vector(i(2), l(2), l(9), i(4)),
          Vector(i(3), l(1), l(7), i(7)),
        ),
      )
    }
  }

  "the default path" should "collect the staged rows without a shuffle write" in {
    val saved = ScarletConf.get
    try
      ScarletConf.set(saved.copy(columnarExecution = true))
      collected(source.filterColumn(0, greater)) shouldBe Vector(i(2), i(1), i(4)).map(Vector(_))
      val empty = DistCollection.ofColumns(Vector(WideInput.ints("n", Array.empty[Int])), 1)
      collected(empty.filterColumn(0, greater)) shouldBe Vector.empty[Vector[Cell]]
      val withNull = DistCollection.ofColumns(
        Vector(WideInput.nullableInts("n", Array(0, 2, 0, 3), Array(false, true, true, true))),
        1,
      )
      collected(withNull.filterColumn(0, greater)) shouldBe Vector(i(2), i(3)).map(Vector(_))
      val money =
        DistCollection.ofColumns(Vector(WideInput.decimals("v", 4, 2, Array(100L, -250L))), 1)
      collected(money.projectColumns(Vector(0 -> "v"))) shouldBe
        Vector(dec(100L), dec(-250L)).map(Vector(_))
      collected(source.sortColumn(0, descending = true)) shouldBe
        Vector(i(4), i(2), i(1), i(0), i(-1)).map(Vector(_))
      collected(source.limitColumns(2, 1)) shouldBe Vector(i(0), i(1)).map(Vector(_))
      sorted(collected(keyed.groupColumns(0, 1))) shouldBe sorted(keyedGroups)
      sorted(collected(probes.hashJoinColumns(builds, 0, 0))) shouldBe sorted(joined)
      collected(probes.broadcastJoinColumns(builds, 0, 0)) shouldBe joined
      sorted(collected(probes.hashLeftJoinColumns(builds, 0, 0))) shouldBe sorted(leftJoined)
      stored shouldBe 0
    finally ScarletConf.set(saved)
  }

  /** Groups of [[keyed]] by `k`, measure `q`: key, count, sum, min, max. The null key drops. */
  private val keyedGroups: Vector[Vector[Cell]] = Vector(
    Vector(i(1), l(2), l(11), i(1), i(10)),
    Vector(i(2), l(2), l(9), i(4), i(5)),
    Vector(i(3), l(1), l(7), i(7), i(7)),
  )

  /** [[probes]] inner join [[builds]] on `k`, in probe order: k, p, b. */
  private val joined: Vector[Vector[Cell]] = Vector(
    Vector(i(2), i(20), i(200)),
    Vector(i(2), i(21), i(200)),
    Vector(i(3), i(30), i(300)),
  )

  private val leftJoined: Vector[Vector[Cell]] = Vector(Vector(i(1), i(10), Cell.Null)) ++ joined

  private def i(value: Int): Cell = Cell.Int32(value)

  private def l(value: Long): Cell = Cell.Int64(value)

  private def dec(unscaled: Long): Cell = Cell.Decimal(4, 2, unscaled)

  private def rows(parts: Seq[Partition[WideRow]]): Vector[Vector[Cell]] =
    parts.iterator.flatMap(_.data.iterator).map(_.cells).toVector

  private def bag(parts: Seq[Partition[WideRow]]): Vector[Vector[Cell]] = sorted(rows(parts))

  private def sorted(cells: Vector[Vector[Cell]]): Vector[Vector[Cell]] = cells.sortBy(_.toString)

  private def names(parts: Seq[Partition[WideRow]]): Vector[String] =
    parts.iterator.flatMap(_.data.iterator).take(1).toVector.flatMap(_.fields.map(_.name))

  private def collected(planned: DistCollection[WideRow]): Vector[Vector[Cell]] =
    planned.collect().toVector.map(_.cells)

  private def stage(planned: DistCollection[WideRow]): Seq[Partition[WideRow]] =
    ColumnStage.run(lowered(planned), QueryContext.compatibility).getOrElse(fail("did not stage"))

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
