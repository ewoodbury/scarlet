package com.ewoodbury.scarlet.execution
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * The execution route is the binder tag for a hash aggregate and the child layout for a pair.
 *
 * [[KernelChoice.IntLongProjectSum]] is the only tag that runs [[IntLongReduce]]. The route reads
 * the tag stored on the hash aggregate. [[KindTable.isIntLongAggregate]] is the schema fact and is
 * not that label. A joined sum publishes wide columns: it lowers onto the wide join and the group
 * operators and does not enter [[IntLongReduce]]. A count of that project is
 * [[KindTable.CountArm.IntLong]] because [[KindTable.countArm]] still calls
 * [[KindTable.isIntLong]]. Long and string counts publish through their own kernels. A pass that
 * maps every other tag to the old match is not this test.
 */
class TestExecutionRoute
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport:

  private val saved = EngineConfig.get

  override def beforeEach(): Unit =
    EngineConfig.set(saved.copy(columnarExecution = true))
    ScarletRuntime.get.shuffle.clear()
    IntLongReduce.resetColumnsForTest()
    HashReduce.resetByKeyForTest()
    HashCount.resetByKeyForTest()
    LongHashCount.resetByKeyForTest()
    StringHashCount.resetByKeyForTest()
    WideGroup.resetEmitsForTest()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(saved)
    IntLongReduce.resetColumnsForTest()
    HashReduce.resetByKeyForTest()
    HashCount.resetByKeyForTest()
    LongHashCount.resetByKeyForTest()
    StringHashCount.resetByKeyForTest()
    ()

  "a projected join sum" should "run IntLongReduce from the binder" in {
    val left = pairs(Array(1, 2, 1), Array(10, 20, 30))
    val right = pairs(Array(1, 2, 3), Array(100, 200, 300))
    val summed = project(left, right).reduceByKey(add)
    val root = PhysicalPlanner
      .lower(summed.plan, QueryContext.compatibility)
      .getOrElse(fail("sum did not lower"))
    root match
      case PhysicalOp.Agg(_, AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntLongSum), _) =>
        succeed
      case other => fail(s"expected an int-long sum aggregate, got $other")
    val child = exchangeChild(root)
    KindTable.reduceArm(child, add) shouldBe
      KindTable.Arm.IntLongReduce
    KindTable.decodesAsIntLongSum(root) shouldBe true
    val columnar = published(summed.collect().toMap)
    IntLongReduce.columnsCallsForTest should be > 0
    columnar shouldBe row(summed.collect().toMap)
  }

  "an int pair reduce" should "stay off IntLongReduce" in {
    val reduced = pairs(Array(1, 2, 1), Array(10, 20, 30)).reduceByKey(intAdd)
    val root = PhysicalPlanner
      .lower(reduced.plan, QueryContext.compatibility)
      .getOrElse(fail("reduce did not lower"))
    root match
      case PhysicalOp.Agg(_, AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntHash), _) =>
        succeed
      case other => fail(s"expected an int hash aggregate, got $other")
    KindTable.reduceArm(exchangeChild(root), intAdd) shouldBe
      KindTable.Arm.IntHashAggregate
    KindTable.decodesAsIntLongSum(root) shouldBe false
    val columnar = published(reduced.collect().toMap)
    IntLongReduce.columnsCallsForTest shouldBe 0
    HashReduce.byKeyCallsForTest should be > 0
    columnar shouldBe row(reduced.collect().toMap)
  }

  "sumJoinLeft" should "keep its wide layout off IntLongReduce" in {
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 2), Array(100, 200))
    val summed = left.join(right).sumJoinLeft
    val root = PhysicalPlanner
      .lower(summed.plan, QueryContext.compatibility)
      .getOrElse(fail("joined sum did not lower"))
    root match
      case PhysicalOp.WideProject(_: PhysicalOp.WideJoin, _, _) => succeed
      case other => fail(s"expected a wide project over a wide join, got $other")
    root.kind shouldBe PhysicalOp.Kind.Columns
    KindTable.isIntLongAggregate(root) shouldBe false
    KindTable.decodesAsIntLongSum(root) shouldBe false
    val columnar = published(summed.collect().toMap)
    IntLongReduce.columnsCallsForTest shouldBe 0
    columnar shouldBe row(summed.collect().toMap)
  }

  "a non-adding reducer on an int-long project" should "not take the schema route" in {
    val triples = PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty)
    val longest = (left: Long, right: Long) => math.max(left, right)
    val project = PhysicalOp.Project(triples, (row: Int) => row)
    val aggregate = PhysicalOp.Agg(
      PhysicalOp.Exchange(project),
      AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntLongSum),
      AggKind.ReduceByKey(longest),
    )
    val source = Plan.MapOp(
      TypedJoin.inner(intPairs, intPairs, TypedJoin.hint(None)),
      (row: (Int, (Int, Int))) => (row._1, row._2._1.toLong),
    )
    KindTable.known(project) shouldBe KindTable.AssumedIntLong
    KindTable.isIntLongAggregate(aggregate) shouldBe true
    KindTable.reduceArm(project, longest) shouldBe
      KindTable.Arm.IntHashAggregate
    val reduced = TypedAggregate.reduce(source, longest)
    KindTable.decodesAsIntLongSum(aggregate) shouldBe false
    KindTable.reduceArm(project, add) shouldBe KindTable.Arm.IntLongReduce
    PhysicalPlanner.lower(reduced).shouldBeEmpty
    // This node lowers to nothing, so collect never reaches it. interpret still must not use the
    // schema test: that test is true here, and it would enter IntLongReduce before declining.
    IntLongReduce.resetColumnsForTest()
    try RunColumns.interpret(aggregate)
    catch case _: RuntimeException => ()
    IntLongReduce.columnsCallsForTest shouldBe 0
  }

  "pair layouts" should "name the arm the tag shares" in {
    val ints = PhysicalOp.Scan(PhysicalOp.Kind.Ints, Seq.empty)
    val longColumn = PhysicalOp.Scan(PhysicalOp.Kind.Longs, Seq.empty)
    val doubles = PhysicalOp.Scan(PhysicalOp.Kind.Floats, Seq.empty)
    val strings = PhysicalOp.Scan(PhysicalOp.Kind.Strings, Seq.empty)
    val pairs = PhysicalOp.Scan(PhysicalOp.Kind.Pairs, Seq.empty)
    val longs = PhysicalOp.Scan(PhysicalOp.Kind.LongPairs, Seq.empty)
    val text = PhysicalOp.Scan(PhysicalOp.Kind.StringPairs, Seq.empty)
    val grouped =
      PhysicalOp.Agg(PhysicalOp.Exchange(pairs), AggForm.GroupByKey, AggKind.GroupByKey)
    val triples =
      PhysicalOp.Project(PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty), (row: Int) => row)
    val aggregate = PhysicalOp.Agg(
      PhysicalOp.Exchange(triples),
      AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntHash),
      AggKind.ReduceByKey(add),
    )
    KindTable.pairArm(pairs) shouldBe Some(KindTable.PairArm.IntPairs)
    KindTable.pairArm(longs) shouldBe Some(KindTable.PairArm.LongPairs)
    KindTable.pairArm(text) shouldBe Some(KindTable.PairArm.StringPairs)
    KindTable.pairArm(grouped).shouldBeEmpty
    KindTable.pairArm(triples).shouldBeEmpty
    KindTable.known(grouped) shouldBe KindTable.Grouped
    KindTable.distinctArm(ints) shouldBe KindTable.DistinctArm.Ints
    KindTable.distinctArm(longColumn) shouldBe KindTable.DistinctArm.Longs
    KindTable.distinctArm(doubles) shouldBe KindTable.DistinctArm.Doubles
    KindTable.distinctArm(strings) shouldBe KindTable.DistinctArm.Strings
    KindTable.mapValueArm(pairs) shouldBe KindTable.MapValueArm.IntValues
    KindTable.mapValueArm(longs) shouldBe KindTable.MapValueArm.LongValues
    KindTable.mapValueArm(text) shouldBe KindTable.MapValueArm.StringValues
    KindTable.stringPairs(text) shouldBe true
    KindTable.stringPairs(pairs) shouldBe false
    KindTable.countArm(pairs) shouldBe KindTable.CountArm.IntPairs
    KindTable.countArm(longs) shouldBe KindTable.CountArm.LongPairs
    KindTable.countArm(text) shouldBe KindTable.CountArm.StringPairs
    KindTable.countArm(triples) shouldBe KindTable.CountArm.IntLong
    KindTable.known(aggregate) should not be KindTable.AssumedIntLong
    KindTable.countArm(aggregate) shouldBe KindTable.CountArm.IntLong
  }

  "a long count" should "run the long kernel" in {
    val counted = DatasetPlans.ofLongPairs(Array(1L, 2L, 1L), Array(10L, 20L, 30L), 2).countByKey
    val root = PhysicalPlanner
      .lower(counted.plan, QueryContext.compatibility)
      .getOrElse(fail("long count did not lower"))
    KindTable.countArm(countChild(root)) shouldBe KindTable.CountArm.LongPairs
    val columnar = published(counted.collect().toMap)
    // The long count runs the SQL grouped-count kernel over the long pair stack; the dedicated
    // long kernel stays idle.
    WideGroup.emitCallsForTest shouldBe 1
    LongHashCount.byKeyCallsForTest shouldBe 0
    HashCount.byKeyCallsForTest shouldBe 0
    StringHashCount.byKeyCallsForTest shouldBe 0
    columnar shouldBe row(counted.collect().toMap)
  }

  "a string count" should "run the string kernel" in {
    val counted = DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2, "a" -> 3), 2).countByKey
    val root = PhysicalPlanner
      .lower(counted.plan, QueryContext.compatibility)
      .getOrElse(fail("string count did not lower"))
    KindTable.countArm(countChild(root)) shouldBe
      KindTable.CountArm.StringPairs
    val columnar = published(counted.collect().toMap)
    StringHashCount.byKeyCallsForTest should be > 0
    LongHashCount.byKeyCallsForTest shouldBe 0
    HashCount.byKeyCallsForTest shouldBe 0
    columnar shouldBe row(counted.collect().toMap)
  }

  "a count of a triple project" should "enter IntLongCount and publish" in {
    val left = pairs(Array(1, 2, 1), Array(10, 20, 30))
    val right = pairs(Array(1, 2, 3), Array(100, 200, 300))
    val counted = project(left, right).countByKey
    val root = PhysicalPlanner
      .lower(counted.plan, QueryContext.compatibility)
      .getOrElse(fail("count did not lower"))
    KindTable.countArm(countChild(root)) shouldBe KindTable.CountArm.IntLong
    val columnar = published(counted.collect().toMap)
    HashCount.byKeyCallsForTest shouldBe 0
    LongHashCount.byKeyCallsForTest shouldBe 0
    StringHashCount.byKeyCallsForTest shouldBe 0
    columnar shouldBe row(counted.collect().toMap)
  }

  private def add: (Long, Long) => Long = (left, right) => left + right

  private def intAdd: (Int, Int) => Int = (left, right) => left + right

  private def pairs(keys: Array[Int], values: Array[Int]): Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(keys, values, 2)

  private def intPairs: Plan[(Int, Int)] =
    Plan.Source(Seq(Partition(Seq((1, 10)))))

  private def project(
      left: Dataset[(Int, Int)],
      right: Dataset[(Int, Int)],
  ): Dataset[(Int, Long)] =
    left.join(right).map { case (key, pair) => (key, pair._1.toLong) }

  private def exchangeChild(op: PhysicalOp): PhysicalOp = op match
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.HashAggregate(_), _) => child
    case other => fail(s"expected a hash aggregate exchange, got ${other.shape}")

  private def countChild(op: PhysicalOp): PhysicalOp = op match
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountByKey, _) => child
    case PhysicalOp.WideGroup(child, _, _, _, _, _) if CountByGroup.decodes(op) => child
    case other => fail(s"expected a count exchange, got ${other.shape}")

  private def published[A](body: => A): A =
    val sink = new CountingSink
    val result = ColumnMetrics.withSink(sink)(body)
    sink.batchCount should be > 0L
    result
