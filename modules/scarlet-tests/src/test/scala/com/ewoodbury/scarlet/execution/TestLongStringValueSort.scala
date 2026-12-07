package com.ewoodbury.scarlet.execution
import org.scalatest.BeforeAndAfterEach

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.ScarletConf
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Long, string and int value sorts as one [[TypedCase]] table.
 *
 * Order is value descending, then key ascending. A null long orders as zero and stays null. A null
 * string key orders as `""` and stays null. A null int value orders as zero and stays null. Ties
 * are avoided so the sampled row partitioner and the rank split must agree. A `decline` row pins
 * no lowering and still checks its rows on both paths.
 */
class TestLongStringValueSort extends TypedCaseSuite with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultShufflePartitions = 4,
        spillEnabled = true,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(originalConf)
    ()

  private def owned = DistCollection.ofLongPairs(
    Array(5L, 1L, 3L, 8L, 2L, 0L, 7L, 4L, 6L, 9L),
    Array(1L, 9L, 9L, 0L, 4L, 4L, -1L, 9L, 2L, 1L),
    3,
  )
  private def longs = DistCollection.ofLongPairs(Array(1L, 2L, 3L), Array(3L, 1L, 2L), 2)
  private def projected = longs.map((pair: (Long, Long)) => (pair._1, pair._2))
  private def mapped = longs.mapValues((value: Long) => value + 1L)
  private def strings = DistCollection(Seq("b" -> 1, "a" -> 3), 2)
  private def copied(data: DistCollection[(String, Int)]) =
    data.map((pair: (String, Int)) => (pair._1, pair._2))
  private val desc = Seq(1L -> 3L, 3L -> 2L, 2L -> 1L)

  private def lowers[A](id: String, shape: String, expected: Seq[A])(build: => DistCollection[A]) =
    TypedCase(id, () => build, expected, Some(Some(shape)), ordered = true)

  private def declines[A](id: String, expected: Seq[A])(build: => DistCollection[A]) =
    TypedCase(id, () => build, expected, Some(None), ordered = true)

  table("sortByLongValueDesc")(
    lowers(
      "owned scan by value, then key",
      "SortByLongValueDesc(Scan)",
      Seq(
        1L -> 9L,
        3L -> 9L,
        4L -> 9L,
        0L -> 4L,
        2L -> 4L,
        6L -> 2L,
        5L -> 1L,
        9L -> 1L,
        8L -> 0L,
        7L -> -1L,
      ),
    )(
      owned.sortByLongValueDesc,
    ),
    lowers(
      "null key and null value order as zero",
      "SortByLongValueDesc(Scan)",
      Seq(
        pair(longRef(1L), longRef(10L)),
        pair(absentLong, longRef(7L)),
        pair(longRef(3L), longRef(5L)),
        pair(longRef(4L), longRef(1L)),
        pair(longRef(2L), absentLong),
      ),
    )(longNulls().sortByLongValueDesc),
    lowers("one project", "SortByLongValueDesc(Project(Scan))", desc)(
      projected.sortByLongValueDesc,
    ),
    lowers(
      "one mapValues",
      "SortByLongValueDesc(MapValue(Scan))",
      Seq(1L -> 4L, 3L -> 3L, 2L -> 2L),
    )(
      mapped.sortByLongValueDesc,
    ),
    lowers("filterKeys over a project", "SortByLongValueDesc(FilterKey(Project(Scan)))", desc)(
      projected.filterKeys((key: Long) => key > 0L).sortByLongValueDesc,
    ),
    lowers("filterValues", "SortByLongValueDesc(FilterValue(Scan))", desc)(
      longs.filterValues((value: Long) => value > 0L).sortByLongValueDesc,
    ),
    declines("two mapValues", Seq(1L -> 5L, 3L -> 4L, 2L -> 3L))(
      mapped.mapValues((value: Long) => value + 1L).sortByLongValueDesc,
    ),
    declines("filterValues over mapValues", Seq(1L -> 4L, 3L -> 3L, 2L -> 2L))(
      mapped.filterValues((value: Long) => value > 0L).sortByLongValueDesc,
    ),
    declines("a row filter over a project", desc)(
      projected.filter((pair: (Long, Long)) => pair._2 > 0L).sortByLongValueDesc,
    ),
  )

  table("sortByStringValueDesc")(
    lowers(
      "by the int value, then the string key",
      "SortByStringValueDesc(Scan)",
      Seq("a" -> 3, "aa" -> 3, "c" -> 3, "" -> 2, "b" -> 1, "d" -> 0),
    )(
      DistCollection(
        Seq("b" -> 1, "a" -> 3, "c" -> 3, "" -> 2, "d" -> 0, "aa" -> 3),
        3,
      ).sortByStringValueDesc,
    ),
    lowers(
      "null key and null value",
      "SortByStringValueDesc(Scan)",
      Seq(
        stringPair("b", intRef(4)),
        stringPair(null, intRef(2)),
        stringPair("a", intRef(2)),
        stringPair("c", absentInt),
      ),
    )(
      stringNulls().sortByStringValueDesc,
    ),
    lowers("one project", "SortByStringValueDesc(Project(Scan))", Seq("a" -> 3, "b" -> 1))(
      copied(strings).sortByStringValueDesc,
    ),
    lowers("one mapValues", "SortByStringValueDesc(MapValue(Scan))", Seq("a" -> 4, "b" -> 2))(
      strings.mapValues((value: Int) => value + 1).sortByStringValueDesc,
    ),
    declines("a second map", Seq("a" -> 3, "b" -> 1))(
      copied(copied(strings)).sortByStringValueDesc,
    ),
  )

  table("sortByIntValueDesc")(
    lowers("int pair scan", "SortByIntValueDesc(Scan)", Seq(1 -> 2, 2 -> 1))(
      DistCollection.ofIntPairs(Array(1, 2), Array(2, 1), 2).sortByIntValueDesc,
    ),
  )

  "sortByLongValueDesc" should "take a one-row prefix through tryTake" in {
    ColumnarPlanner.tryTake(longs.sortByLongValueDesc.plan, 1).map(_.size) shouldBe Some(1)
  }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def longNulls(): DistCollection[(Long, Long)] =
    DistCollection(
      Seq(
        pair(longRef(1L), longRef(10L)),
        pair(absentLong, longRef(7L)),
        pair(longRef(3L), longRef(5L)),
        pair(longRef(4L), longRef(1L)),
        pair(longRef(2L), absentLong),
      ),
      3,
    )

  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.AsInstanceOf"))
  private def stringNulls(): DistCollection[(String, Int)] =
    DistCollection(
      Seq(
        stringPair("b", intRef(4)),
        stringPair(null, intRef(2)),
        stringPair("a", intRef(2)),
        stringPair("c", absentInt),
      ),
      3,
    )

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def pair(key: java.lang.Long, value: java.lang.Long): (Long, Long) =
    Tuple2(key, value).asInstanceOf[(Long, Long)]

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def absentLong: java.lang.Long = null

  private def longRef(value: Long): java.lang.Long = java.lang.Long.valueOf(value)

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def stringPair(key: String, value: java.lang.Integer): (String, Int) =
    Tuple2(key, value).asInstanceOf[(String, Int)]

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def absentInt: java.lang.Integer = null

  private def intRef(value: Int): java.lang.Integer = java.lang.Integer.valueOf(value)
