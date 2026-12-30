# Keyed operations, joins, and partitioning

Pair operations on `Dataset`: grouping, joins, partitioning, and sorts. Checked on
`origin/main` (`37f6d47a`). The method table is
[DATASET-API.md](DATASET-API.md). Hash-exchange nulls and spill are
[SPILL-AND-NULLS.md](SPILL-AND-NULLS.md). Join measurements are
[JOIN-PARALLELISM.md](JOIN-PARALLELISM.md).

## Grouping and aggregation

`groupByKey` (`Dataset.scala:421-427`) shuffles pairs and returns
`(K, Iterable[V])`. A null key is dropped and does not form a group. A null value stays
in its group: the drop tests only the key (`NullKeys.scala:12-15`). The method does not
document a key order. `collect` concatenates partition rows in partition order
(`DefaultExecutionService.scala:131-132`). Inside one already
key-partitioned partition, values follow input order (`Stage.scala:142-153`). The local
group builds a hash map (`groupMap`), so key order inside a partition is hash order, not
encounter order.

`reduceByKey(op)` (`Dataset.scala:505-515`) shuffles and returns one `(K, V)` per
remaining key. `op` must be associative and commutative. Scarlet may combine values
inside a mapper partition before the shuffle and again after. A null key is dropped. A
key with one value is returned unchanged (`Stage.scala:204-213`). Key order inside a
partition is that same hash order.

`groupedSum` is an action on `(Int, Int)` pairs (`DatasetActions.scala:121-132`).
It sums values by key as a `Long`, then folds those group sums into one `Long`. Empty
input returns zero. The total does not wrap at `Int`. A null key or a null value drops
that row (`DefaultExecutionService.scala:652-687`). A source of int pairs runs the wide
kernel. A preceding `filter`, `filterKeys`, `filterValues`, or pair `map` runs inside
that scan. Any other shape sums on the row engine. `reduceByKey` still applies its own
`(Int, Int) => Int` operator.

`groupByKey` and `reduceByKey` hash by the pair key into
`EngineConfig.defaultShufflePartitions` (default 4; the value must be positive,
`EngineConfig.scala:10-11`, `:143-144`). When the child is already hash-partitioned at
that width, the local group or reduce is appended and that shuffle is skipped
(`StageBuilder.scala:821-850`, `Operation.scala:227-229`). Spill of the hash exchange,
including count, reduce, and group, is in
[SPILL-AND-NULLS.md](SPILL-AND-NULLS.md). `spillEnabled` defaults to false.

## Joins and cogroup

`JoinPlace` and `JoinHint` (`JoinPlace.scala:10-15`):

| Name | Meaning |
| --- | --- |
| `JoinPlace.Inner`, `Left`, `Right`, `Full` | Typed pair joins |
| `JoinPlace.Wide` | Column join. `outer` still means left outer, and the hint is empty |
| `JoinHint.ShuffleHash`, `SortMerge`, `Broadcast` | Strategy hint on a typed pair join |

`join` (`DatasetJoins.scala:74-84`) is an inner pair join with no hint. A null key
is dropped on both sides and does not match. Matching keys emit the cartesian product
(`Task.scala:87-110`). With no hint, the row executor selects a strategy
(`StageExecutor.scala:213-227`, `JoinExecutor.scala:28-42`): broadcast when either side
has at most `broadcastJoinThreshold` rows (default 1000, `EngineConfig.scala:18-19`),
otherwise sort-merge when `enableSortMergeJoin` is true (the default, `:27-31`),
otherwise shuffle-hash. A tie broadcasts the left side (`JoinExecutor.scala:61-76`).
The method does not document an output order.

The pinned inner joins store a hint: `shuffleHashJoin` (`:136-151`), `sortMergeJoin`
(`:153-168`), and `broadcastJoin` (`:170-185`). `broadcastJoin` matches shuffle-hash in
multiplicity, values, and nulls, and its order is unspecified.

`leftOuterJoin` (`:86-100`), `rightOuterJoin` (`:102-116`), and `fullOuterJoin`
(`:118-134`) pass no hint. Matching keys emit the cartesian product. A missing side is
`None`. A null key never matches. A preserved null-key row is emitted once with `None`
on the other side (`NullKeys.scala:6-8`). Order is unspecified. The row executor always
shuffle-hashes an outer join and ignores a strategy hint
(`StageExecutor.scala:230-244`). The columnar planner runs an int-pair outer join for an
absent hint, a shuffle-hash hint, a broadcast hint, or an explicit sort-merge hint (the
three outer scaladocs).

Each typed pair join and `cogroup` shuffles to `defaultShufflePartitions`
(`StageBuilderParts.scala:122`, `StageBuilder.scala:712-729`).

`cogroup` (`DatasetJoins.scala:245-253`) returns
`(K, (Iterable[V], Iterable[W]))`. A null key is dropped on either side and does not
form a group. A key on only one side has an empty sequence on the other
(`Task.scala:62-85`).

`joinColumns` (`DatasetJoins.scala:11-18`) is the wide inner join on one int or
long column. The right side is the build. A known build count at or under the broadcast
threshold broadcasts; any other build hashes. A null key is dropped. A null payload
stays. Output is every left column, then every right column except the key. The hash
and broadcast forms, and the left-outer column joins, follow at `:20-57`. The wide-join
table is in [DATASET-API.md](DATASET-API.md).

## Partitioning

`repartition(n)` (`Dataset.scala:302-307`) and `coalesce(n)` (`:309-314`) both
shuffle into `n` partitions. The writer hashes the whole element through the configured
partitioner (`ShuffleHandler.scala:219-241`). The stage records that result as an
unknown distribution of width `n`, so a later `groupByKey` or `reduceByKey` still
shuffles to `defaultShufflePartitions` (`StageBuilderParts.scala:179-191`).
`repartition` skips its shuffle when the upstream already has that same non-hash width
(`Operation.scala:239-241`). `coalesce` always shuffles (`:243-246`).

`partitionBy(n)` (`Dataset.scala:316-321`) hashes the pair key with the runtime's
configured partitioner into exactly `n` partitions. The local runtime installs
`HashPartitioner` (`ScarletRuntime.scala:32`), which uses `floorMod(hashCode, n)`. A
null key hashes as 0 and lands in partition 0; the partitioner keeps the row
(`HashPartitioner.scala:5-16`). The call skips its shuffle when the upstream is already
hash-partitioned at `n` (`Operation.scala:236-237`). The stage then passes those
partitions through (`StageExecutor.scala:148-151`).

A later `groupByKey`, `reduceByKey`, `countByKey`, count-sum, or min/max skips its own
shuffle only when that hash width equals `defaultShufflePartitions`
(`Operation.scala:227-234`, `StageBuilder.scala:821-838`). `partitionBy` at any other
width still leaves a shuffle for `groupByKey` under the default of 4. `mapIntKey` drops
the hash guarantee because the key changed, so `partitionBy`, then `mapIntKey`, then
`countByKey` shuffles on the new key (`Dataset.scala:347-351`).

Public source factories such as `Dataset.ofIntPairs` build one partition
(`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/Dataset.scala:273-274`). The
internal `DatasetPlans`/`DatasetSource` factories still take a `numPartitions` and split input
in order across exactly that many partitions, including empty ones. That
split is not a key hash, so the first keyed operation still shuffles.

## Sorting pairs

`sortBy(keyFunc)` (`DatasetSorts.scala:36-42`) stays a `Plan.SortByOp` on the row
path. It range-partitions into `defaultShufflePartitions` (`SortStages.scala:59-89`) and
sorts each partition with `sortBy` on the key (`Stage.scala:216-224`). Concatenating
those partitions in index order is the global order (`StageExecutor.scala:247-256`).
Equal keys keep the order they had inside that range partition.

The typed sorts store `Rel.Sort` and run on the row path unless the scaladoc's shape
lowers. Generic `sortBy` does not call them.

| Method | Order | Nulls | Lines |
| --- | --- | --- | --- |
| `sortByIntKey` | int key ascending | a null key orders as 0 and stays null | `:44-61` |
| `sortByIntValueDesc` | value descending, then key ascending; ties keep input order | a null orders as 0 and stays null | `:63-78` |
| `sortByLongKey` | long key ascending | a null key orders as 0 and is retained | `:80-98` |
| `sortByStringKey` | `String.compareTo`; ties keep input order | a null key orders as `""` and stays null | `:100-117` |
| `sortByLongValueDesc` | value descending, then key; ties keep input order | a null orders as 0 and stays null | `:119-129` |
| `sortByStringValueDesc` | value descending, then key; ties keep input order | a null key orders as `""`, a null value as 0 | `:131-142` |
| `sortByIntLongKey` | int key ascending | a null key orders as 0 and stays null | `:144-150` |
| `sortByIntLongValueDesc` | long value descending, then int key | a null long orders as 0 and stays null | `:152-158` |

Over the budget, with spill on, `sortByIntKey`, `sortByLongKey`, and `sortByStringKey`
spill a survivor index and do not write dropped rows. At or under the budget, and
whenever spill is off, the in-memory split writes nothing (those three scaladocs).

## Example

The program below sits outside `com.ewoodbury.scarlet`. It groups order pairs, joins the
reduced orders to prices, and repartitions the orders. The sink sorts keys because
`groupByKey` and `join` do not document a key order. It was compiled and run on
Homebrew JDK 17 against `scarlet-tests/Test/fullClasspath` built from this commit.

```scala
import com.ewoodbury.scarlet.api.Dataset

object KeyedOperationsExample:
  def main(args: Array[String]): Unit =
    val orders = Dataset.ofIntPairs(
      Array(1, 1, 2, 3),
      Array(10, 20, 5, 7)
    )
    val prices = Dataset.ofIntPairs(
      Array(1, 2, 4),
      Array(100, 200, 400)
    )
    val groups = orders.groupByKey.collect().toSeq.sortBy(_._1).map { case (key, values) =>
      (key, values.toSeq)
    }
    val joined = orders.reduceByKey(_ + _).join(prices).collect().toSeq.sortBy(_._1)
    val widths = orders.repartition(3).mapPartitions(rows => Iterator(rows.size)).collect().toSeq
    println(s"groups=$groups")
    println(s"joined=$joined")
    println(s"repartition=$widths")
    println(s"groupedSum=${orders.groupedSum}")
```

```
groups=Vector((1,IndexedSeq(10, 20)), (2,IndexedSeq(5)), (3,IndexedSeq(7)))
joined=Vector((1,(30,100)), (2,(5,200)))
repartition=List(3, 0, 1)
groupedSum=42
```
