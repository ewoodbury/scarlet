# Architecture

Scarlet is a data processing engine inspired by Spark, written in Scala 3. It has one relational
plan (`Rel`), one physical columnar planner and executor (`PhysicalPlanner` / `Executor`) for the
shapes it accepts, and a row fallback (`RowBoundary` and the row stage engine) for plans it
refuses, including arbitrary Scala lambdas. Type erasure is confined to named boundaries. Current
routing is in `docs/EXECUTION.md`; the deferred target design is in `docs/PHYSICAL-V2.md`.

## Module layout

| Module | Responsibility |
|---|---|
| `scarlet-api` | `DistCollection`: the user-facing lazy API. Builds `Plan` trees, triggers actions. |
| `scarlet-core` | `Plan` ADT, `Rel`, `Plan.RelOp`, `Partition`, `ScarletConf`, `ExecutionService` SPI, IDs, `ColumnExpr`, `WideRow`. |
| `scarlet-execution` | The compiler and runtime: `StageBuilder`, `Stage`, `Operation`/`WideOp`, `DAGScheduler`, `ExecutionPlanner`, `StageExecutor`, `ShuffleHandler`, `JoinExecutor`, `Task`, `ColumnLower`, `Executor`. |
| `scarlet-runtime` | Execution SPIs (`TaskScheduler`, `ShuffleService`, `Partitioner`, `BroadcastService`) and local in-memory implementations. |
| `scarlet-columnar` | Column batches, vector kernels, hash aggregate and join, wide join/group/order kernels, and a local hash exchange. |
| `scarlet-sql` | SQL frontend: JSqlParser to wide `DistCollection` builders. Depends on `scarlet-api` and `scarlet-columnar`. |
| `scarlet-io` | Optional streaming CSV and NDJSON readers and writers; JDK-only; depends on `scarlet-api` and `scarlet-core`; not a dependency of the umbrella `scarlet` artifact. |
| `scarlet-parquet` | Optional streaming Parquet reader and writer; JDK-only, zero third-party dependencies; depends on `scarlet-api` and `scarlet-core`; not a dependency of `scarlet-io` or the umbrella `scarlet` artifact. |
| `scarlet-bench` | Benchmark programs and studies; not published and not aggregated by `sbt test`. |
| `scarlet-tests` | Aggregated ScalaTest suite (sequential by design; see Testing notes). |
| `scarlet` | Umbrella artifact `"com.ewoodbury" %% "scarlet"`: no sources; its POM depends on `scarlet-api`, `scarlet-sql`, and `scarlet-execution`. |

Dependency direction: `api -> core`; `sql -> api, columnar`; `execution -> api, core, runtime, columnar`;
`runtime -> core`; `io -> api, core`; `parquet -> api, core`; `tests -> api, execution, runtime, columnar, sql, io, parquet`;
`bench -> tests` (test-only, not published); the umbrella `scarlet` -> `api, sql, execution` and not
`io`, `parquet`, `bench`, or tests. `columnar` depends on `core` for `ScarletConf` and does not name `Plan`.
The logical layer cannot name physical types — the split is enforced by the build. The optional
`scarlet-parquet` module is on `main` (PR #983, merged as `4562c323`); it is not a dependency of
`scarlet-io`.

## Logical vs physical

Two vocabularies, separated at the module level:

- **Logical** (`scarlet-core`): `Plan[A]` — an immutable, lazy tree of what the user asked for.
  `DistCollection` transformations only prepend nodes; nothing runs until an action.
- **Physical** (`scarlet-execution`): `StageGraph` — stages, dependencies, shuffle boundaries.
  Narrow operations are fused into stages; wide operations become shuffle stages carrying a
  structured `WideOp` record. `PhysicalPlanner` is the one physical columnar planner: it lowers an eligible plan
  to a separate `PhysicalOp` tree through the family planners `PlanNarrow`, `PlanJoin`,
  `PlanAggregate`, and `PlanSort` on the shared binder core `PlanInfo`, and `Executor`
  interprets that tree through the `Run*` files. Selection and fusion are documented under
  "Columnar completion contract" below, and declared-apply and boolean-pipeline details in `FunctionWitness` and
  `BoolPipeline`.

The rule: `Plan` is legal in the compiler (`StageBuilder` reads it to compile), illegal in the
executor (`StageExecutor`/`ShuffleHandler`/`ExecutionPlanner` dispatch only on `WideOp`).

## The execution path

Execution is synchronous. There is no effect type on the path; Cats Effect was removed.

`Sql.run` is a frontend onto the same service: it builds wide `DistCollection` plans and
does not compile SQL itself. `DefaultExecutionService` hands a `Plan.RelOp` to
`PhysicalPlanner`, which lowers its `Rel` tree through `ColumnLower`. Every accepted wide
physical tree (a narrow scan, filter, project, compute, and limit tree, a group, a hash or
broadcast join, a sort, and the set and window nodes) runs on `Executor` / `StageExecutor`, the
one physical columnar planner/executor; a tree it does not accept is refused. Refused plans,
including arbitrary Scala lambdas, run on the row fallback: `RowBoundary` handles mixed
row/column boundaries, and `DAGScheduler` / `StageBuilder` / `StageExecutor` handle fully refused
plans. A keyed group and a
hash join emit one partition per shuffle bucket. The staged keyed group uses
the `HashExchange` bucket rule in memory and does not hash-exchange through
the shuffle first. The staged hash join uses the `WideJoin` kernels and the
same bucket rule in memory and does not shuffle both sides first. A broadcast join, a sort, and a limit gather to one partition. The
staged broadcast join and the staged limit run in memory and do not
shuffle. The user-visible sort partition count stays one; the staged sort
uses the `WideOrder` kernel and does not range-shuffle into
that single partition. Group, sort, and live staged batches share one
`MemoryAccount` on the query; `spillEnabled` stays false. See
`docs/EXECUTION.md`.

```text
DistCollection action or Sql.run
  -> ExecutionService (SPI, registered by the execution module)
  -> DefaultExecutionService
       executePartitions:
         bare Plan.Source: return its partitions
         Executor.act / PhysicalPlanner.accepted: lower and run an eligible typed or wide plan
         Plan.RelOp: PhysicalPlanner lowers the Rel tree and runs it on Executor
         RowBoundary: decode a lowered child or one lowered join side, verify against rows, then
           finish the row operator
         otherwise row stage path: DAGScheduler.executePartitions
            -> StageBuilder.buildStageGraph
            -> TopologicalSort
            -> ExecutionPlanner.runStages
                 StageExecutor.getInputPartitions
                 StageExecutor.executeStage
                 ExecutionPlanner.writeShuffleIfNeeded
       take:
         Executor.act(Take): decode the prefix when the tree preserves partitions
         otherwise RowBoundary.afterMiss or the row stage path
  -> final partitions, flattened only at the action boundary
```

The columnar planner accepts only supported typed plan shapes when
`ScarletConf.columnarExecution` is enabled. `TestColumnarContract` is the executable inventory:
its `Plan` match has no default case, so adding a logical node requires classifying it. The suite
asserts both `partitioning` and the exact `PhysicalOp.shape`; this table mirrors that contract.
`TestTypeCoverage` is a separate type-by-operation matrix. It does not replace that inventory.
`columnarBatchSize` (default 8192) sets the morsel width: the row budget of the batches the
columnar path exchanges, through `PhysicalPlanner.batchSize`. `NarrowPipeline.ChunkRows` (4096) is
a separate, fixed internal chunk width — the rows per chunk of the fused narrow pass, whose
scratch columns stay in the core's cache — and `columnarBatchSize` does not change it.
Public columnar results: `collectColumns` returns `Vector[ColumnarBatch]` and `openColumns` streams
the same batches through an `AutoCloseable` `ColumnarCursor`, for wide-row collections; on the
input side, the owned `WideInput` builders take the caller's arrays without copying under their
no-mutation contract.

### Columnar completion contract

The following 251 accepted physical-plan fixtures report the stated layout and lower to the stated physical shape. The excluded list has 32 shapes, for 283 covered in total. Those three counts are asserted in `TestColumnarContract`. All 28 filter/map orderings of lengths 2–4 are covered for int, long, double, and string. Boolean is not in that product.
`Unknown(2)` denotes the two source partitions in the small contract fixtures. Aggregate and join
outputs use `Hash(defaultShufflePartitions, RowKeyOrdinals)`. `sortByIntKey`, `sortByLongKey`, and
`sortByStringKey` use `Range(defaultShufflePartitions, Seq(0))` and `Sorted(Seq(0), Seq(true))`.
That ordering tag is ascending by effective key. A null int or long key orders as zero and stays
null. A null string key orders as `""` and stays null. Shape strings are exact.

| Accepted plan shape | Layout | `PhysicalOp.shape` |
|---|---|---|
| Int, long, and double source, including an empty long source | `Columnar` | `Scan` |
| Boolean source, including an empty source, one filter, and a two-filter chain | `Columnar` | `Scan`, `Filter(Scan)`, `Filter(Filter(Scan))` |
| Int, long, and double single filter / map | `Columnar` | `Filter(Scan)` / `Project(Scan)` |
| Int, long, double, and string filter/map runs of 2, 3, or 4 steps | `Columnar` for int/long/double; `Utf8Dict` for string | `Pipeline2(Scan)`, `Pipeline3(Scan)`, `Pipeline4(Scan)` |
| Five- and six-step int, long, double, and string runs | `Columnar` for int/long/double; `Utf8Dict` for string | `Project(Pipeline4(Scan))`, `Pipeline2(Pipeline4(Scan))` |
| String source, scalar filter/map, filter-map run, dictionary equality filter and mapped dictionary result | `Utf8Dict` | `Scan`, `Filter(Scan)`, `Project(Scan)`, `Pipeline2(Scan)`, `Filter(Scan)`, `Project(Filter(Scan))` respectively |
| Int-pair source and row/key/value filters. A boxed scan keeps a null component absent. An owned array has no nulls | `Columnar` | `Scan`, `FilterRow(Scan)`, `FilterKey(Scan)`, `FilterValue(Scan)` |
| `sortByIntKey` of an int-pair scan. Each source partition is sorted by effective key, then rank-merged into `defaultShufflePartitions`. A null key orders as zero and stays null. A null value is retained. Ties keep input order. Output partition sizes differ by at most one, each partition is sorted, and concatenation is globally sorted. Distribution is `Range(defaultShufflePartitions, Seq(0))` and ordering is `Sorted(Seq(0), Seq(true))`, ascending by that effective key. An int-pair filter, including a stack of one, sorts the survivor index and does not gather before the split. One int-pair `Project` on that scan or filter stack lowers as `SortByIntKey(Project(...))`. One key or value filter immediately above that project lowers as `SortByIntKey(FilterKey(Project(...)))` or `SortByIntKey(FilterValue(Project(...)))`. The sort reads those projected batches through the same rank split and does not read either function. One `MapKey` on that scan or filter stack lowers as `SortByIntKey(MapKey(...))`. One key or value filter immediately above that map lowers as `SortByIntKey(FilterKey(MapKey(...)))` or `SortByIntKey(FilterValue(MapKey(...)))`. The sort reads those published pairs through the same rank split and does not read either function. A null input key stays null, is not passed to `mapIntKey` or a key predicate, and orders as zero. A second slot, a whole-row filter, a second map, `mapValues`, a second slot or a whole-row filter above the project, and a long or string project stay on the row path. One int-pair `Project` on a scan or an int-pair filter stack under `sortByIntValueDesc` lowers as `SortByIntValueDesc(Project(...))`. One key or value filter immediately above that project lowers as `SortByIntValueDesc(FilterKey(Project(Scan)))` or `SortByIntValueDesc(FilterValue(Project(Scan)))`. The index names those projected rows, and `IntTopN` orders them. One `MapKey` on a scan or an int-pair filter stack lowers as `SortByIntValueDesc(MapKey(...))`. One key or value filter immediately above that map lowers as `SortByIntValueDesc(FilterKey(MapKey(...)))` or `SortByIntValueDesc(FilterValue(MapKey(...)))`. `IntTopN` orders those published pairs, value descending then key ascending. A null input key stays null, is not passed to `mapIntKey`, and orders as zero. A null value orders as zero and stays null. One int `mapValues` on that scan or filter stack lowers as `SortByIntValueDesc(MapValue(...))`. The sort orders the mapped pairs and does not read the function. A null value stays null and is not passed to `mapValues`. A second map, a slot above that `mapValues`, a second slot, a whole-row filter, a second slot or a whole-row filter above `MapKey` under `sortByIntKey`, and a project under the map stay on the row path. One filter above the sort is admitted only for a fully present int key column. A second filter stays on the row path. One filter above `sortByLongKey` or `sortByStringKey` is that same admission. Over the budget, with spill on, that survivor index is spilled and dropped rows are not written | `Columnar` | `SortByIntKey(Scan)`, `SortByIntKey(Project(Scan))`, `SortByIntKey(FilterKey(Project(Scan)))`, `SortByIntKey(FilterValue(Project(Scan)))`, `SortByIntKey(FilterKey(Scan))`, `SortByIntKey(FilterValue(FilterKey(Scan)))`, `SortByIntKey(MapKey(Scan))`, `SortByIntKey(MapKey(FilterKey(Scan)))`, `SortByIntKey(FilterKey(MapKey(Scan)))`, `SortByIntKey(FilterValue(MapKey(Scan)))`, `FilterRow(SortByIntKey(Scan))`, `SortByIntValueDesc(FilterKey(Project(Scan)))`, `SortByIntValueDesc(FilterValue(Project(Scan)))`, `SortByIntValueDesc(MapValue(...))` |
| `sortByLongKey` of a long-pair scan, or of filters over that scan. Rank boundaries match `sortByIntKey`. A null key orders as zero and stays null. A null value is retained. Ties keep input order. Distribution is `Range(defaultShufflePartitions, Seq(0))` and ordering is `Sorted(Seq(0), Seq(true))`. A key or value filter, including a stack of one, sorts the survivor index and does not gather before the split. A long-pair row filter sorts that survivor index, including a stack of one. One long-pair `Project` on that scan or filter stack lowers as `SortByLongKey(Project(...))`. One key or value filter immediately above that project lowers as `SortByLongKey(FilterKey(Project(...)))` or `SortByLongKey(FilterValue(Project(...)))`. The slot indexes the projected batches and is not applied to the scan under the project. `RankSplitLong` sorts that index and does not read either function. `mapValues`, a second map, a second slot, a whole-row filter above the project, and `MapKey` stay on the row path. One int-pair `Project` on a scan or an int-pair filter stack under `sortByIntValueDesc` lowers as `SortByIntValueDesc(Project(...))`. One key or value filter immediately above that project lowers as `SortByIntValueDesc(FilterKey(Project(Scan)))` or `SortByIntValueDesc(FilterValue(Project(Scan)))`. The index names those projected rows, and `IntTopN` orders them. One `MapKey` on that scan or filter stack lowers as `SortByIntValueDesc(MapKey(...))`. One key or value filter immediately above that map lowers as `SortByIntValueDesc(FilterKey(MapKey(...)))` or `SortByIntValueDesc(FilterValue(MapKey(...)))`. `IntTopN` orders those published pairs. A null input key stays null, is not passed to `mapIntKey`, and orders as zero. A null value orders as zero and stays null. One int `mapValues` on that scan or filter stack lowers as `SortByIntValueDesc(MapValue(...))`. The sort orders the mapped pairs and does not read the function. A null value stays null and is not passed to `mapValues`. A second map, a slot above that `mapValues`, a second slot, a whole-row filter, and a project under the map stay on the row path. One filter above the sort is admitted only for a fully present long key, as `FilterRow(SortByLongKey(Scan))`. A second filter, a key or value filter above the sort, and a null key stay on the row path. Over the budget, with spill on, each input partition is one sorted run and the runs are merged `spillFanIn` at a time. A key, value, or row filter spills that survivor index, and dropped rows are not written. The result matches this in-memory split. One input partition is still sorted in memory. At or under the budget, and whenever spill is off, the in-memory split runs and writes nothing | `Columnar` | `SortByLongKey(Scan)`, `SortByLongKey(Project(Scan))`, `SortByLongKey(FilterKey(Project(Scan)))`, `SortByLongKey(FilterValue(Project(Scan)))`, `SortByLongKey(FilterKey(Scan))`, `SortByLongKey(FilterRow(Scan))`, `SortByLongKey(FilterValue(FilterKey(Scan)))`, `FilterRow(SortByLongKey(Scan))` |
| `sortByStringKey` of a string-pair scan, or of filters over that scan. Rank boundaries match `sortByIntKey`. A present key orders by `String.compareTo` (UTF-16 code units). A null key orders as `""` and stays null. Ties keep input order. Distribution is `Range(defaultShufflePartitions, Seq(0))` and ordering is `Sorted(Seq(0), Seq(true))`. A key or value filter, including a stack of one, sorts the survivor index and does not gather before the split. A whole-row string filter sorts that survivor index, including a stack of one. One string-pair `Project` on that scan or filter stack lowers as `SortByStringKey(Project(...))`. One key or value filter immediately above that project lowers as `SortByStringKey(FilterKey(Project(...)))` or `SortByStringKey(FilterValue(Project(...)))`. The sort reads those published batches through `StringRankSplit` and does not read either function. `mapValues`, a second map, a second slot, and a whole-row filter above the project stay on the row path. One int-pair `Project` on a scan or an int-pair filter stack under `sortByIntValueDesc` lowers as `SortByIntValueDesc(Project(...))`. One key or value filter immediately above that project lowers as `SortByIntValueDesc(FilterKey(Project(Scan)))` or `SortByIntValueDesc(FilterValue(Project(Scan)))`. The index names those projected rows, and `IntTopN` orders them. One `MapKey` on that scan or filter stack lowers as `SortByIntValueDesc(MapKey(...))`. One key or value filter immediately above that map lowers as `SortByIntValueDesc(FilterKey(MapKey(...)))` or `SortByIntValueDesc(FilterValue(MapKey(...)))`. `IntTopN` orders those published pairs. A null input key stays null, is not passed to `mapIntKey`, and orders as zero. A null value orders as zero and stays null. One int `mapValues` on that scan or filter stack lowers as `SortByIntValueDesc(MapValue(...))`. The sort orders the mapped pairs and does not read the function. A null value stays null and is not passed to `mapValues`. A second map, a slot above that `mapValues`, a second slot, a whole-row filter, and a project under the map stay on the row path. One filter above the sort is admitted only for a fully present string key, as `FilterRow(SortByStringKey(Scan))`. A second filter, a key or value filter above the sort, and a null key stay on the row path. `""` is a present key. Over the budget, with spill on, each input partition is one sorted run and the runs are merged `spillFanIn` at a time. A key, value, or row filter spills that survivor index, and dropped rows are not written. The result matches this in-memory split. One input partition is still sorted in memory. At or under the budget, and whenever spill is off, the in-memory split runs and writes nothing | `StringPair` | `SortByStringKey(Scan)`, `SortByStringKey(Project(Scan))`, `SortByStringKey(FilterKey(Project(Scan)))`, `SortByStringKey(FilterValue(Project(Scan)))`, `SortByStringKey(FilterKey(Scan))`, `SortByStringKey(FilterRow(Scan))`, `SortByStringKey(FilterValue(FilterKey(Scan)))`, `FilterRow(SortByStringKey(Scan))` |
| Empty typed int-pair source | `Columnar` | `Scan` |
| Long-pair source, including an empty source | `Columnar` | `Scan` |
| Long-pair `keys`, `values`, `mapValues`, row `filter`, `filterKeys`, and `filterValues`. A `(Long, Long)` map is `Project`. One key or value filter above that project, on a scan or a long-pair filter stack, lowers. A second slot, a whole-row filter, and a second map stay on the row path. One project on a scan or a long-pair filter stack lowers under `sortByLongKey` as `SortByLongKey(Project(...))`. One key or value filter immediately above that project lowers under the sort as `SortByLongKey(FilterKey(Project(...)))` or the value twin. The slot indexes the projected batches. `mapValues`, a second map, a second slot, a whole-row filter above that project, and `MapKey` stay on the row path | `Columnar` | `Key(Scan)`, `Value(Scan)`, `MapValue(Scan)`, `FilterRow(Scan)`, `FilterKey(Scan)`, `FilterValue(Scan)`, `Project(Scan)`, `FilterKey(Project(Scan))`, `FilterValue(Project(Scan))` |
| Pair `keys`, `values`, int `mapValues`, mapped key/value columns, filtered int `mapValues` | `Columnar` | `Key(Scan)`, `Value(Scan)`, `MapValue(Scan)`, `Project(Key(Scan))`, `Project(Value(Scan))`, `FilterValue(MapValue(Scan))` |
| String-pair source and `keys`, `values`, int `mapValues`, row `filter`, `filterKeys`, and `filterValues`. A null key is a value and `""` is distinct. A null int stays absent. A `(String, Int) => (String, Int)` map is `Project` and stays `StringPair`. One key or value filter above that project, on a scan or a string-pair filter stack, lowers. A second slot, a whole-row filter, and a second map stay on the row path. One project on a scan or a string-pair filter stack lowers under `sortByStringKey` as `SortByStringKey(Project(...))`. One key or value filter immediately above that project lowers under the sort as `SortByStringKey(FilterKey(Project(...)))` or the value twin. `mapValues`, a second map, a second slot, and a whole-row filter above that project stay on the row path | `StringPair`; `Utf8Dict` for `keys`, `Columnar` for `values` | `Scan`, `Key(Scan)`, `Value(Scan)`, `MapValue(Scan)`, `FilterRow(Scan)`, `FilterKey(Scan)`, `FilterValue(Scan)`, `Project(Scan)`, `FilterKey(Project(Scan))`, `FilterValue(Project(Scan))` |
| Int `reduceByKey`, after a value filter or int `mapValues`, and nested reduction | `Columnar` | `HashAggregate(Exchange(Scan))`, `HashAggregate(Exchange(FilterValue(Scan)))`, `HashAggregate(Exchange(MapValue(Scan)))`, `HashAggregate(Exchange(HashAggregate(Exchange(Scan))))` |
| Long `reduceByKey`. One `(Long, Long)` project is reduced from that project's input without a pair batch. One key or value filter above that project applies the slot and still does not publish. A null projected key is dropped and the key predicate is not called. A null projected value is a null group until another value arrives, and a later combine unboxes that null to `0`. A second slot, a whole-row filter, and a second map stay on the row path | `Columnar` | `LongHashAggregate(Exchange(Scan))`, `LongHashAggregate(Exchange(Project(Scan)))`, `LongHashAggregate(Exchange(FilterKey(Project(Scan))))`, `LongHashAggregate(Exchange(FilterValue(Project(Scan))))` |
| String `reduceByKey`. A null key is dropped and `""` is kept. The exchange hashes each dictionary string once. One key or value filter above one string-pair project walks each source morsel, calls the adapter, applies the slot, and inserts a present projected string key and int value. The pair batch is not published, and `StringHashReduce.byKey` is not called. A null input key is passed in. A null projected key is dropped and the key predicate is not called. `""` is present. `"é"` and `"e\u0301"` stay distinct. A null projected value is a `ColumnarFallback`. A second slot, a whole-row filter, a second map, and a bare project stay on the published path | `StringPair` | `StringHashAggregate(Exchange(Scan))`, `StringHashAggregate(Exchange(FilterKey(Project(Scan))))`, `StringHashAggregate(Exchange(FilterValue(Project(Scan))))` |
| Int `groupByKey`. The exchange drops a null key and keeps every value. Value order inside a key is input order. Key order inside a partition is first-seen. One batch is published per shuffle partition, including an empty bucket. `count` is the number of groups. There is no partial combine. Spill off keeps the in-memory groups and writes nothing. Spill on slices one over-budget post-exchange bucket in input order. A morsel whose group table does not fit throws `ClosedKernelRefusal`. The appended groups are not bounded by the budget. Int `keys` is the next row. `values` and `take` stay on the row path. A map directly above the group decodes once through `decodeFor` and runs the function on `(K, Iterable[V])`. The function is not inspected. Layout stays the grouped layout | `GroupedInt` | `GroupByKey(Exchange(Scan))`, `GroupedDecode(GroupByKey(Exchange(Scan)))` |
| Int `keys` of `groupByKey`. Distinct keys per shuffle partition in the row path's `groupMap` order, not sorted and not the group's first-seen order. The physical node reuses `CountByKey` as the typed witness and projects the key. The kernel scans that raw exchange and does not build value lists. A null key is dropped. A null value still yields its key | `Columnar` | `Key(CountByKey(Exchange(Scan)))` |
| Long `keys` of `groupByKey`. Same witness and shape as int `keys`, kind `Longs`. Distinct keys per shuffle partition follow `groupMap` on `Long`, not insertion order and not a sort. The kernel scans the long exchange and does not build value lists. A null key is dropped. A null value still yields its key. `1L` and `1L << 32` stay distinct | `Columnar` | `Key(CountByKey(Exchange(Scan)))` |
| String `keys` of `groupByKey`. Same witness and shape as int `keys`, kind `Strings`. Distinct keys per shuffle partition follow `groupMap` on `String`. The kernel scans the string exchange and does not build value lists. A null key is dropped. A null value still yields its key. `""` is kept. `"é"` and `"e\u0301"` stay distinct | `Utf8Dict` | `Key(CountByKey(Exchange(Scan)))` |
| String `groupByKey`. The exchange drops a null key and keeps `""`. `"é"` and `"e\u0301"` stay distinct. Value order inside a key is input order. Key order inside a partition is first-seen. One batch is published per shuffle partition, including an empty bucket. `count` is the number of groups. There is no partial combine and no sort. Spill off keeps the in-memory groups and writes nothing. Spill on slices one over-budget post-exchange bucket in input order. The estimate charges dictionary bytes, including an entry no row uses. A morsel whose group table does not fit throws `ClosedKernelRefusal`. The appended groups are not bounded by the budget. `values` and `take` stay on the row path. `keys` lowers as `Key(CountByKey(Exchange(Scan)))`. A map directly above the group decodes once through `decodeFor` and runs the function on `(K, Iterable[V])`. The function is not inspected. Layout stays the grouped layout | `GroupedString` | `GroupByKey(Exchange(Scan))`, `GroupedDecode(GroupByKey(Exchange(Scan)))` |
| Long `groupByKey` on `(Long, Long)`. The exchange drops a null key and keeps every value. A null value is refused, including beside a null key. Value order inside a key is input order. Key order inside a partition is first-seen. The stored key is the full `Long`. One batch is published per shuffle partition, including an empty bucket. `count` is the number of groups. There is no partial combine. Spill off keeps the in-memory groups and writes nothing. Spill on slices one over-budget post-exchange bucket in input order. The estimate charges 8-byte keys. A morsel whose group table does not fit throws `ClosedKernelRefusal`. The appended groups are not bounded by the budget. `values` and `take` stay on the row path. `keys` lowers as `Key(CountByKey(Exchange(Scan)))`. A map directly above the group decodes once through `decodeFor` and runs the function on `(K, Iterable[V])`. The function is not inspected. Layout stays the grouped layout | `GroupedLong` | `GroupByKey(Exchange(Scan))`, `GroupedDecode(GroupByKey(Exchange(Scan)))` |
| Int `countByKey` on `(Int, V)`. The exchange drops a null key. The value column is never read, so a null value still counts. The stored count is an `Int` and wraps on overflow, like `reduceByKey`. Output layout is `Pairs`. An int-pair filter stack partial-counts a survivor index, including one row, key, or value filter. A map, a scan, and a non-pair child count dense batches. With spill off, an input-row estimate over `spillBudgetBytes` throws `ClosedKernelRefusal` before any table and the action fails. With spill on, an over-budget post-exchange bucket spills. A count table that still does not fit throws `ClosedKernelRefusal`. The running partial is `O(distinct keys)` | `Pairs` | `CountByKey(Exchange(Scan))` |
| Long `countByKey` on `(Long, Long)`. The exchange drops a null key. The value column is never read, so a null value still counts. The stored count is an `Int` and wraps on overflow. Output kind is `LongCounts` and the schema is `[Int64, Int32]`. A long-pair filter stack partial-counts a survivor index. The estimate charges 8-byte keys. With spill off, an input-row estimate over `spillBudgetBytes` throws `ClosedKernelRefusal` before any table and the action fails. With spill on, an over-budget post-exchange bucket spills. A count table that still does not fit throws `ClosedKernelRefusal`. The running partial is `O(distinct keys)` | `Columnar` | `CountByKey(Exchange(Scan))` |
| String `countByKey` on `(String, Int)`. The exchange drops a null key and keeps `""`. A dictionary code of `0` is not a null. The value column is never read, so a null int still counts. The stored count is an `Int` and wraps on overflow. Output kind is `StringPairs` and the layout is `StringPair`. A string-pair filter stack partial-counts a survivor index. A `(String, Int) => (String, Int)` map is `CountByKey(Exchange(Project(Scan)))`. The count walks that project's input, calls the adapter, and inserts each present projected key. Each partial owns its dictionary. The pair batch is not published, and `StringHashCount.byKey` is not called. One key or value filter above that project walks each source morsel, calls the adapter, applies the slot, and inserts each present projected key. A null input key is passed in. A null projected key is dropped and the key predicate is not called. A null int still counts when the slot keeps the key. The pair batch is not published, and `StringHashCount.byKey` is not called. A second map still publishes both columns, and the count hashes those batches. A second slot stays on the row path. The estimate charges dictionary bytes. With spill off, an input-row estimate over `spillBudgetBytes` throws `ClosedKernelRefusal` before any table and the action fails. With spill on, one over-budget post-exchange bucket spills. A count table that still does not fit throws `ClosedKernelRefusal`. The running partial is `O(distinct keys)` | `StringPair` | `CountByKey(Exchange(Scan))`, `CountByKey(Exchange(Project(Scan)))`, `CountByKey(Exchange(FilterKey(Project(Scan))))`, `CountByKey(Exchange(FilterValue(Project(Scan))))` |
| String `distinct`. One copy of each string, including one null and one empty string. Equal strings share a hash bucket. Order is unspecified | `Utf8Dict` | `Dedupe(Exchange(Scan))` |
| Automatic or explicit shuffle-hash int join | `Columnar` | `HashJoin(Exchange(Scan), Exchange(Scan))` |
| Automatic or explicit shuffle-hash long join. Both sides are exchanged on `Long.hashCode`. A null key is dropped. A null value stays columnar. A build bucket over `spillBudgetBytes`, when `spillEnabled` is on, is sub-partitioned by the quotient of `Long.hashCode` and the parent width. Each non-empty build piece is one spill file. One piece is joined at a time. A piece still over the budget throws. At or under the budget, and whenever spill is off, the bucket stays in memory and writes nothing. A long outer join is a separate shape, covered below | `Columnar` | `LongHashJoin(Exchange(Scan), Exchange(Scan))` |
| Explicit sort-merge long join. Both sides are hash-partitioned on `Long.hashCode`, sorted inside each partition, and merged. A null key is dropped before the sort. A null value stays columnar. Equal keys keep input order. The merge emits `(key, left, right)` for equal keys, in match multiplicity order. The join runs in memory. With spill on, a partition whose present-key estimate is above `spillBudgetBytes` throws and writes nothing. At or under the budget, and whenever spill is off, the partition stays in memory | `Columnar` | `LongSortMergeJoin(Exchange(Scan), Exchange(Scan))` |
| Explicit broadcast long join. The planner builds the right input and probes the left in place. Neither side is exchanged. A null key is dropped. A null value stays columnar. Output is `(key, left, right)`. An over-budget build throws and writes nothing. Order is unspecified | `Columnar` | `LongBroadcastJoin(Scan, Scan)` |
| Automatic or explicit shuffle-hash string join. Both sides are exchanged on `String.hashCode`. A null key is dropped. `""` matches `""`. A null value stays columnar. The two sides keep independent dictionaries and match by string equality. `"é"` and `"e\u0301"` do not match. A key or value filter on either side, including a stack of one, scatters the survivor index and does not compact. A build bucket over `spillBudgetBytes` spills when `spillEnabled` is on. The estimate includes the dictionary. At or under the budget, and when spill is off, the bucket stays in memory. A string outer join lowers for an absent hint, shuffle-hash, broadcast, or sort-merge. Hash and broadcast outer do not spill. Sort-merge outer runs in memory and throws instead of spilling. Output columns are `(key, left, right)` and the key is the probe row | `StringTriple` | `StringHashJoin(Exchange(Scan), Exchange(Scan))` |
| Explicit sort-merge string join. Both sides are hash-partitioned on `String.hashCode`, sorted inside each partition, and merged. A null key is dropped before the sort. A null value stays columnar. `""` matches `""`. Equal keys keep input order. Comparison is `String.compareTo` on the dictionary-decoded key. `"é"` and `"e\u0301"` do not match. The merge emits `(key, left, right)` for equal keys, in match multiplicity order. The join runs in memory. With spill on, a partition whose present-key estimate, including the dictionary, is above `spillBudgetBytes` throws and writes nothing. At or under the budget, and whenever spill is off, the partition stays in memory | `StringTriple` | `StringSortMergeJoin(Exchange(Scan), Exchange(Scan))` |
| Explicit broadcast string join. The planner builds the right input and probes the left in place. Neither side is exchanged. A null key is dropped. A null value stays columnar. `""` matches `""`. `"é"` and `"e\u0301"` do not match. Output is `(key, left, right)`. An over-budget build throws and writes nothing. Order is unspecified | `StringTriple` | `StringBroadcastJoin(Scan, Scan)` |
| Explicit sort-merge int join. Both sides are hash-partitioned, sorted inside each partition, and merged. Null keys are dropped before the sort | `Columnar` | `SortMergeJoin(Exchange(Scan), Exchange(Scan))` |
| Explicit sort-merge left outer int join. Both sides are hash-partitioned. The left exchange carries a null key to partition 0. The right exchange drops a null key. A null key does not match. A preserved null key publishes a clear key bit. Absence is the right value's absence bit. A null value is a clear validity bit and stays columnar. A stored `0` stays a present zero. The inputs are not swapped | `Columnar` | `SortMergeLeftOuter(Exchange(Scan), Exchange(Scan))` |
| Explicit sort-merge right outer int join. The right exchange carries a null key. The left exchange drops one. The left-outer walk runs on swapped inputs, then the value columns are swapped back to `(key, left, right)`. Absence is the left value's absence bit. A null value is a clear validity bit and stays columnar | `Columnar` | `SortMergeRightOuter(Exchange(Scan), Exchange(Scan))` |
| Explicit sort-merge full outer int join. Both exchanges carry a null key to partition 0. A group on only one side is emitted. An empty side emits every row of the other side. Either value's absence bit is a missing partner. A null value is a clear validity bit and stays columnar | `Columnar` | `SortMergeFullOuter(Exchange(Scan), Exchange(Scan))` |
| Explicit broadcast int join. The planner builds the right input. A later pass may build the left. Neither side is exchanged. Order is unspecified | `Columnar` | `BroadcastJoin(Scan, Scan)` |
| Broadcast left outer int join. The planner builds the right input. The left input is the probe side, and the op records no left build. Absence is a probe-side row with no partner: the right value's absence bit is set. A null value is a clear validity bit and stays columnar | `Columnar` | `BroadcastLeftOuter(Scan, Scan)` |
| Shuffle-hash left outer int join, including an absent hint. The left input is the probe side. Its exchange carries a null key to partition 0. The right exchange drops a null key. Each partition builds one table under the broadcast budget. A null value stays a clear validity bit. A missing partner is the right value's absence bit | `Columnar` | `HashLeftOuter(Exchange(Scan), Exchange(Scan))` |
| Broadcast right outer int join. The planner builds the left input and probes the right. The left-outer kernel runs, then the value columns are swapped back to `(key, left, right)`. Absence is the left value's absence bit. A null value stays a clear validity bit | `Columnar` | `BroadcastRightOuter(Scan, Scan)` |
| Shuffle-hash right outer int join, including an absent hint. The right input is the probe side. Its exchange carries a null key to partition 0. The left exchange drops a null key. Each partition builds the left bucket, probes, and swaps the value columns. A null value stays a clear validity bit. A missing partner is the left value's absence bit | `Columnar` | `HashRightOuter(Exchange(Scan), Exchange(Scan))` |
| Broadcast full outer int join. The right input is built. The left input is probed in place. Each probe thread keeps its own matched-row bitmap, and the bitmaps are OR'd after the probes join. A clear matched bit emits that build row with the left value absent. Null build keys are carried outside the table and emitted once. An empty probe still emits every build row. A null value is a clear validity bit and stays columnar. The bitmaps are not part of `broadcastBuildBudgetBytes` | `Columnar` | `BroadcastFullOuter(Scan, Scan)` |
| Shuffle-hash full outer int join, including an absent hint. Both exchanges carry a null key to partition 0. Each partition keeps one bitmap and emits its own unmatched build rows. There is no cross-partition OR. A null value is a clear validity bit and stays columnar. A missing partner is that value's absence bit | `Columnar` | `HashFullOuter(Exchange(Scan), Exchange(Scan))` |
| Join after an int aggregate | `Columnar` | `HashJoin(Exchange(HashAggregate(Exchange(Scan))), Exchange(Scan))` |
| Int join key/left-value/right-value filters | `Columnar` | `FilterTripleKey(HashJoin(Exchange(Scan), Exchange(Scan)))`, `FilterTripleLeftValue(HashJoin(Exchange(Scan), Exchange(Scan)))`, `FilterTripleRightValue(HashJoin(Exchange(Scan), Exchange(Scan)))` |
| Int join whole-row filter and same-type map | `Columnar` | `FilterTripleRow(HashJoin(Exchange(Scan), Exchange(Scan)))`, `Project(HashJoin(Exchange(Scan), Exchange(Scan)))` |

`sum` and `count` of an int column fold a trailing filter/map chain into the action when the
chain starts at an int scan or at `keys` or `values`, including `mapValues(...).values`. A long
column folds the same way from a long scan, and the long sum wraps. A
five-step int or long chain still lowers to a chunk such as `Project(Pipeline4(Scan))`. The action reads
that base once and applies every step, so the pipeline column and the trailing projection are not
written. `lower` splits a longer run into chunks of at most four steps, then another `Project`,
`Filter`, or `Pipeline` on that chunk. The fold walks those chunks. Examples are
`Project(Pipeline4(Scan))`, `Filter(Pipeline4(Scan))`, `Pipeline2(Pipeline4(Scan))`, and
`Pipeline3(Pipeline4(Scan))`, and the same nesting over `Key` or `Value`. `count` uses the fold
from two steps up, so a short chain that ends in a filter does not
write its column. `collect` still writes the column. A type-changing trailing map is refused and
runs on the row path. Double and string chains still write the pipeline column. A string scan
followed only by dictionary literal filters is the count exception: that action reads the code
mask and does not write the filtered column. A map, or a filter that is not a literal list, still
writes its column, and count then reads the finished batch lengths.

`take` uses these same physical shapes for partition-preserving plans; it scans in partition order
and decodes only the requested prefix. The contract checks an int `Pipeline2(Scan)` and pair
`FilterValue(Scan)` with `tryTake`. A boolean filter chain uses the same prefix decode.
How `sortByIntKey`, `sortByLongKey`, and `sortByStringKey` handle `take` is stated once, under bounded `take`.

### Boolean support

Boolean columns support filter, count, and take. A filter chain is one `Filter` node per step, in
source order, for any number of filters. Boolean has no arithmetic and no `sum`. A Boolean map is
refused, including `Boolean => Boolean` and a map after a filter. `Function1` has no
`apply$mcZZ$sp`, so `Boolean => Boolean` cannot be distinguished from `Boolean => Int` by declared
signature. Refusing is the honest contract. The planner does not call the function. `partitioning`
is `None`. The row path runs a map on the source once per element, and a map after a filter once
per element the filter keeps.

| Operation | Columnar |
|---|---|
| filter, including a chain | accepted |
| count | accepted, from batch lengths |
| take | accepted, prefix decode |
| map | refused |
| sum | not in the API |

### Type and operation matrix

`TestTypeCoverage` builds one `DistCollection` per cell and compares it with the row path
(`columnarExecution = false`). The cell set is the product of the types and operations. For an
accepted cell, `partitioning`, `tryRun`, `tryCount`, and `tryTake` are defined and match that row
result. `trySumInt`, `trySumLong`, and `trySumDouble` are defined only for an accepted `Int`,
`Long`, or `Double` result, and only the matching sum is defined. A refused map keeps every gate
`None`; `collect` still returns the row result. Boolean and string sources are accepted, and every
sum gate on them is `None`. There is no Boolean or string `sum` in the API. `Sum` in this table is
the source plan, not a separate logical node, so those cells repeat `Source`. `Count` and `Take`
follow a filter. `MapCount` and `MapTake` follow a same-type map and use that map's gates.

Int, Long, Double, and String same-type maps are accepted. A Boolean same-type map is refused, and
so are Boolean `MapCount` and `MapTake`. `Function1` has no `apply$mcZZ$sp`, so `Boolean =>
Boolean` cannot be distinguished from `Boolean => Int` by declared signature. Refusing is the
honest contract.

The long rows are `1, 2, 3, 4` and sum to 10, so the matrix cannot show overflow. Wrapping is
covered by `TestLongColumnar` (`wrap Long.MaxValue + 1 and sum an empty collection to 0`).
`TestTypeCoverage` asserts the same two-element sum outside the matrix: both paths return
`Long.MinValue`.

| Type | Source | Filter | Map, same type | Map, other type | Count | MapCount | Sum | Take | MapTake |
|---|---|---|---|---|---|---|---|---|---|
| Int | yes | yes | yes | no (`Int => Long`) | yes | yes | yes, as `Long` | yes | yes |
| Long | yes | yes | yes | no (`Long => Int`) | yes | yes | yes, wrapping | yes | yes |
| Double | yes | yes | yes | no (`Double => Int`) | yes | yes | yes | yes | yes |
| Boolean | yes | yes | no | no | yes | no | no | yes | no |
| String | yes | yes | yes | no (`String => Int`) | yes | yes | no | yes | yes |

`DistCollection.ofStrings` stores a `StringArrays` copy of each range and records
`SourceDescriptor.Strings`. An empty array is therefore columnar. `DistCollection.apply` on an
`Iterable[String]` keeps `SourceDescriptor.Unknown`: a non-empty iterable is classified from its
first string, and an empty iterable has no witness and stays on the row path.

`groupedSum` is columnar for an `(Int, Int)` source. A `(Long, Long)` scan, `reduceByKey` on
that scan, an inner shuffle-hash join of that scan, and `sortByLongKey` of that scan are columnar.
One long-pair project on that scan or a filter stack is `SortByLongKey(Project(...))` and `RankSplitLong` sorts the projected batches.
`groupedSum` of a long pair stays on the row path. An explicit long inner broadcast lowers to
`LongBroadcastJoin(Scan, Scan)`. An explicit long inner sort-merge lowers to `LongSortMergeJoin(Exchange(Scan), Exchange(Scan))`. It runs in memory and throws, writing nothing, when spill is on and the present-key estimate is over the budget. Long outer joins lower. A long sort spills over the budget the same way an int sort does.
String `reduceByKey` is columnar: `StringHashAggregate(Exchange(Scan))` drops a null key, keeps
`""`, and hashes each dictionary string once. One key or value filter above one string-pair project is `StringHashAggregate(Exchange(FilterKey(Project(Scan))))` or the value twin. That reduce walks the project's input, applies the slot, and does not publish the pair batch. A null projected key is dropped. A null projected value declines. A bare project still publishes. Int `groupByKey` is columnar:
`GroupByKey(Exchange(Scan))`, layout `GroupedInt`, and `count` is the number of groups. Int, long, and string `keys` of that group are `Key(CountByKey(Exchange(Scan)))`. Int and long use layout `Columnar`; string uses layout `Utf8Dict`. Distinct keys follow the row path's `groupMap` order on that key type. Value lists are not built. A null key is dropped. A null value still yields its key. `""` is kept. `"é"` and `"e\u0301"` stay distinct. String
`groupByKey` is columnar the same way, layout `GroupedString`. Long `groupByKey` is columnar the same way, layout `GroupedLong`. A map directly above those three groups lowers to `GroupedDecode(GroupByKey(Exchange(Scan)))`. The group runs once, `decodeFor` yields `(K, Iterable[V])`, and the function runs on those rows. The function is not inspected. `values` and `take` stay on the row path. With spill off, `groupByKey` stays in memory and writes nothing. With spill on, one over-budget post-exchange bucket is sliced in input order. A morsel whose group table does not fit throws `ClosedKernelRefusal`. The appended groups are not bounded by the budget. Int `countByKey` is columnar as `CountByKey(Exchange(Scan))`, layout `Pairs`: it counts rows per key and never reads the value column, so a null value counts and a null key is dropped. Long `countByKey` is columnar as `CountByKey(Exchange(Scan))`, layout `Columnar`, output kind `LongCounts`, schema `[Int64, Int32]`: the count is an `Int` and wraps, and the estimate charges 8-byte keys. String `countByKey` is columnar as `CountByKey(Exchange(Scan))`, layout `StringPair`, output kind `StringPairs`: a null key is dropped, `""` is kept, a code of `0` is not a null, the value column is never read so a null int counts, and the count is an `Int` and wraps. The string estimate charges dictionary bytes. With spill off, an input that does not fit throws `ClosedKernelRefusal` before a table. With spill on, one over-budget post-exchange bucket spills. The running partial is `O(distinct keys)`. Double `groupByKey` stays refused.
An inner shuffle-hash string join lowers to `StringHashJoin(Exchange(Scan), Exchange(Scan))`.
An explicit string inner broadcast lowers to `StringBroadcastJoin(Scan, Scan)`.
An explicit string inner sort-merge lowers to `StringSortMergeJoin(Exchange(Scan), Exchange(Scan))`. It runs in memory and throws, writing nothing, when spill is on and the present-key estimate, including the dictionary, is over the budget.
`sortByStringKey` of a string-pair scan is columnar. One string-pair project on that scan or a filter stack is `SortByStringKey(Project(...))` and sorts the projected batches. Over the budget, with spill on, it spills the
same way an int sort does. A null key orders as `""` and stays null.
The remaining exclusions are listed with the contract fixtures below.
`min` and `max` are not in the API. Nullable long and boolean sources have no
descriptor.

Fused `groupedSum` is action-level. It is not a `Plan` node and not a `PhysicalOp`.
`PhysicalPlanner.groupedSumPeel` is the structural peel label of the pair steps that scan walks.
It is not an action shape. A typed int-pair source's label is `GroupedSum(Scan)`. A preceding
row, key, or value filter, or a pair map, wraps that scan in source order with `FilterRow`,
`FilterKey`, `FilterValue`, or `MapPair`. Examples are `GroupedSum(FilterValue(Scan))`,
`GroupedSum(MapPair(Scan))`, and `GroupedSum(MapPair(FilterRow(Scan)))`.
`ColumnPipeline.sumByKey` runs the scan when the fused action can. `lower` returns `None` for
the pair map, and `partitioning` follows that refusal, so the map has no columnar layout.
`tryGroupedSum` still returns the fused sum when the map stays `(Int, Int)`. A map that changes
the pair type, such as `(Int, Int) => (Long, Int)`, is excluded: `partitioning`, `tryRun`, and
`tryGroupedSum` stay on the row path. The structural peel label is still
`GroupedSum(MapPair(Scan))`.

These excluded row-path fixture shapes report `partitioning = None`: `mapPartitions`, `repartition`,
`coalesce`, `partitionBy`, `flatMap`, `flatMapValues`, `cogroup`, `sortBy`, `groupByKey` on
double keys, `mapValues` to string or double, double-pair `keys`, `values`,
`mapValues`, `filterKeys`, and `filterValues`, double-key `reduceByKey` and `join`,
single-precision `Float` sources and maps, all-null strings, an empty int source without
a witness, and element maps that do not preserve the column type (`boolean` to `boolean`, `int`
to `long`, `string`, or a pair, `long` to `int` or `string`, and `double` to `int`).
Those 32 exclusions plus the 251 accepted fixtures are the 283 covered shapes. The contract table
above is the inventory; `TestColumnarContract` holds the three count assertions.
Long outer joins are covered
by execution tests, not contract fixtures, because the contract does not track the int refusals either.
That last group is an `Int` mapped to `Long`, to a pair, or to `String` (including a filter then
`toString`, and a type-changing map inside a three-step chain), a `Long` mapped to `Int` or
`String`, a `Double` mapped to `Int`, a `Boolean` mapped to `Boolean` or to `Int`, a boolean
filter followed by a map, and a `String` mapped through `length`, plus a pair map from
`(Int, Int)` to `(Long, Int)`. A
type-changing step refuses the whole element chain, so the plan stays on the row path and reports
no columnar layout. Primitive source factories, and `ofStrings`, carry a descriptor, which supplies
the type for empty partitions; when values are present, the planner still requires data inference
to agree with that descriptor. `ofStrings` is what makes an empty string array columnar. An empty
`Iterable[String]` passed to `DistCollection.apply` stays `Unknown` and on the row path. A map of
a pair that stays `(Int, Int)` is also excluded from `lower` and
`tryRun`. `lower` refuses it and `tryGroupedSum` succeeds. The peel label for that map is
`GroupedSum(MapPair(Scan))`, which names the walked steps and is not an action shape. No covered
fixture reports a layout when `lower` refuses the plan. `partitioning` is defined exactly when
the plan is accepted: `lower` returns a physical tree and that tree's layout is valid.

A join of int pairs lowers when its hint is absent, shuffle-hash, broadcast, or sort-merge. An inner
sort-merge of int pairs is accepted: `lower` returns a physical tree and `partitioning` reports
a layout. A left, right, or full outer sort-merge of int pairs is accepted the same way.
An inner sort-merge on a key other than int, long, or string is refused. That plan makes
`lower` return `None`, and `partitioning` reports no layout. A long outer sort-merge lowers. For int pairs, the absent hint and
shuffle-hash stay the columnar hash join above. A `(Long, Long)` inner join with an absent hint
or an explicit shuffle-hash hint lowers to `LongHashJoin(Exchange, Exchange)`. Both sides are
exchanged on `Long.hashCode`. A null key is dropped on both sides. A null value stays columnar.
Output columns are `(key, left, right)`. A build bucket over `spillBudgetBytes`, when
`spillEnabled` is on, is sub-partitioned by the quotient of `Long.hashCode` and the parent width.
Each non-empty build piece is one spill file. One piece is joined at a time. A piece still over
the budget throws. At or under the budget, and whenever spill is off, the bucket stays in memory
and writes nothing. An explicit broadcast hint lowers to `LongBroadcastJoin` with no exchange.
The right side is built and the left side is probed in place. A null key is dropped. A null value
stays columnar. An over-budget build throws and writes nothing. An explicit long inner sort-merge
lowers to `LongSortMergeJoin(Exchange, Exchange)`. Both sides are exchanged on `Long.hashCode`.
A null key is dropped. A null value stays columnar. Output columns are `(key, left, right)`.
The join runs in memory. With spill on, a partition whose present-key estimate is above
`spillBudgetBytes` throws and writes nothing. At or under the budget, and whenever spill is off,
the partition stays in memory. A long outer join lowers for an absent hint, shuffle-hash, broadcast, or sort-merge. Hash and broadcast
outer do not spill. Sort-merge outer runs in memory and throws, writing nothing, when spill is on
and the present-key estimate is over the budget. Those plans are covered by execution
tests, not contract fixtures, because the contract does not track the int refusals either.
A `(String, Int)` inner join with an absent hint or an explicit shuffle-hash hint lowers to
`StringHashJoin(Exchange, Exchange)`. Both sides are exchanged on `String.hashCode`. A null key
is dropped on both sides. `""` matches `""`. Output columns are `(key, left, right)` and the key
is taken from the probe row. The two sides keep independent dictionaries and match by string
equality. A key or value filter on either side, including a stack of one, scatters the survivor
index and does not compact. A build bucket over `spillBudgetBytes` spills when `spillEnabled` is
on. The estimate includes the dictionary. At or under the budget, and when spill is off, the
bucket stays in memory. The layout is `StringTriple`. A null value stays columnar. An explicit
string inner broadcast lowers to `StringBroadcastJoin(Scan, Scan)`: the right side is built and the
left side is probed in place, and an over-budget build throws and writes nothing. An explicit
string inner sort-merge lowers to `StringSortMergeJoin(Exchange, Exchange)`. Both sides are
exchanged on `String.hashCode`. A null key is dropped. A null value stays columnar. `""` matches
`""`. `"é"` and `"e\u0301"` do not match. Output columns are `(key, left, right)`. Comparison is
`String.compareTo` on the dictionary-decoded key. The join runs in memory. With spill on, a
partition whose present-key estimate, including the dictionary, is above `spillBudgetBytes` throws
and writes nothing. At or under the budget, and whenever spill is off, the partition stays in
memory. A string outer join lowers for an
absent hint, shuffle-hash, broadcast, or sort-merge, to the `String*Outer` ops. Hash and broadcast
outer do not spill. Sort-merge outer runs in memory and throws, writing nothing, when spill is on
and the present-key estimate is over the budget. Those plans are covered by execution tests, not
contract fixtures.
Broadcast of int pairs records both children and builds the right input.
A later cost-based pass may build the left input instead.
For a broadcast join, the other child is probed in place, so the join itself adds no exchange.
Output distribution follows that probe side. A sort-merge join is
`SortMergeJoin(Exchange, Exchange)`. Outer sort-merge is `SortMergeLeftOuter(Exchange, Exchange)`,
`SortMergeRightOuter(Exchange, Exchange)`, or `SortMergeFullOuter(Exchange, Exchange)`.
Distribution follows the key hash on both sides. A preserved side carries a null key to
partition 0. Absence is an absence bit on that value column. A null value on an int sort-merge outer join, left, right, or full, stays a clear validity bit.
When columnar execution is off, the row-path sort-merge task still groups by key.
Output columns stay `(key, left, right)`. Multiplicity, values, and null semantics match the
shuffle-hash join. Order is unspecified. The broadcast build table is estimated before it is
allocated and must fit in `broadcastBuildBudgetBytes` (64 MiB). That budget covers the table
only. An estimate above it fails the action. The inputs are already evaluated, so the failure
does not fall back to the row path. A broadcast probe subtree can still contain its own exchange,
for example an aggregate that feeds the join.

`collect`, `foreach`, `reduce`, `fold`, and `aggregate` are deliberate boxed exits: they consume
columnar results as ordinary Scala values at the action boundary. A collected `reduceByKey` also
decodes its aggregate output to boxed rows. This does not change the columnar layout reported for
the plan itself.

Bounded `take` applies to accepted partition-preserving plans: int, long, double, boolean, and string sources with
their supported element filters or maps; int-pair sources with row/key/value filters, `keys`/`values`,
and int `mapValues`; and a long-pair scan. Boolean take is filter and scan only. Long-pair take is
that scan. Take visits the accepted partitions in order and decodes only the remaining requested
prefix. A reduce, join, or other exchange/aggregate shape stays on the row path because its output
requires processing the complete upstream input before the first result is known.
`sortByIntKey`, `sortByLongKey`, and `sortByStringKey`, including a filter over the matching scan,
are not partition-preserving. Take runs the whole sort, then decodes the
requested prefix across the sorted output partitions in order. `take(0)` returns empty without
running. Long-pair decode already keeps a null key and a null value, so the long sort uses that
decoder. String-pair decode already keeps a null key.

On the row path, narrow-only plans compile to a one-stage graph and flow through the same path
as wide plans.

## Compilation: stages and fusion

`StageBuilder` walks the plan recursively:

- Narrow operations chain onto the current stage (`appendOperation`); their operations accumulate
  into a `Vector[Operation]` materialized as fused `Stage` closures — one pass per partition.
- Wide operations cut a stage boundary (`createShuffleStageUnified`), producing a `WideOp`
  (`GroupByKeyWideOp`, `SortByWideOp`, `JoinWideOp`, ...) plus `ShuffleInput` sources and
  `outputPartitioning` metadata.
- Shuffle bypass: when upstream partitioning metadata already matches the wide operation's
  requirement (`Operation.canBypassShuffle`), the operation is appended as a local no-op instead
  of creating a shuffle stage. Example: `partitionBy(4)` then `groupByKey` (default 4) is a local
  group. Bypass reads distribution, not layout: keyed ops require `Distribution.Hash` at the
  target width; `repartition` skips a shuffle for any other distribution with that width.
- `PartitioningInfo` is distribution, ordering, and layout. The row path emits `Layout.BoxedRows`;
  columnar layouts are reported by `PhysicalPlanner.partitioning`. `None` means the row path.
  Sources are `Unknown(width)`. Keyed shuffles are `Hash`. `sortBy` is `Range` plus `Sorted`;
  `map`, `flatMap`, and `mapPartitions` drop both. A repartition or coalesce shuffle is also
  `Unknown`: the writer hashes the element, which is not pair-key hash and not round-robin. A
  bypassed repartition does not move rows, so it keeps the upstream description. Hash and range
  keys are `Seq(0)`, the logical key, not a schema column.
- Narrow work after a shuffle reads the upstream stage's output in memory (`StageOutput`) — no
  extra shuffle or materialization round-trip.
- The graph is validated (existence, acyclicity, reachability, partitioning sanity,
  side-tag consistency) before execution; see `TestStageGraphValidation` for the enforced
  invariants.

## Shuffle write policy

The row path writes a stage only when a dependent is a shuffle stage. The write-shape
priority is in `docs/DAGScheduler.md` ("Shuffle writes between stages") and
`TestShuffleWriteReason`. Shuffle IDs come from the `ShuffleService`, never from stage IDs.
`reduceByKey`'s function is treated as associative and commutative.

## Type erasure policy

`Plan[A]` is invariant and stages transport `Partition[_]`, so some casts are unavoidable.
`Wart.AsInstanceOf` and `Wart.Any` are compile errors. A cast in main source is allowed only in
a file that already carries a suppression, next to a comment that says why the cast is safe.
The files below are that set. A new site needs the same suppression and comment.

- **Planner and interpreter.** `PhysicalPlanner`, `ColumnarQuery`, `Executor` with `RunNarrow`/`RunAggregate`/`RunSort`,
  `ExecutionPlanner`, `PredicatePlan`, `FunctionWitness`.
- **Stage compiler and executor.** `StageBuilder`, `StageExecutor`, `DAGScheduler`, `Task`,
  `Operation`, `DefaultExecutionService`, `JoinExecutor`.
- **Shuffle.** `ShuffleHandler`.
- **Storage.** `LocalShuffleService`, `LocalBroadcastService`.
- **Element kernels.** `RunAggregate`, `PairKernel`, `IntPairCells`.
- **String-pair walk.** `StringPairWalk`, `StringPairPlan`.
- **Codec.** `BatchCodec`, `SourceEncode`.
- **API.** `DistCollection`.

## Runtime SPIs

| SPI | Local impl | Role |
|---|---|---|
| `TaskScheduler` | `LocalTaskScheduler` (fixed thread pool) | Runs tasks in input order; applies the `ScarletConf`-derived retry policy at submission time |
| `ShuffleService` | `LocalShuffleService` (in-memory, concurrent map) | Shuffle write/read keyed by `ShuffleId` + `PartitionId` |
| `Partitioner` | `HashPartitioner` (`floorMod` — safe for negative hashes) | Key -> partition assignment |
| `BroadcastService` | `LocalBroadcastService` | Broadcast join support |

`ScarletRuntime` wires these into `RuntimeComponents`, a global holder. Tests swap that global
with `set`. `get` still prefers a thread-local override that nothing currently installs.

## Failure handling

Tasks retry transient failures only (see `RetryPolicy`) per `ScarletConf`
(`maxTaskRetries`, exponential backoff) inside `TaskExecutionWrapper`;
permanent failure propagates to the caller. Lineage-based recovery was
removed: it could not safely reconstruct arbitrary user functions. Retry is honest and tested
(`TestLocalTaskSchedulerRetry`).

### Columnar fallback

`SCARLET_TRACE_LOWERING=1` sets `ScarletConf.traceLowering`. The flag is off by default. A plan
`PhysicalPlanner.lower` refuses then prints one stderr line,
`lowering refused node=<plan> kind=<kind> lowering=<object>`. The line names the plan node, the
physical kind when a lowering has one, and the lowering that returned `None`. A sort of an int
`reduceByKey` prints `lowering refused node=SortByIntKeyOp kind=Pairs lowering=SortLowering`. A
plan that lowers prints nothing. With the flag off, `lower` reads the boolean once and does not
build the line. `CROSS_TRACE_LOWERING=1` prints that same line once from `CrossEngineBench`,
before the timed samples, when the query stays on the row path. The timed section leaves the flag
off.

`ColumnarFallback` is a deliberate decline: the planner or interpreter chose not to run a
kernel, and the row path runs instead. A `ClassCastException` from a filter, or from a string
map that declares `String` and returns another value, is not a fallback and propagates; that
function may already have run. A user `IllegalArgumentException` from `require()` or a throw
in a lambda also propagates. An `IllegalStateException` from a physical/logical mismatch or a
broadcast build table above `broadcastBuildBudgetBytes` is not a fallback, and neither is the
`IllegalArgumentException` from a partition-selector `require`. A null value on an int
shuffle-hash, broadcast, or sort-merge outer join, on the left, the right, or the full side,
stays columnar. A null value on a long or string outer join is a `ColumnarFallback`. A null
value on a long inner hash join stays columnar. A clear validity bit is a null value, not an
absence bit. A selected null and a null on the dense side of a mixed int hash join stay
columnar. A null on a dropped row stays columnar. The absence bit is only a missing partner. A
null value on a string inner hash join stays columnar. String `reduceByKey` and string
`groupByKey` with a live null value are that fallback. A value projection that kept a null int
is that fallback too. A string-pair filter keeps the null int. With spill off, an over-budget
int `countByKey` throws `ClosedKernelRefusal` and the action fails. With spill on, an
over-budget post-exchange bucket spills, and a count table that still does not fit throws
`ClosedKernelRefusal`. With spill off, an over-budget long `countByKey` throws
`ClosedKernelRefusal` before a table and the action fails. The estimate charges 8-byte keys.
With spill on, an over-budget post-exchange bucket spills, and a count table that still does
not fit throws `ClosedKernelRefusal`. With spill off, an over-budget string `countByKey`
throws `ClosedKernelRefusal` before a table and the action fails. The string estimate charges
dictionary bytes. With spill on, one over-budget post-exchange bucket spills, and a count
table that still does not fit throws `ClosedKernelRefusal`. The running partial is
`O(distinct keys)`. That exception does not extend `ClassCastException`, so a refusal does not
rerun on rows.

## Ordering guarantees

- `collect`/`take`/`count` preserve partition order and within-partition order.
- `sortBy` produces a globally ordered result: sampling-based range partitioning, a local sort
  per range partition, and concatenation in partition order. There is no driver-side merge.
- `union` concatenates left then right.
- `groupBy`-family outputs group by key equality; record order inside groups follows input order.
- `groupByKey`/`countByKey`/`reduceByKey`/`cogroup`/`sortBy` keep one output partition per shuffle partition
  and run as one task per partition, matching joins, `repartition`, `coalesce`, and `partitionBy`.
  A given key of a keyed aggregation lives in exactly one output partition.

## Testing notes

- `scarlet-tests` runs in two forked JVMs. Suites inside one JVM stay sequential
  (`Test / testForkedParallel := false`): `ScarletConf`, `ScarletRuntime`, and `ExecutionService`
  are process-global; suites mutate them. `Test / parallelExecution` on that project only
  schedules the two JVMs. `Test / fork` stays false, so `runMain` stays in the sbt JVM.
  The two JVMs come from `testGrouping`. Other projects keep `Test / parallelExecution := false`.
- `ScarletConf` is global mutable state: tests that change it restore defaults in `afterEach`.
- Retry tests set `baseRetryDelayMs = 1L` or they take seconds.
- Logging uses the JDK `System.Logger`. Test JVMs load `modules/scarlet-tests/src/test/resources/logging.properties`, which prints WARNING and above.

## Outer joins

An outer join marks an absent side by setting that value column's absence bit. The validity bit
stays clear because no int is stored. A clear validity bit is a null value. An int shuffle-hash
outer join, an int broadcast outer join, and an int sort-merge outer join, on the left, the
right, or the full side, publish that bit. A long or string outer join declines it. Absence is never
a sentinel key or value, so a real `0` and a real null stay distinguishable from "no partner".

The rules that hold for every kind:

- **Key matching.** A null key never matches. A null key on the preserved side is still emitted,
  with the other side absent. A null key on the other side is dropped, because no row can match
  it. Inside the shuffle, the preserved side's exchange carries a null key to partition 0 so the
  row survives to the task; every other exchange keeps dropping null keys.
- **Values.** A null *value* is not absence. An int shuffle-hash, broadcast, or sort-merge outer
  join keeps a null value on the left, the right, and the full side. The row is kept. A matched
  null is emitted. An unmatched row on the preserved side is emitted with the other value absent.
  An unmatched row on the non-preserved side of a left or right outer join is dropped. Sort-merge
  left does not swap sides. A missing partner stays the absence bit. On a right outer join that
  bit is the left value's absence bit. On a left outer join it is the right value's absence bit.
  A long or string outer join stays on the row path when a value is null, because outer decode
  throws on a clear validity bit that is not an absence mark.
- **Layout.** The published batch is always `(key, left, right)`. Left outer leaves the right
  column absent, right outer leaves the left column absent, and full outer can leave either or
  both. A right outer over a left-built table swaps the two value columns back before publishing.
- **Full outer tracking.** Broadcast keeps one matched-row bitmap per probe thread and ORs them
  after the probes join; shuffle keeps one bitmap per partition and emits that partition's
  leftovers immediately. A null build key is carried outside the table and emitted once. An empty
  probe still emits every build row.
- **Hints.** Left, right, and full outer on int pairs lower for an absent, shuffle-hash, or
  broadcast hint. Left, right, and full outer sort-merge of int pairs also lower for an explicit
  sort-merge hint. The row executor always shuffle-hashes an outer join and ignores the hint.
- **Budget.** `broadcastBuildBudgetBytes` bounds the build table only. The matched-row bitmaps sit
  beside it. When the build contains a null key, the present-key rows are also copied once, and
  that copy is outside the budget as well.
- **Order.** Unspecified, as for inner joins.

## Spill

Grouped sum, an inner broadcast join's build, an int shuffle-hash build bucket, a long shuffle-hash
build bucket, a string shuffle-hash build bucket, an int sort-merge join, an int-pair `sortByIntKey`, a
long-pair `sortByLongKey`, a string-pair `sortByStringKey`, an over-budget int, long, or string
`reduceByKey` bucket, and an over-budget int, long, or string `countByKey` bucket spill when `spillEnabled` is on.
Int, long, and string sort-merge kernels exist and are measured. Only the int path spills; a long
or string sort-merge throws on a sort-merge spill and writes nothing.
`spillBudgetBytes` is the in-memory trigger. The flag defaults off. `spillMaxFiles` and
`spillMaxBytes` cap one spill store.

A reduce spills per bucket, and the running partial is `O(distinct keys)`, so the bound is one
bucket plus its partial, not the query. An int, long, or string `countByKey` spills one
post-exchange bucket at a time when `spillEnabled` is on. The running partial is `O(distinct
keys)`. Spill off throws `ClosedKernelRefusal` before a table. A count table that still does not
fit throws `ClosedKernelRefusal`. The long estimate charges 8-byte keys. The string estimate
charges dictionary bytes. `groupByKey` spills one over-budget post-exchange bucket when
`spillEnabled` is on. The bucket is sliced in input order, not rehashed. Spill off keeps the
in-memory groups and writes nothing. A morsel whose group table does not fit throws
`ClosedKernelRefusal`. The appended groups are not bounded by the budget. The long estimate
charges 8-byte keys. The string estimate charges dictionary bytes, including an entry no row uses.

At or under `spillBudgetBytes`, and whenever `spillEnabled` is off, a sort-merge partition stays
in memory. Over the budget, with spill on, an int sort-merge writes each side as sorted runs and
merges `spillFanIn` at a time. A long or string sort-merge throws and writes nothing.

An int-pair `sortByIntKey` keeps the physical op `SortByIntKey`. Over the budget, each input
partition is sorted, written as one run, and released. Runs are merged `spillFanIn` at a time,
then scattered by rank, and the result matches the in-memory rank split. One input partition is
still sorted in memory. At or under the budget, and whenever spill is off, that in-memory split
runs and writes nothing. A selection of one or more slot filters uses the same budget. Over it,
the survivor index is spilled. Dropped rows are not written.

A long-pair `sortByLongKey` keeps the physical op `SortByLongKey`. It spills the same way: one
sorted run per input partition, merged `spillFanIn` at a time, then scattered by the same rank
boundaries. A key, value, or row filter spills the survivor index instead of the dropped rows.
The long-pair codec is the one the store already writes. One input partition is still sorted in
memory. At or under the budget, and whenever spill
is off, the in-memory split runs and writes nothing.

A string-pair `sortByStringKey` keeps the physical op `SortByStringKey`. It spills the same way:
one sorted run per input partition, merged `spillFanIn` at a time, then scattered by the same rank
boundaries. A key, value, or row filter spills the survivor index instead of the dropped rows.
Each output partition has its own dictionary. The store writes that dictionary, then the codes. A
null key orders as `""` and stays null. One input
partition is still sorted in memory. At or under the budget, and whenever spill is off, the
in-memory split runs and writes nothing.

An int shuffle-hash build bucket over `spillBudgetBytes` is sub-partitioned by the quotient of
the parent width. Each non-empty build piece is one spill file. One piece is joined at a time.
A piece still over the budget throws. At or under the budget, and whenever spill is off, that
bucket stays in memory and writes nothing.

A long shuffle-hash build bucket over `spillBudgetBytes` is sub-partitioned by the quotient of
`Long.hashCode` and the parent width. Each non-empty build piece is one spill file of long pairs.
One piece is joined at a time. A piece still over the budget throws. At or under the budget, and
whenever spill is off, that bucket stays in memory and writes nothing. The probe is not spilled.
An explicit long inner broadcast builds one table under `broadcastBuildBudgetBytes` and does not spill. Over that budget it throws and writes nothing. A long inner sort-merge runs in memory and throws, writing nothing, when spill is on and the present-key estimate is over the budget. A long outer hash or
broadcast join does not spill. A long outer sort-merge runs in memory and throws, writing nothing,
when spill is on and the present-key estimate is over the budget.

A string shuffle-hash build bucket over `spillBudgetBytes` is sub-partitioned by the quotient of
`String.hashCode` and the parent width, the same second split an int bucket uses. A second
residue of that hash does not separate keys once `parts` divides the parent width. The retained-byte
estimate includes the dictionary, not only the code arrays. Each spilled morsel keeps only the
codes it uses, so a piece is not charged for another piece's strings. Each non-empty build piece
is one spill file. One piece is joined at a time, and the probe is not spilled. A piece still over the
budget throws. The two sides keep independent dictionaries and match by string equality. At or
under the budget, and whenever spill is off, that bucket stays in memory and writes nothing.
An explicit string inner broadcast builds the right side and probes the left in place under `broadcastBuildBudgetBytes`. Over that budget it throws and writes nothing. A string inner sort-merge runs in memory and throws, writing nothing, when spill is on and the present-key estimate, including the dictionary, is over the budget. A string outer hash or
broadcast join does not spill. A string outer sort-merge runs in memory and throws, writing
nothing, when spill is on and the present-key estimate is over the budget.

## Closed kernel

The closed kernel is the set of plans that must lower and run columnar on present values. Finishing
it means those plans stay columnar through null values and inputs that do not fit the in-memory
budget, and a decline of one of them is a failure. A plan outside the set is not that promise.
Some of those plans already run columnar. The rest run on the row executor.

In the set today, on present values:

- Int, long, double, and string scans, filters, same-type maps, count, and take.
- Boolean scans, filters, count, and take. A Boolean map is outside the set.
- Sum of int, long, and double.
- Int and long pair row filters, plus key and value filters and same-type mapValues for int, long,
  and string pairs. A whole-row filter on a string pair keeps a survivor index, the same as an
  int-pair row filter.
- `reduceByKey` for int, long, and string keys.
- `countByKey` for int, long, and string keys.
- Inner shuffle-hash join for int, long, and string keys.
- `sortByIntKey`, `sortByLongKey`, and `sortByStringKey`.
- Int outer, broadcast, and sort-merge joins.

Still open inside the set, and therefore not a promise of this commit:

- A stack of one or more slot filters on an int, long, or string pair keeps a survivor index. An
  int-pair row filter, a long-pair row filter, and a whole-row string filter do the same, including
  a stack of one. Single-column filters stay chained column kernels, because an int survivor index
  is the wrong selection for one column.
- Int, long, and string `countByKey` over `spillBudgetBytes`: with spill off, over budget throws
  `ClosedKernelRefusal` and the action fails; with spill on, an over-budget post-exchange bucket
  spills; a table that still does not fit throws `ClosedKernelRefusal`. The long estimate charges
  8-byte keys. The string estimate charges dictionary bytes. The running partial is `O(distinct
  keys)`.
- The long inner hash join spills an over-budget build bucket when `spillEnabled` is on. A piece
  still over the budget throws. The string inner hash join spills an over-budget build bucket when
  `spillEnabled` is on. A piece still over the budget throws.
- A null value on an int shuffle-hash, broadcast, or sort-merge outer join, left, right, or
  full, stays columnar. A null value on a long or string outer join is a `ColumnarFallback`.
  A null value on a long inner hash join stays
  columnar. A selected null and a null on the dense side of a mixed int hash join stay columnar. A
  null on a dropped row stays columnar. A null value on a string inner hash join stays columnar.
  String `reduceByKey` and string `groupByKey` with a live null value are a `ColumnarFallback`. A
  value projection that kept a null int is the same decline. A string-pair filter keeps that null
  int. An inner sort-merge keeps a null value. The absence bit is only a missing partner. A clear
  validity bit is a null value. An int shuffle-hash, broadcast, or sort-merge outer join, on the
  left, the right, or the full side, publishes it. A long or string outer join does not: outer
  decode throws on a clear validity bit that is not an absence mark.
- An int, long, or string sort of one or more filters, including a row filter, sorts the survivor
  index. Over the budget, with spill on, that index is spilled. Dropped rows are not written.
- `groupByKey`, `distinct`, and `union` already have a columnar path and are not part of the closed
  kernel. `flatMap`, `mapPartitions`, cogroup, untyped `sortBy`, single-precision `Float`,
  double-key wide operators, and type-changing maps stay on the row executor.

`TestClosedKernel` pins the present-value happy path that already lowers and runs: element filters
with count or sum, an int-pair key and value filter, `reduceByKey`, int, long, and string `countByKey`, inner
shuffle-hash joins, and the typed key sorts. It does not cover the open items.

## Known limitations (deferred work)

Roadmap and sequencing are tracked externally; the headline items:

- No cross-branch dedup: reusing a `DistCollection` in two places recomputes it; at most one
  shuffle write per stage.
- Fusion has no cost model or general predicate pushdown. `collect` decodes every output row into a
  `Seq`.
- The sort-merge operator still materialises its inputs and its result.
- The int, long, and string shuffle-hash build buckets spill. A piece still over the budget throws rather than joining in memory.
- Int, long, and string `countByKey` spill an over-budget post-exchange bucket when `spillEnabled`
  is on. Spill off throws `ClosedKernelRefusal` before a table and the action fails instead of
  rerunning on rows. A count table that still does not fit throws `ClosedKernelRefusal`. The
  running partial is `O(distinct keys)`. The long estimate charges 8-byte keys. The string
  estimate charges dictionary bytes. `groupByKey` spills one over-budget post-exchange bucket
  when `spillEnabled` is on, sliced in input order. Spill off keeps the in-memory groups and
  writes nothing. A morsel whose group table does not fit throws `ClosedKernelRefusal`. The
  appended groups are not bounded by the budget.
- Int, long, and string `reduceByKey` buckets spill, but the running partial is `O(distinct keys)`,
  so the bound is one bucket plus its partial, not the query. A reduce with more distinct keys than
  fit stays resident no matter how much of the input spills.
