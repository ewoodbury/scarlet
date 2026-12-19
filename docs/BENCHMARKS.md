# Benchmarks

The measurement sections below are session records: each is pinned to the commit, machine, and
instrument named in it. `QueryBench`, the instrument many of them name, was a one-time bench
main and was removed in #699. The current bench and study mains are `OuterJoinBench`,
`SpillBench`, `CrossEngineBench`, `EngineParityBench`, `ClickBenchSlice`, `TpchSlice`, and
`PlanParityScale` in `scarlet-tests`, and `PerfCheck` in the `scarlet-bench` subproject
(`scarlet-bench/Test/runMain …`). CI compiles `scarlet-bench` only from the bench and perf
workflows. `make test` does not run any bench, and no bench asserts on timing. A premise a command already
killed is in `docs/NEGATIVE-RESULTS.md`: 1e7 sort `alloc_mb=702.096` at
`SORT_ROWS=10000000 SORT_WARMUP=80 SORT_ROUNDS=30 SORT_THREADS=4`, and 1e7 `countByKey`
`steady_ms=12.236` at `CROSS_ROWS=10000000 CROSS_WARMUP=80 CROSS_ROUNDS=30`. The foundation
arc's record of why composed plans missed the kernels this bench times is
`docs/FOUNDATION.md`.

## Run

The instrument the sections below were run with no longer exists; the current mains run the
same way:

```shell
sbt "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.OuterJoinBench"
```

The removed `QueryBench` printed run notes, a markdown table, and a short note on where the
columnar p50 is slower than the row p50 on stderr, and one JSON object per line on stdout:

```text
{"schema":"query-bench-1","query":"int-narrow","layout":"columnar","threads":1,"rows":1000000,"batch":8192,"rounds":40,"p50_ms":0.000,"p95_ms":0.000,"max_ms":0.000,"alloc_mb":0.000,"checksum":0}
```

`layout` is `columnar` or `row`. `alloc_mb` is `null` when the thread bean is unavailable.
Progress is on stderr. sbt may still prefix lines; the objects themselves have no label.

## Method

Every query uses two source partitions and `columnarBatchSize` 8192. Element queries use 1e6
rows. Grouped queries use 1e7 rows.

Five warmup rounds are discarded. Forty rounds are measured. Forty keeps an even leader split
and leaves two samples strictly above p95. Percentiles are nearest-rank: the 1-based rank is
`ceil(p / 100 * n)`, with no interpolation. For 40 samples, p50 is rank 20, p95 is rank 38, and
max is rank 40. p95 is not a stable tail. The table reports p50, p95, and max.

`runMain` executes in the sbt JVM. `Test / fork` is left false, so absolute times carry sbt and
JIT noise. Comparisons within one run are the signal.

A local loop computes each scalar checksum before timing. One row-path execution must match that
loop before any sample is kept. After each timed action the result is compared again. The
comparison sits outside the timer. A mismatch fails the run.

Each sample installs a `CountingSink` outside the timer. A columnar sample must publish at least
one column batch. A row sample must publish none. That check is per width and per layout. A
mismatch fails the run, and no table is printed.

Grouped queries also record a per-group checksum: the sum of `(key * 31) xor groupSum` over the
1024 groups, folded in key order. The grand total is invariant if keys and values are reassigned,
so it is not this checksum. The row oracle folds the pairs that path reads. The columnar check
folds the groups `sumByKey` returns. The two checksums must match, and `grouped-shuffled` must
not match `grouped-repeat`, because the shuffle reassigns keys while the grand total stays the
same. Those checks run at every width, before warmup and again after the measured rounds, outside
the timer.

`alloc_mb` is an estimate. It is the nearest-rank p50 of five process-wide samples, taken after
the timed rounds, at both widths. A probe sums `ThreadMXBean.getThreadAllocatedBytes` across live
threads while the action runs and excludes its own thread. The unit is decimal megabytes
(`bytes / 1e6`). A worker that starts and exits between reads is missing. Unrelated JVM threads
are included. Row and columnar use the same method, so the column is comparable inside this run.

Widths 1 and 4 share one JVM. Width order and layout order flip on different bits of the round,
and each leads on 20 of the 40 measured rounds. Measure round 0 uses the order of warmup round 1,
so the two phases do not restart on the same order. One `LocalTaskScheduler` per width is created
for the run and shut down at the end. This is not a fresh-JVM isolation.

## Queries

| Query | Plan | What it measures |
| --- | --- | --- |
| `int-narrow` | `Pipeline2(Scan)` | `ofInts.filter(_ > 0).map(_ * 2).sum` |
| `int-chain` | `Pipeline4(Scan)` | four `map(_ + 1)` calls, then `sum`, on `ofInts` |
| `long-chain` | `Pipeline4(Scan)` | four `map(_ + 1L)` calls, then `sum`, on `ofLongs` |
| `double` | `Filter(Scan)` | `ofDoubles.filter(_ > 0.0).sum` |
| `string` | `Filter(Scan)` | dictionary `filterStringIn("k42")`, then `count`, on `ofStrings` |
| `boolean` | `Filter(Scan)` | `ofBools.filter(identity)`, then `count` |
| `int-sort-key` | `SortByIntKey(Scan)` | `ofIntPairs` sorted by key, then a checksum of the key/value sequence |
| `long-sort-key` | `SortByLongKey(Scan)` | the same pairs widened to long, sorted by key, then the same checksum |
| `grouped-repeat` | `GroupedSum(Scan)` | `groupedSum` on keys `row % 1024`, in order |
| `grouped-shuffled` | `GroupedSum(Scan)` | the same key multiset per morsel, in shuffled order |
| `grouped-sparse` | `GroupedSum(Scan)` | 1024 groups spread over `0` until `300000` |
| `grouped-shifting` | `GroupedSum(Scan)` | that spread, plus 7 on every odd morsel |
| `filter-groupbykey` | `GroupByKey(Exchange(FilterValue(FilterKey(Scan))))` | two filters, then `groupByKey`, on int pairs keyed by `row % 1024` |
| `filter-countbykey` | `CountByKey(Exchange(FilterValue(FilterKey(Scan))))` | the same two filters, then `countByKey`: counts per key and never reads or decodes the value column |
| `filter-reducebykey` | `HashAggregate(Exchange(FilterValue(FilterKey(Scan))))` | the same two filters, then `reduceByKey`, on those int pairs |
| `filter-join` | `HashJoin(Exchange(FilterValue(FilterKey(Scan))), Exchange(Scan))` | filtered build side joined to an unfiltered unique int key |
| `filter-sort` | `SortByIntKey(FilterValue(FilterKey(Scan)))` | the same two filters, then `sortByIntKey` |
| `filter-string-groupbykey` | `GroupByKey(Exchange(FilterValue(FilterKey(Scan))))` | the same two filters, on string keys `(row % 1024).toString`, then `groupByKey` |
| `filter-string-reducebykey` | `StringHashAggregate(Exchange(FilterValue(FilterKey(Scan))))` | the same string filters, then `reduceByKey` |
| `filter-string-join` | `StringHashJoin(Exchange(FilterValue(FilterKey(Scan))), Exchange(Scan))` | filtered string build side, one probe row per key |

Int, long, and double inputs share one linear-congruential generator (seed `0x12345678`). Each
value is in `-1000000` until `1000000`. The long and double queries widen those ints. The double
sum is an exact integer.

Strings are `k0` through `k999`, chosen by `row % 1000`, so the column has 1000 distinct values.
The filter keeps `k42`.

Booleans are true on even rows. `filter(identity)` keeps those rows.

Sort keys are a Fisher-Yates permutation of `0` until `1000000`, seeded by `0x12345678` through
`java.util.Random`. Values are the shared generator. Long keys and values are those ints widened.
The keys are unique, so the sorted order is one sequence. The checksum is a rolling mix,
`hash * 31 + key` then `hash * 31 + value`, over the collected pairs. A local stable sort computes
the expected checksum before timing. The comparison is outside the timer. The timed action includes
the plan, the rank split, the decode, and that mix. There is no timing assertion.

Grouped values are the row index. Repeating keys are `row % 1024` in that order. The batch size
is a multiple of 1024, so each full morsel repeats one key sequence and the merge hits cached
slots. Shuffled keys are a Fisher-Yates permutation of each morsel with seed `58`. A morsel is
one `columnarBatchSize` range from the start of a source partition, which is how the columnar
scan slices a partition. The key multiset of each range is unchanged. Values stay in row order,
so both grouped queries have the same checksum. The tail morsel of each partition is shorter
than a full batch and is shuffled on its own.

`grouped-sparse` assigns 1024 slots across `0` until `300000`, reversed inside each morsel so the
first key is `300000`. `grouped-shifting` adds 7 on every odd morsel, so the minimum moves and
the span stays wide. Both fail the density test. The harness compares one partial with first-seen
order before timing and fails the run if that partial is sorted. A repeating or shuffled morsel
of keys `0` until `1023` has span 1024, which is inside `4 * 8192`, so those queries stay on the
direct index.

The eight filter queries run two filters (`key % 3 != 0` and `value >= 0`) at 1e6 rows, two
source partitions, and batch 8192. The int `groupByKey`, `countByKey` and `reduceByKey` queries key
on `row % 1024`; `filter-join` uses the row index as a unique key, and `filter-sort` uses the sort
permutation. String keys are `(row % 1024).toString`. The baseline tables below do not include
them.

`filter-countbykey` and `filter-groupbykey` were measured side by side on 2026-11-08, p50 of 40
rounds. At four threads `countByKey` is 7.050 ms and allocates 23.6 MB, against 10.348 ms and
47.5 MB for `groupByKey` after its groups are collected. The gap is the value arrays `groupByKey`
has to build and the decode its result pays; the counts match (`10821571` and `166553187385` on the
two checksums). At one thread the same pair is 13.025 ms and 18.432 ms. The row path for
`filter-countbykey` is 112.869 ms at one thread and 76.223 ms at four. The 1e7 pair against the
40.288 ms cell is `docs/NEGATIVE-RESULTS.md` (`steady_ms=12.236`, `alloc_mb=3.036`,
`CROSS_ROWS=10000000 CROSS_WARMUP=80 CROSS_ROUNDS=30`, `taskset -c 0-3`).

The harness checks the physical shape before timing. It also rejects a sample whose published
batches disagree with the layout it is about to record.

## Baseline

Recorded on an Apple M1 Pro (8 cores), OpenJDK 64-Bit Server VM 17.0.16, through `sbt` with
`Test / fork` left false, on 2026-10-24. Absolute numbers carry sbt and JIT noise. The comparison
that matters is within this run.

| query | layout | threads | rows | p50 ms | p95 ms | max ms | alloc mb |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| int-narrow | columnar | 1 | 1000000 | 5.666 | 7.198 | 9.862 | 8.344 |
| int-narrow | columnar | 4 | 1000000 | 2.356 | 17.202 | 22.863 | 8.355 |
| int-narrow | row | 1 | 1000000 | 34.964 | 62.328 | 64.714 | 100.044 |
| int-narrow | row | 4 | 1000000 | 34.618 | 48.408 | 53.598 | 100.043 |
| int-chain | columnar | 1 | 1000000 | 6.269 | 6.533 | 6.588 | 8.329 |
| int-chain | columnar | 4 | 1000000 | 2.431 | 2.856 | 7.050 | 8.341 |
| int-chain | row | 1 | 1000000 | 93.852 | 167.971 | 184.356 | 360.026 |
| int-chain | row | 4 | 1000000 | 93.422 | 159.615 | 212.559 | 360.024 |
| long-chain | columnar | 1 | 1000000 | 17.317 | 17.615 | 21.364 | 16.363 |
| long-chain | columnar | 4 | 1000000 | 6.136 | 6.461 | 8.745 | 16.373 |
| long-chain | row | 1 | 1000000 | 100.725 | 157.549 | 229.151 | 400.021 |
| long-chain | row | 4 | 1000000 | 100.721 | 227.131 | 229.918 | 400.019 |
| double | columnar | 1 | 1000000 | 2.173 | 2.242 | 2.316 | 8.129 |
| double | columnar | 4 | 1000000 | 1.551 | 1.693 | 5.667 | 8.131 |
| double | row | 1 | 1000000 | 23.701 | 50.436 | 94.857 | 68.041 |
| double | row | 4 | 1000000 | 23.718 | 51.169 | 52.515 | 68.039 |
| string | columnar | 1 | 1000000 | 7.885 | 8.106 | 12.089 | 29.827 |
| string | columnar | 4 | 1000000 | 7.378 | 8.048 | 11.490 | 26.848 |
| string | row | 1 | 1000000 | 10.542 | 10.822 | 10.911 | 0.098 |
| string | row | 4 | 1000000 | 10.504 | 10.759 | 11.026 | 0.097 |
| boolean | columnar | 1 | 1000000 | 5.417 | 5.562 | 6.072 | 20.096 |
| boolean | columnar | 4 | 1000000 | 4.979 | 6.171 | 8.747 | 18.948 |
| boolean | row | 1 | 1000000 | 25.575 | 35.644 | 71.687 | 32.033 |
| boolean | row | 4 | 1000000 | 24.898 | 34.834 | 38.237 | 32.032 |
| grouped-repeat | columnar | 1 | 10000000 | 20.865 | 25.098 | 74.387 | 99.186 |
| grouped-repeat | columnar | 4 | 10000000 | 9.692 | 14.761 | 26.961 | 98.589 |
| grouped-repeat | row | 1 | 10000000 | 144.679 | 186.862 | 243.628 | 1260.042 |
| grouped-repeat | row | 4 | 10000000 | 145.845 | 164.991 | 187.661 | 1260.043 |
| grouped-shuffled | columnar | 1 | 10000000 | 27.160 | 31.355 | 134.015 | 99.185 |
| grouped-shuffled | columnar | 4 | 10000000 | 11.297 | 30.637 | 66.788 | 98.634 |
| grouped-shuffled | row | 1 | 10000000 | 123.545 | 178.675 | 199.703 | 1260.018 |
| grouped-shuffled | row | 4 | 10000000 | 123.002 | 165.653 | 185.803 | 1260.018 |
| grouped-sparse | columnar | 1 | 10000000 | 59.641 | 61.127 | 115.340 | 99.909 |
| grouped-sparse | columnar | 4 | 10000000 | 20.313 | 54.016 | 124.731 | 99.642 |
| grouped-sparse | row | 1 | 10000000 | 111.155 | 149.036 | 173.367 | 1279.862 |
| grouped-sparse | row | 4 | 10000000 | 111.286 | 148.374 | 165.135 | 1279.836 |
| grouped-shifting | columnar | 1 | 10000000 | 66.659 | 68.774 | 72.362 | 110.169 |
| grouped-shifting | columnar | 4 | 10000000 | 24.278 | 63.483 | 91.360 | 109.088 |
| grouped-shifting | row | 1 | 10000000 | 111.349 | 168.691 | 231.926 | 1279.862 |
| grouped-shifting | row | 4 | 10000000 | 111.323 | 168.777 | 180.535 | 1279.863 |

Columnar p50 was at or below the row p50 on every query and width. Two samples sit above p95, so
the tail is not a stable ranking. The non-grouped rows moved with this run because the sparse
queries share the JVM.

`grouped-repeat` and `grouped-shuffled` disagree on the per-group checksum
(`49999995039680` and `49999995026112`). `grouped-sparse` is `49999624077338` and
`grouped-shifting` is `50000486424568`. Each checksum matches across both layouts and both
widths. The string row estimate stays near 0.1 MB. That action walks strings that already exist,
and the same process-wide probe reports about 30 MB for the columnar dictionary encode.

A slot is 17 bytes: the sum, the flag, the touched-key list, and the zero-origin key cache. The
budget is 4 MiB across the workers, so one worker caps at 246723 slots and four workers cap at
61680 slots, 4194240 bytes. A 65536-slot prefix does not fit at four workers. The table is the
observed window, and only when that span is also at most four times the morsel length. On this
run, columnar `grouped-repeat` is 20.865 ms at one thread and 9.692 ms at four, where p95 is
14.761 ms. `grouped-shuffled` is 27.160 ms at one thread. The row engine is unchanged. Row p50
is 144.679 ms and 145.845 ms for `grouped-repeat`, and 123.545 ms and 123.002 ms for
`grouped-shuffled`.

The stage study on the same machine, in a separate process, times the partial alone. Repeating
keys: one thread p50 16.207 ms, p95 16.492, max 17.802; four threads p50 4.783, p95 6.946, max
8.288. Shuffled keys: one thread p50 23.113, p95 26.148, max 26.675; four threads p50 6.453,
p95 11.415, max 11.926.

`grouped-sparse` stages were recorded on 2026-11-10 on Linux 6.8.0-117-generic, aarch64, 4 cores
(Vendor ID Apple), OpenJDK 64-Bit Server VM 21.0.13, through `sbt -J-Xmx3g` with `Test / fork`
left false. This is not the Apple M1 Pro / JDK 17 run above, and these p50s are not subtracted
from that run or from the `QueryBench` `grouped-sparse` rows. Same study protocol as the harness:
warmup 5, 41 measured rounds, nearest-rank percentiles (for 41 samples p50 is rank 21, p95 is
rank 39, max is rank 41), threads 1 and 4 alternating in one JVM, 10M rows, batch 8192, two
source partitions. The per-group checksum was `49999624077338`.

Sparse keys, encode (`copiedIntPairs`): one thread p50 25.080 ms, p95 104.624, max 159.909;
four threads p50 27.511, p95 95.114, max 129.169. Partial (`range+sumInt32`): one thread p50
47.884 ms, p95 71.348, max 93.560; four threads p50 20.230, p95 36.049, max 45.536. In this
same run the repeating-key encode was 14.433 ms at one thread and 29.605 ms at four, and the
repeating-key partial was 16.934 ms and 7.926 ms. Those repeating figures stay in this
paragraph. They do not replace the 2026-10-24 partials above.

### Partial combine versus exchange

Recorded on the same 2026-11-10 machine and JDK, through `sbt -J-Xmx2g` with `Test / fork` left
false, in `PartialExchangeBench`. 1e6 int pairs, keys `row % 1024`, key filter `key % 3 != 0`
(666016 rows kept), two source batches, batch 8192, partition width 4, spill off. Warmup 5,
then 40 rounds. p50 is nearest-rank (rank 20 of 40). Threads 1 are measured, then threads 4,
in that order, in one JVM. Allocation was not measured. The key filter is applied to the arrays
and the timed calls are the dense `HashCount.byKey` phases (`PartialCombine.perBatch`,
`HashExchange.partitionAll`, `HashCount.addCounts`). `byKeySelected`, which is what a filter on
`countByKey` lowers to, is not called. The partial row count and the partitioned row count were
both 1364, so the exchange shipped the combined partials.

An earlier identical run of the same binary measured the one-thread partial at 15.812 ms and the
four-thread partial at 2.304 ms, with the same input and the same guards. The one-thread partial is
therefore not stable across JVMs (code layout and inlining change where the loop lands), and only
the four-thread figure, 2.3-2.9 ms, is repeatable. Quote the four-thread partial, not the
one-thread one.

`encode` is `BatchCodec.intPairs` over the same survivor arrays, timed warm (5 warmups, 40 rounds)
rather than once before warmup. It is the fair comparison with an action p50, and it is why the
cold `encode_ms` in the cross-engine harness is not a share of the action: 1.471 ms warm against
9.65 ms cold for the same rows.

| phase | threads | p50 ms |
| --- | ---: | ---: |
| encode | 1 | 1.471 |
| partial | 1 | 3.298 |
| exchange | 1 | 0.306 |
| addCounts | 1 | 0.013 |
| partial | 4 | 2.936 |
| exchange | 4 | 0.287 |
| addCounts | 4 | 0.436 |

## Phase split

Recorded on 2026-11-11 on Linux 6.8.0-117-generic, aarch64, 4 cores (Vendor ID Apple), OpenJDK
21.0.13, through `sbt -J-Xmx2g` with `Test / fork` false, in `PhaseBench`. Same input as
`QueryBench`: 1e6 rows, two source partitions, batch 8192, spill off, warmup 5, 40 rounds,
nearest-rank p50. The arrays exist before the timer; each row times one phase only. Phases are not
subtracted from each other or from an action total.

| query | phase | threads | p50 ms |
| --- | --- | ---: | ---: |
| int-narrow | lower | 1 | 0.025 |
| filter-countbykey | lower | 1 | 0.012 |
| int-narrow | encode | 1 | 0.345 |
| filter-countbykey | encode | 1 | 0.582 |
| filter-countbykey | selection | 1 | 5.373 |
| filter-countbykey | selection | 4 | 2.449 |
| filter-countbykey | assemble | 1 | 0.247 |
| filter-countbykey | dispatch | 4 | 0.525 |
| filter-countbykey | count | 1 | 2.960 |
| filter-countbykey | count | 4 | 1.180 |
| countbykey | int32 | 1 | 3.734 |
| countbykey | int32 | 4 | 8.415 |
| filter-countbykey | int32Selected | 1 | 1.545 |
| filter-countbykey | int32Selected | 4 | 0.756 |

Plan lowering and the caller-side encode are not the gap. The survivor index is: `selection` costs
5.373 ms at one thread and 2.449 ms at four, against a 7.05 ms action. The selection is what a
folded predicate would remove. `int32` on dense morsels gets slower at four threads than at one
(8.415 against 3.734), which is the per-morsel `Table` allocation and the thread generation, not
the probe.

Reproduce:

```shell
sbt -J-Xmx2g "scarlet-bench/Test/runMain com.ewoodbury.scarlet.execution.PhaseBench"
```

### All-valid string and boolean encode

Owned string and boolean sources are all-valid, but their encoders took the nullable path: strings
built a presence array and ran `Validity.pack` row by row, booleans built a byte array with
`Array.tabulate`. `DictUtf8Column.allValid` now fills codes from the owned array with the same
`Words` intern and `Validity.allValid`, and `copiedBools` fills bytes in a loop.

Same machine, same session, `QueryBench`, 1e6 rows, checksums unchanged:

| query | width | before | after | alloc before | alloc after |
| --- | --- | ---: | ---: | ---: | ---: |
| string | 1 | 9.648 ms | 5.140 ms | 21.278 MB | 4.282 MB |
| string | 4 | 9.625 ms | 4.861 ms | 21.278 MB | 4.282 MB |
| boolean | 1 | 6.243 ms | 1.789 ms | 18.903 MB | 2.921 MB |
| boolean | 4 | 6.650 ms | 2.166 ms | 17.856 MB | 2.828 MB |

The allocation drop is the point: the presence array and the per-row `pack` were most of the
string action's garbage, and the tabulate closure plus its byte array were the boolean's. Boolean
is still slower at four threads than at one (2.166 against 1.789), so the remaining defect there is
the schedule, not the encode.

### Element chain, after the unroll

Same machine, same protocol, `QueryBench`, 1e6 rows, checksums unchanged on both sides. Baseline and
after were taken in one session on the same branch, so the pair is comparable; the absolute values
are higher than the older table because this container's timings drift between runs.

| query | width | before | after |
| --- | --- | ---: | ---: |
| long-chain | 1 | 20.824 ms | 10.288 ms |
| long-chain | 4 | 13.959 ms | 9.844 ms |
| int-narrow | 1 | 9.031 ms | 6.038 ms |
| int-narrow | 4 | 7.397 ms | 6.141 ms |

The long chain is the win: four `+ 1` maps cost 2.0x less at one thread once the per-row `Step`
match is gone and the arity is unrolled the way the int sum already was. The int pair-count moved
less, which is expected: its loop was already monomorphic, and only the predicate adapter changed.

The phase split above is what redirected the keyed work. `FoldedCount` now applies the filter steps
inside the key scan, so the survivor index and the caller-side id copy are gone for an int slot
stack. `filter-countbykey` on the same machine and protocol, checksum `10821571` both times:

| width | before the fold | after the fold | allocation |
| --- | ---: | ---: | --- |
| 1 thread | 12.791 ms | 9.501 ms | 39.350 MB |
| 4 threads | 11.340 ms | 5.317 ms | 16.660 MB |

The before figure was measured in the same session as the after figure; the older table's 7.05 ms
was recorded on different hardware, so do not mix the two. The folded path only admits a stack of
int key or value slot atoms; every other shape keeps the index path.

## Sort

Recorded on the same Apple M1 Pro (8 cores), OpenJDK 64-Bit Server VM 17.0.16, through `sbt` with
`Test / fork` left false, on 2026-10-29. The preamble printed
`java=OpenJDK 64-Bit Server VM 17.0.16+0`. Absolute numbers carry sbt and JIT noise. The
comparison that matters is within this run. The 2026-10-24 table above is unchanged. These are
the only new queries.

| query | layout | threads | rows | p50 ms | p95 ms | max ms | alloc mb |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| int-sort-key | columnar | 1 | 1000000 | 177.365 | 265.825 | 275.893 | 133.394 |
| int-sort-key | columnar | 4 | 1000000 | 114.129 | 195.572 | 231.478 | 133.396 |
| int-sort-key | row | 1 | 1000000 | 866.004 | 1066.000 | 1127.953 | 455.994 |
| int-sort-key | row | 4 | 1000000 | 676.104 | 774.692 | 832.530 | 455.937 |
| long-sort-key | columnar | 1 | 1000000 | 190.047 | 268.126 | 301.522 | 173.392 |
| long-sort-key | columnar | 4 | 1000000 | 124.295 | 197.910 | 228.596 | 173.393 |
| long-sort-key | row | 1 | 1000000 | 977.116 | 1126.654 | 1151.228 | 503.998 |
| long-sort-key | row | 4 | 1000000 | 652.861 | 790.086 | 907.320 | 503.931 |

Both queries share checksum `-2192214190940607341`. The long pairs are the int pairs widened, and
the keys are unique, so the sorted sequences match. Columnar p50 was below the row p50 at both
widths. Two samples sit above p95. The harness compared each checksum to a local stable sort
outside the timer. The run rejected nothing.

An earlier study reported 6-11x for a prototype of the sort kernel. This table times the
production path. The timed action includes the plan and the rank split, then the decode and the
checksum mix. A long-pair sort spills when `spillEnabled` is on and the retained estimate is over
`spillBudgetBytes`. One input partition is still sorted in memory when spill is on. This run
leaves spill off, so the timed path is the in-memory rank split.

The 1e7 allocation sites are `docs/NEGATIVE-RESULTS.md` (`alloc_mb=702.096`,
`RadixPass.sortInts` 0.95% of `jfr view allocation-by-site`, `SORT_ROWS=10000000
SORT_WARMUP=80 SORT_ROUNDS=30`).

### Sort at scale

`QueryBench large` times only the sort cases. The default suite, including the 1e6 table above,
is unchanged. `make test` does not run this mode, and it does not assert on timing.

```shell
sbt "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.QueryBench large"
```

`QueryBench` accepts no arguments, or a single `large` argument. Any other argument prints usage
to stderr and exits nonzero.

Two warmup rounds are discarded. Ten rounds are measured, fewer than the default forty.
Percentiles are nearest-rank: the 1-based rank is `ceil(p / 100 * n)`, with no interpolation.
For 10 samples, p50 is rank 5 and p95 is rank 10, the same sample as max. p95 is not a stable
tail. Widths 1 and 4 share one JVM. Width order flips each round, and each width leads half of
the measured rounds. `runMain` executes in the sbt JVM with `Test / fork` left false, so absolute
times carry sbt and JIT noise. Comparisons within one run are the signal.

`int-sort-key-large` and `long-sort-key-large` use the same construction as the 1e6 sort queries,
with the row count set to 5e6: two source partitions, batch size 8192, a Fisher-Yates permutation
of the keys, and values from the shared generator. Long pairs widen those ints. The path is
columnar only. The checksum is a local stable sort of the same pairs, compared before warmup and
after the measured rounds, outside the timer. A columnar sample must publish at least one batch.
`alloc_mb` uses the same method as the default run. The same method at widths 1 and 4 does not
mean the two numbers are identical.

The row path was not run at 5e6. That is a scope decision. The 1e6 figures in the table above are
the existing row results: int-key p50 866.004 ms at one thread and 676.104 ms at four, long-key
p50 977.116 ms and 652.861 ms. Scaling those per-type allocation numbers by five (int about
456 MB, long about 504 MB) gives an extrapolated cumulative allocation of about 2.3–2.5 GB. That
figure is not peak heap. The sbt JVM heap max on this run was 3221225472 bytes (3 GiB). The heap
is left unchanged.

Two stress cases run in the same mode, at 1e6 rows, columnar, width 1. `int-sort-key-spill` and
`long-sort-key-spill` set `spillEnabled` and `spillBudgetBytes` to 64 KiB. Expected file and pass
counts are derived from the two source partitions and `spillFanIn` (default 8): each partition is
one run, and runs merge until one file remains, which is 3 files and 1 pass. A case that does not
match fails the run, including one with `merge_passes == 0` after a file was written, and no
table is printed. Scale rows leave spill off, so `files_written` and `merge_passes` are 0.
`files_written` is a publish count, not a live-file count. The rank-split store deletes every run
at close. `RankSplitRuns` and `RankSplitLongRuns` are reset before each attempt, and again after
`ScarletConf` and `ScarletRuntime` are restored. Stdout is JSON lines with schema `sort-scale-1`.
The line below is the recorded `int-sort-key-large` row at one thread:

```text
{"schema":"sort-scale-1","query":"int-sort-key-large","layout":"columnar","threads":1,"rows":5000000,"batch":8192,"rounds":10,"p50_ms":1775.479,"p95_ms":1898.118,"max_ms":1898.118,"alloc_mb":667.044,"files_written":0,"merge_passes":0,"checksum":-9016398097113063634}
```

Recorded on the same Apple M1 Pro (8 cores), OpenJDK 64-Bit Server VM 17.0.16, through `sbt` with
`Test / fork` left false, on 2026-10-31. The preamble printed
`java=OpenJDK 64-Bit Server VM 17.0.16+0`. The whole run took 139.586 s. That recording stopped
before spill-directory cleanup. Later runs include cleanup in `wall_s`.

| query | layout | threads | rows | p50 ms | p95 ms | max ms | alloc mb | files_written | merge_passes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| int-sort-key-large | columnar | 1 | 5000000 | 1775.479 | 1898.118 | 1898.118 | 667.044 | 0 | 0 |
| int-sort-key-large | columnar | 4 | 5000000 | 1156.652 | 1517.551 | 1517.551 | 667.047 | 0 | 0 |
| long-sort-key-large | columnar | 1 | 5000000 | 1923.738 | 2290.469 | 2290.469 | 867.049 | 0 | 0 |
| long-sort-key-large | columnar | 4 | 5000000 | 1475.988 | 1806.404 | 1806.404 | 867.064 | 0 | 0 |
| int-sort-key-spill | columnar | 1 | 1000000 | 277.883 | 405.259 | 405.259 | 208.805 | 3 | 1 |
| long-sort-key-spill | columnar | 1 | 1000000 | 314.701 | 398.685 | 398.685 | 320.885 | 3 | 1 |

The scale checksum is `-9016398097113063634`. The spill checksum is `-2192214190940607341`, the
same value as the 1e6 sort queries above, because those inputs match. Each stress row wrote 3
files and took 1 merge pass. Within this run, int-key p50 is 1775.479 ms at one thread and
1156.652 ms at four. Long-key p50 is 1923.738 ms at one thread and 1475.988 ms at four.

## Spill

`SpillBench` times grouped sum and sort-merge with spill off, with spill on at the default
budget, and with spill on at a 64 KiB stress budget. It is a `main` in `scarlet-tests`.
`make test` does not run it, and it does not assert on timing.

### Run

```shell
sbt "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.SpillBench"
```

Stderr prints the run notes and a markdown table. Stdout is one JSON object per line. The object
below is the field shape. Its numbers are placeholders, not a measurement:

```text
{"schema":"spill-bench-2","case":"grouped-sum","spill":false,"mode":"off","budget_bytes":67108864,"threads":1,"rows":1000000,"rounds":5,"p50_ms":0.000,"p95_ms":0.000,"max_ms":0.000,"files_written":0,"merge_passes":0,"checksum":0}
```

`spill` is `true` or `false`. `mode` is `off`, `default`, or `stress`. `budget_bytes` is the
`spillBudgetBytes` installed for that row. `merge_passes` stays 0 for grouped sum, because that
path has no pass counter. sbt may still prefix lines. The objects themselves have no label.

### Method

Both cases use `columnarBatchSize` 8192, two source partitions, and two shuffle partitions.
Sort-merge keeps `spillFanIn` at its default, 8. The spill directory is a fresh directory under
`java.io.tmpdir`, named for this bench. `spillMaxFiles` and `spillMaxBytes` are pinned to the
`ScarletConf` defaults.

There are two budgets. The default is 64 MiB, which is what `spillBudgetBytes` is when nobody
sets it. Spill is enabled on that row. These inputs fit in the 64 MiB budget, so no files are
written. Off runs first in the same JVM, so that row does not measure the overhead of enabling
spill. The stress budget is 64 KiB. It is small enough that every exchanged grouped-sum bucket,
and both sides of every sort-merge partition, spill. The stress row is a worst case. The
default-budget row runs at width 1. Off and stress run at widths 1 and 4. Off installs the
default budget and does not consult it, so the table leaves that cell blank.

Grouped sum calls `DistCollection.ofIntPairs(...).groupedSum` on 1e6 rows. Keys are
`row % 16384`. The partial sum folds each source partition before the spill check, so the
exchanged bucket is what has to exceed the budget. At 16384 groups the stress budget is exceeded.
The same bucket fits in 64 MiB. A key set of 1024 still fits in 64 KiB and stays in memory.

Sort-merge calls `DistCollection.sortMergeJoin` on 147456 rows per side. Keys run from 0 and split
evenly across the two shuffle partitions, so each side of a partition is nine morsels of 8192,
one past the fan-in. The two sides together exceed 64 KiB and fit in 64 MiB. The merge depth is
two: nine runs, a fan-in of 8, then one more pass to finish the side.

Two warmup rounds are discarded. Five rounds are measured. Percentiles are nearest-rank: the
1-based rank is `ceil(p / 100 * n)`, with no interpolation. For 5 samples, p50 is rank 3, p95 is
rank 5, and max is rank 5. p95 is the largest sample.

The counters have to show the path before a time is kept. A `CountingSink` is installed outside
the timer. Every columnar run must publish at least one column batch, and the row oracle must
publish none, so a silent fall back to the row path fails the run. `SumSpill.resetForTest` runs
before each grouped attempt. `SortMergeRuns.resetForTest` runs before each sort-merge attempt.
Stress must publish the file count the harness derives from that row sizing: one morsel file per
piece of each spilled bucket, and, for sort-merge, one file per initial run plus one file per
merged group, on each side of each partition. Off and the default budget must publish zero files.
A sort-merge stress run must also complete the derived pass count. A miss fails the run, and no
table is printed.

`files_written` is a publish count, not a live-file count. `SumSpill` deletes each file before
the next morsel, so the store holds one. The sort-merge `merge_passes` figure is the summed
counter over partitions and sides. Two partitions, two sides, and two passes are 8 completions.
The merge depth is two.

Before warmup, the stress result is compared with the in-memory columnar result and with the row
path (`columnarExecution` false). Grouped sum compares the folded total. Sort-merge checks every
joined row against the generators (`left = key + 1`, `right = key * 3 + 7`, one row per key) and
compares an order-independent mix of `(key, left, right)`. Each measured result is compared
again. The comparison sits outside the timer. A mismatch fails the run.

`runMain` executes in the sbt JVM. `Test / fork` is left false, so absolute times carry sbt and
JIT noise. Comparisons within one run are the signal. Widths 1 and 4 share one JVM. Off runs
before the default budget, then stress.

### Baseline

Recorded on an Apple M1 Pro (8 cores), OpenJDK 64-Bit Server VM 17.0.16, through `sbt` with
`Test / fork` left false, on 2026-10-28. Absolute numbers carry sbt and JIT noise. The comparison
that matters is within this run.

| case | spill | budget | threads | rows | p50 ms | p95 ms | max ms | files_written | merge_passes |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| grouped-sum | off | — | 1 | 1000000 | 16.521 | 18.530 | 18.530 | 0 | 0 |
| grouped-sum | off | — | 4 | 1000000 | 8.530 | 19.557 | 19.557 | 0 | 0 |
| grouped-sum | on | 64 MiB | 1 | 1000000 | 16.072 | 18.081 | 18.081 | 0 | 0 |
| grouped-sum | on | 64 KiB | 1 | 1000000 | 234.846 | 251.688 | 251.688 | 22 | 0 |
| grouped-sum | on | 64 KiB | 4 | 1000000 | 235.964 | 271.095 | 271.095 | 22 | 0 |
| sort-merge | off | — | 1 | 147456 | 25.660 | 54.609 | 54.609 | 0 | 0 |
| sort-merge | off | — | 4 | 147456 | 11.363 | 19.016 | 19.016 | 0 | 0 |
| sort-merge | on | 64 MiB | 1 | 147456 | 11.563 | 12.339 | 12.339 | 0 | 0 |
| sort-merge | on | 64 KiB | 1 | 147456 | 492.002 | 536.562 | 536.562 | 44 | 8 |
| sort-merge | on | 64 KiB | 4 | 147456 | 513.245 | 542.938 | 542.938 | 44 | 8 |

Grouped sum with spill off is 16.521 ms at one thread and 8.530 ms at four. Spill is enabled at
the default 64 MiB budget and these inputs fit, so that row writes no files and measures 16.072 ms
at one thread. The 64 KiB stress row is 234.846 ms at one thread and 235.964 ms at four.
Sort-merge with spill off is 25.660 ms and 11.363 ms. Spill is enabled at the default budget and
these inputs fit, so that row writes no files and measures 11.563 ms. At 64 KiB it is 492.002 ms
and 513.245 ms. Off runs first in the same JVM, so the default-budget times are not the overhead
of enabling spill. The stress row is a worst case.

File and pass counts on the stress rows stay put when the width changes. Those rows show no width
scaling here, and the bench does not attribute the cost. Grouped sum publishes 22 files.
Sort-merge publishes 44 files and 8 merge passes. The grouped checksum is `499999500000`. The
sort-merge checksum is `7877949609597362176`, over 147456 pairs. Each matches the generators, the
in-memory columnar result, and the row path.

The table does not measure whole-operator memory. A spilled sort-merge merges at most
`spillFanIn` runs at a time, and the inputs and the joined result are still materialised.
Shuffle-hash joins are absent from the table. The bench does not run them. Int, long, and string
build buckets do spill. The inner broadcast build does
spill, and this bench does not run it. The sort-merge rows are the int kernel. A long or string
inner sort-merge throws when the present-key estimate is over the budget and writes nothing.
p95 is the largest of the five samples, so it is not a stable tail.

## 2026-11-17 — spill at 1e7

`SpillScaleBench` is a `main` in `scarlet-tests`. `make test` does not run it. It runs the
cross-engine shapes at 1e7 rows and prints the spill publish counters. `filter-sort`,
`filter-reducebykey`, and `filter-join` match `CrossEngineBench`: two filters, two source
partitions, batch 8192, shuffle width 4, four threads. `filter-reducebykey` is the long-pair
action. `filter-join` counts and does not build a table. `filter-joinsum` is the same join with
the match columns summed, so the int shuffle-hash build runs. The filtered left side is the
build. Spill files are deleted before the action returns. A file count is publishes from the
last measured round, not bytes left on disk.

A heap cap does not turn spill on. Spill compares a retained-size estimate with
`spillBudgetBytes`. The default budget is 64 MiB (`67108864`). The forked test JVM is the heap
below. The sbt JVM is `-J-Xmx1g`. `Test / javaOptions` is assigned with `:=`. Warmup 1 and rounds
3 unless a row says otherwise. p50 is the middle of the three samples after sorting. The machine
is this container: aarch64, 4 cores, OpenJDK 21.0.13. This is not the devbox scoreboard
(`-Xmx10g`, warmup 80, rounds 30).

```shell
SPILL_SCALE_QUERY=<query> SPILL_SCALE_ROWS=10000000 SPILL_SCALE_SPILL=<true|false> \
  SPILL_SCALE_BUDGET=<bytes> SPILL_SCALE_WARMUP=1 SPILL_SCALE_ROUNDS=3 \
  sbt -J-Xmx1g \
  'set LocalProject("scarlet-tests") / Test / fork := true' \
  'set LocalProject("scarlet-tests") / Test / javaOptions := Seq("<heap>", "-XX:+ExitOnOutOfMemoryError")' \
  'scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.SpillScaleBench'
```

`<heap>` is `-Xmx2g`, `-Xmx256m`, `-Xmx1g`, or `-Xmx3g` as in the table. The throw rows used
warmup 0, rounds 1, and no `ExitOnOutOfMemoryError`.

| query | spill | budget | heap | p50 ms | files | checksum |
| --- | --- | --- | --- | ---: | --- | ---: |
| filter-sort | off | 64 MiB | 2g | 117.508 | 0 | 518322534674927 |
| filter-sort | on | 1 MiB | 256m | 504.817 | sort 3, 1 pass | 518322534674927 |
| filter-reducebykey | off | 64 MiB | 2g | 16.268 | 0 | 1663934572679 |
| filter-reducebykey | on | 4 KiB | 1g | 55.931 | reduce 28 | 1663934572679 |
| filter-join | off | 64 MiB | 2g | 12.557 | 0 | 33281390 |
| filter-join | on | 64 MiB | 256m | 13.548 | 0 | 33281390 |
| filter-joinsum | off | 64 MiB | 3g | 128.310 | 0 | 515818008297280 |
| filter-joinsum | on | 16 MiB | 3g | 445.721 | join 8 | 515818008297280 |

Sort at 1 MiB is 4.30× the in-memory p50 (504.817 / 117.508). The heaps differ: 256m against 2g.
Reduce at 4 KiB is 3.44× (55.931 / 16.268), 1g against 2g. A 256m heap cannot construct the 1e7
long pairs, so that run is the smallest heap that reached the kernel. The join build at 16 MiB
is 3.47× (445.721 / 128.310) on the same 3g heap, 8 files. The count at the default budget is
1.08× (13.548 / 12.557) and writes nothing. The three published checksums match the 1e7
cross-engine values. The joinsum checksum matched across the two arms.

Spill on at the default 64 MiB budget does not spill these three scoreboard actions. At
`-Xmx256m`, warmup 1, rounds 3, `filter-join` is the row above. `filter-sort` dies in
`RadixPass.sortInts` (`RankSplit.sortSelectedDense`): the retained estimate is under 64 MiB, so
the in-memory radix path runs, and its scratch does not fit. `filter-reducebykey` dies in
`DistCollection.ofLongPairs` while the input is built, before the spill check. A one-round
`filter-join` at budget 1 MiB (`1048576`) and `-Xmx256m` still published `join_files=0`.
`JoinArms.count` tallies per key and skips the build.

`filter-joinsum` at budget 1 MiB and `-Xmx3g` does not finish a spill. A piece still over the
budget throws from `HashJoinSpill.refusePiece`:

```text
java.lang.IllegalStateException: shuffle-hash build piece retains about 1680021 bytes for 48553 rows, above the budget of 1048576 bytes
```

Long and string inner sort-merge throw by design and write nothing. At 1e6 rows, budget 1 byte,
`-Xmx2g`, warmup 0, rounds 1, `merge_files=0`:

```text
java.lang.IllegalStateException: long inner sort-merge spill retains about 2830084 bytes, above the budget of 1 bytes
java.lang.IllegalStateException: string inner sort-merge spill retains about 8501624 bytes, above the budget of 1 bytes
```

The same sentence at 1e5 rows and budget 1 byte names 281682 bytes (long) and 854956 bytes
(string). At 1e7 rows the long join does not reach that check on this machine. With budget
1 MiB it dies in `ColumnKernel.compactInt64` during the filter, at `-Xmx3g` and at `-Xmx4g`
(`max_heap` 4294967296).

## 2026-11-16 — Panama on the dense fold and the int join probe

X2 (`b704c3c`, #234) is on `main`. The dense count and sum are one `while` over `int` arrays
(`Selection.countTwoInt32Dense`, `Selection.sumTwo` with the bit test outside the loop). The int
join probe is `JoinSlots.countLiveHits`: `locate`, then add the chain length, validity hoisted
per batch. This sitting asks whether `jdk.incubator.vector` beats that scalar loop. It does not.
Nothing in `src/main` imports the incubator module.

The machine is this container: aarch64, 4 cores, Vendor ID Apple, OpenJDK 21.0.13, ASIMD, no SVE.
`IntVector.SPECIES_PREFERRED` is 128 bits, 4 lanes. Input is the cross-engine pair: 1e6 rows,
keys `row % 1024`, LCG values, seed `0x12345678`, predicates `key % 3 != 0` and `value >= 0`.
The build side is 10240 rows, ten copies of each key. Four threads, warmup 80, rounds 30.
`steady_ms` is the upper median of the last 10 rounds. A JVM whose last-10 halves differ by more
than 10% is `machine` and dropped. `compilation` is kept. The published figure is the median of
the kept JVMs. The set is dropped when fewer than three JVMs remain, or when `(max - min) / median`
of the kept values is above 0.10. Checksums on every round: count `333036`, sum `166553391274`,
join `3330360`.

| action | path | kept | steady ms | verdict |
| --- | --- | ---: | ---: | --- |
| count | scalar | 3 | 0.948 | publish |
| count | vector | 3 | 1.195 | publish, 0.79× the scalar |
| sum | scalar | 5 | — | set dropped, span 0.70 |
| sum | vector | 3 | 1.629 | publish |
| join | scalar | 5 | 2.214 | publish |
| join | vector | 2 | — | set dropped, fewer than 3 |

Per JVM, in order, `steady_ms` and the steady tag. Count scalar: 0.948 ok, 0.970 compilation,
0.939 machine, 1.566 machine, 0.930 ok. Count vector: 1.195 ok, 1.175 machine, 1.222 machine,
1.190 ok, 1.218 ok. Sum scalar: 1.572 ok, 0.933 ok, 0.942 ok, 0.917 ok, 0.916 compilation.
Sum vector: 1.747 ok, 2.682 machine, 1.619 compilation, 1.629 ok, 1.721 machine. Join scalar:
2.195 ok, 2.261 ok, 2.239 ok, 2.214 ok, 2.196 ok. Join vector: 5.669 machine, 5.311 machine,
4.216 machine, 4.161 ok, 4.530 compilation. Every join-vector sample is slower than every
join-scalar sample. The fastest sum-scalar sample that the span rule threw out, 1.572 ms, is
still under the published sum-vector median.

Assembly, same JDK, `hsdis-aarch64.so` on `LD_LIBRARY_PATH`, `CompileCommand=print` without
`PrintAssembly`. The positive control `out[i] = in[i] * 2` is C2 `shl v16.4s, v16.4s, #1`, the
ASIMD form of the October `vpslld`. There is no `vpslld` on this CPU. The scalar count, the
scalar sum, and the scalar probe have no packed arithmetic in the C2 nmethod. The product
methods match that: `countTwoInt32Dense`, `sumTwo`, and `countLiveHits` are scalar. The
predicate is inlined. `key % 3` is a scalar magic multiply (`mul` / `asr` / `add w, lsl #1` /
`cmp`), not a packed compare. `countLiveHits` inlines `locate` into `cmn` / `cmp` / `b.ne`.
The vector methods do emit NEON (`cmeq`, `cmge`, `mls`, `addv` on `v.4s`). Integer `DIV` is not
a NEON op, so the remainder is a vector `mls` around a scalarized divide, and the hash probe is
a gather. That is slower than the scalar loop the JIT already emits.

No kernel change. The vector path is not 1.05× on a published pair, and an incubator import
would need `--add-modules jdk.incubator.vector` on the JDK 17 CI compile.

Reproduce the five JVMs from the throwaway harness (not in this tree):

```shell
cd /workspace/Projects/.scarlet-queue/x4-vector
javac --add-modules jdk.incubator.vector -d classes VectorCheck.java
for i in 1 2 3 4 5; do
  java -Xmx1g --add-modules jdk.incubator.vector -cp classes VectorCheck time
done
```
