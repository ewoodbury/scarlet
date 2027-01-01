# Memory and spill settings

Every query in a JVM shares one memory pool, and a query that is short of memory writes to
disk unless a host turns that off. This page states the defaults and what happens at each limit; the full field list
with validation rules is in [CONFIGURATION.md](CONFIGURATION.md), and the spill,
refusal, and null-key rules are in [SPILL-AND-NULLS.md](SPILL-AND-NULLS.md).

## The shared memory pool

The pool is set by the system property `scarlet.memory.limit`
(`MemoryPool.Property`, `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/MemoryPool.scala`):

- `-Dscarlet.memory.limit=60%` takes 60% of the heap.
- `-Dscarlet.memory.limit=4g` takes 4 GiB. Sizes accept `k`, `m`, and `g` suffixes,
  binary (1024-based), with an optional trailing `b`.
- With no property, the pool is half the heap (`heap / 2`).
- The property is read once, when the first query starts (`MemoryPool.shared` is a
  `lazy val`); changing it later in the same JVM has no effect.
- A value that is not a share or a size, is zero or negative, or exceeds the heap is
  refused with an `IllegalArgumentException` naming `scarlet.memory.limit`.

When the pool is full:

- A new query waits up to 10 seconds (`MemoryPool.Patience`) for room, then fails.
- A running query that needs more than is left fails at once.
- Both failures are a `MemoryLimitExceededException` whose message names the pool
  capacity, what the query needs, and the `-Dscarlet.memory.limit` setting. Run
  fewer queries at once, or raise the pool.

Per query, `QueryOptions.memoryLimitBytes` (default `None`) bounds the working set
the engine's `MemoryAccount` accounts for that query — group, sort, and live
column-batch working sets. It is not a hard heap cap: driver-side collections and
allocations the engine does not reserve are not counted. A reservation over the
limit fails the query with `MemoryLimitExceededException`. Materializing a result
with `collect()` goes through the same memory account, so a large `collect()` near
the limit can be refused the same way.

## JVM flags

Scarlet sets no JVM flags itself. The launchers that ship with the bench
(`bench/cluster/run.sh`, `bench/cluster/memory-run.sh`) use G1
(`-XX:+UseG1GC`) and `-XX:MaxMetaspaceSize=1g`, with a heap sized to the
data. Box-local measurements on TPC-H SF1 and SF10 (1582,
`sparklet/investigations/jvm-gc-sizing.md`) found the live heap stays
under 300 MiB, so RSS is dominated by the JVM baseline and eden
reservation, and no G1 tuning — `Xmn`, `MaxNewSize`,
`G1NewSizePercent`, `SoftMaxHeapSize`, string deduplication, a smaller
code cache, or `TieredStopAtLevel=1` — beat those defaults within noise.
A 1 GiB heap cap bought no time, and Serial GC cost four to five times
more pause time than G1, so size the heap for the working set and let
the memory pool (half the heap by default) do the bounding. Embedding
applications choose their own collector and heap; the only Scarlet-side
knob is `-Dscarlet.memory.limit` above.

## Turning spill off

Spill is on by default, with and without an engine. A query writes to disk only when memory is
short. The files of one engine, and of all queries without an engine, share one cap: a quarter of
the free space in the temp directory, between 256 MiB and 8 GiB.

- For the whole process: `-Dscarlet.spill=false`. An engine that names its own `SpillOptions` still
  spills.
- For one engine: `EngineOptions(spill = None)`, or in Java `EngineOptions.builder().spillOff()`.

A query that needs more than the memory pool then fails with `MemoryLimitExceededException`.

## Choosing the folder and the cap

```scala
val spill = SpillOptions(maxBytes = 50L << 30, directory = Path.of("/data/scarlet"))
val engine = ScarletEngine.create(EngineOptions(threads = 8, spill = Some(spill)))
```

In Java: `EngineOptions.builder().spillTo(directory, maxBytes).build()`.

- `maxBytes` is the most disk space that all queries of the engine may use at once. A query that
  needs more fails with a `ScarletResourceException` that names the setting, and leaves no files.
- `directory` is made when it is missing. The default is `java.io.tmpdir/scarlet-spill`.
- A query starts to spill when what it could write out takes half of the memory pool, or earlier
  when less than a quarter of the pool is free.
- A sort or a window over a file writes sorted parts while it reads, so the file may be larger than
  the heap. What the query returns has to fit in memory. So do the rows of a join or a group that
  is then sorted or ranked. Otherwise the query fails with `MemoryLimitExceededException`.

## Internal spill settings

Spill settings live on `EngineConfig` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/internal/EngineConfig.scala`)
and default as follows:

| Setting | Default | Meaning |
| --- | --- | --- |
| `spillEnabled` | `true` | Spill when on; every operator stays in memory otherwise. On by default (1435). |
| `spillBudgetBytes` | `64 MiB` (`64L * 1024L * 1024L`) | A bucket, build, or sorted input whose estimate exceeds this may spill. |
| `spillDirectory` | `""` | Empty selects the spill store default, `java.io.tmpdir/scarlet-spill`. |
| `spillMaxFiles` | `1024` | Exclusive cap on files one spill store may publish. |
| `spillMaxBytes` | `8 GiB` | Exclusive cap on bytes one spill store may publish. |
| `spillFanIn` | `8` | Sorted runs merged at a time; below 2 is rejected. |

`spillMaxFiles` and `spillMaxBytes` are also per-query replacements on
`QueryOptions`, with the same exclusive-upper-bound semantics. Validation on
construction: `spillFanIn` must be `>= 2`, `spillMaxFiles` and `spillMaxBytes`
must be `> 0`, and `spillBudgetBytes` must be `>= 0`.

Spill files are written to `<id>.<pid>.tmp`, fsynced, then moved atomically to
`<id>.<pid>.spill`, and deleted when the store closes, on success and on failure.
Each process keeps its files in its own folder under the spill directory, with a lock file that
it holds. Opening a store removes the folders whose lock is free, so what a killed process left is
cleaned up by the next one. Processes and containers can share a spill directory if its file system
supports file locks.

## Which operators spill

With `spillEnabled` on and an estimate over `spillBudgetBytes`, groups, sorts, and
joins spill:

- Groups: grouped-sum buckets, int/long/string `reduceByKey` and `countByKey`
  buckets, and int/long/string pair reductions.
- Sorts: sort-merge partitions, int/long/string-pair sorts, and sort-merge join
  partitions.
- Joins: inner broadcast and hash builds, and hash-exchange buckets.

Not yet: right and full outer joins refuse when an outer sort-merge estimate is
over budget instead of spilling; cross and semi joins do not spill; `DISTINCT`
does not spill; and window operators do not spill. When spill is off, an
over-budget outer sort-merge also stays in memory — the refusal only fires with
spill enabled.
