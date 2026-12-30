# Memory and spill settings

Every query in a JVM shares one memory pool, and spill is off until a host turns it
on. This page states the defaults and what happens at each limit; the full field list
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

## Spill settings

Spill settings live on `EngineConfig` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/internal/EngineConfig.scala`)
and default as follows:

| Setting | Default | Meaning |
| --- | --- | --- |
| `spillEnabled` | `false` | Spill only when on; every operator stays in memory otherwise. |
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
Opening a store sweeps temp files and files left by a dead process. Because file
names carry the process id and the sweep removes files whose pid is not alive,
**containers must not share a spill directory**: two containers commonly run as
pid 1, and one process's sweep can remove another's live files. Give each
container its own `spillDirectory`, or leave the default, which is per-host
`java.io.tmpdir`.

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
