# Spill, refusal, and null-key policy

Canonical rules for hash exchange, spill, and null handling. Operator-specific
estimates, splits, and kernels stay on the object that uses them. `spillEnabled`
defaults to false (`ScarletConf`).

## Null keys and values

- A null key is dropped unless `carryNullKeys` is set. A carried null key goes to
  partition 0, the same bucket `HashPartitioner` uses for a null key. The default is
  off, so an inner join, the build side of an outer join, and the reduce/count kernels
  still drop a null key. A `GROUP BY` split always sets it, for every key kind, so the
  null group reaches a fold instead of being dropped by the split.
- `""` is a present string key. It hashes to 0 and is kept either way.
- A null value stays null and moves with its row.
- Order inside a bucket is input order. An empty bucket is an empty batch of the same
  schema.

## Hash buckets

- Int32: `floorMod(key, numPartitions)` — the same rule `HashPartitioner` uses for an
  `Int`, because `hashCode` is the value.
- Int64: `floorMod(Long.hashCode(key), numPartitions)`.
- Dictionary string: `floorMod(StringHash.hash(text), numPartitions)`. Each dictionary
  entry is hashed once. A different mix would send one key to different partitions on
  the two paths. String buckets keep the source dictionary; `ColumnBatches.concat`
  remaps unlike dictionaries, so code equality in the combined bucket is string equality.

A parent bucket can be split again with `partition*Within`: the piece is
`floorMod(floorDiv(hash, parentWidth), parts)`. `floorDiv` rounds toward negative
infinity, so keys that share a quotient stay together. A second `floorMod(hash, parts)`
does not: when `parts` divides `parentWidth`, every key in the bucket has the same
residue.

`partitionAllSelected` / `partitionAllSelectedUtf8` scatter only `rows(0 until count)`
and do not share the source, including when `numPartitions` is 1. The dense loops are
unchanged.

## When spill runs

Spill is off unless `ScarletConf.spillEnabled` is set. A bucket or build at or under
`spillBudgetBytes`, and every bucket while spill is off, stays on the in-memory kernel
and opens no store. An over-budget unit opens one `SpillStore` and closes it before the
next unit. The file count of a store is that unit's split, so `spillMaxFiles` is not
summed across buckets.

The store is deleted before the call returns, on success and on throw. A piece or fold
whose estimate is still over the budget is refused (typically `IllegalStateException` or
`ClosedKernelRefusal`) before the kernel allocates, and the store deletes its files on
the way out.

Typed join-specific: the probe side is not spilled. Each non-empty build piece is one spill
file (morsels of a large piece share that file). One build table is open at a time. An
empty probe publishes an empty join batch and writes nothing, even when the build is
over budget.

Count/reduce/group-specific: each non-empty piece is typically cut into morsels, and
each morsel is written to its own file, then read back, folded, and deleted, so the
store holds at most one file. The running partial is `O(distinct keys)` and is not
bounded by the budget.

### SQL and DataFrame operators

With spilling on, the columnar operators ask the query's `MemoryAccount` for room and go
through files when there is none. The budget is shared by all operators of a query, and the
query's memory limit and the process pool count too.

| Operator | What happens when it does not fit |
| --- | --- |
| group, `DISTINCT`, `UNION`, `count(distinct x)` with one distinct | rows are split into 32 files on a hash of the keys; a part that still does not fit is split again on other bits, up to 6 times |
| group with several distinct counts or with sums of doubles | the same split, and each file is grouped on its own; one key with more rows than the budget is refused with "spill cannot split hot key" |
| `INTERSECT`, `EXCEPT`, with and without `ALL` | the same split on all columns, with a count for each side |
| `ORDER BY` | sorted runs are written and merged |
| inner and left join, `IN`, `EXISTS`, `NOT EXISTS` | both sides are split on the join key and joined file by file |
| window | sorted runs on the `PARTITION BY` and `ORDER BY` keys, then one pass over the merged rows |

A spilled `DISTINCT`, set operation, group or join returns its rows in no order. A sort and a
window keep the order they have in memory.

A window reads the merged rows a batch at a time, so one partition may be larger than memory,
for `row_number`, `rank`, `dense_rank`, `ntile`, `percent_rank`, `cume_dist`, `lag` and `lead`
of at most 65,536 rows, and for `sum`, `count`, `avg`, `min`, `max`, `first_value`,
`last_value` and `nth_value` over a frame that starts with the partition and ends with the
current row or the partition. Calls that need rows from later in the partition read the rows
twice. Any other frame, and `lag` or `lead` with `IGNORE NULLS`, takes whole partitions into
memory; when one does not fit, the query fails with a `MemoryLimitExceededException` that says
which call needs it.

These operators start from inputs that are in memory (a scan below a group, a `DISTINCT` or a
join is read in pieces), and what they return is in memory. A set operation or a window of a
table larger than memory still fails.

## The spill directory

A file is named `<id>.<pid>.spill`. A store deletes its files when its operator ends. Opening a
store deletes files of processes that are gone, which is how files left by a crash go away: the
next query that spills in the same directory removes them.

Do not let two containers or two machines share a spill directory. Process ids mean nothing
outside the container, so one container takes the files of another for left-overs and deletes
them, and that query fails.

`spillMaxFiles` and `spillMaxBytes` hold for one store, not for the query or the process. A
query opens a store for each spilling operator, so set a quota on the volume when the disk is
shared with something else. A full disk fails the query with an `IOException` that names the
directory, and its files are deleted.

File format, version, caps, and the pid sweep are documented on `SpillStore`.
