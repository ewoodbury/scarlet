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

Join-specific: the probe side is not spilled. Each non-empty build piece is one spill
file (morsels of a large piece share that file). One build table is open at a time. An
empty probe publishes an empty join batch and writes nothing, even when the build is
over budget.

Count/reduce/group-specific: each non-empty piece is typically cut into morsels, and
each morsel is written to its own file, then read back, folded, and deleted, so the
store holds at most one file. The running partial is `O(distinct keys)` and is not
bounded by the budget.

Wide group/sort spill follows the same budget and delete-on-exit rules; see
`WideGroupSpill` and `WideOrderSpill` for the gather and re-split details.

File format, version, caps, and the pid sweep are documented on `SpillStore`.
