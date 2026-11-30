# Completed Todos

Historical record of the 2025–2026 foundation, module-boundary, and execution-path work
(PRs #10–#14 and earlier). Current behavior and limitations live in `docs/ARCHITECTURE.md`.
Deferred work is tracked in the external roadmap.

A few completed items were later removed or superseded; the notes below are the ones that
still explain a current restriction:

- Tests stay sequential while `ScarletConf` / `ScarletRuntime` are process-global.
  `Test / parallelExecution := true` was deferred with dependency injection.
- `ExecutorBackend` was registered in `RuntimeComponents` but never called, and was removed.
- There is no `scarlet-dataset` module. The planner and shuffle work landed in
  `scarlet-execution` and `scarlet-runtime`.
- `enableLineageRecovery`, `taskTimeoutMs`, `enableSpeculativeExecution`, and
  `speculativeExecutionThreshold` were removed: they controlled nothing.
- `LineageRecoveryManager`, `Task` lineage (`LineageInfo`, `TaskResult`), and the
  `executeSimple` / `executeWithLineage` / `withRecovery` wrappers were removed. Recovery
  could not safely reconstruct arbitrary user functions.
- On the columnar path, `SortMerge`, `LongSortMerge`, and `StringSortMerge` are typed
  sort-merge joins. The row path still groups by key with a hash-code-based ordering;
  correctness there is by key equality, not by merge.
