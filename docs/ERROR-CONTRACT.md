# Scarlet error contract

A reference for JVM hosts embedding Scarlet: every exception a public Scarlet call can throw
today, what a host can catch it as, and when it is raised. Everything here is grounded in the
current `main` tree; file and line citations name the code that defines or raises each type.

A throw site names the trait. `ScarletFailure.user` builds a `ScarletUserFailure`
(`ScarletUserException`, still an `IllegalArgumentException`) for bad input, SQL syntax, and
schema mismatch
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ScarletException.scala:87`).
`ScarletFailure.unsupported` builds a `ScarletUnsupportedFailure`
(`ScarletUnsupportedException`, still an `IllegalArgumentException`) for an unsupported
statement, function, or plan shape (`ScarletException.scala:95`). The message text is not
inspected. A message that does not contain `not supported` is unsupported when the throw site
says so — `a recursive with must be union all`
(`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/SqlRecursive.scala:32`). A message
that contains that phrase is unsupported only because the throw site called `unsupported`.

## Typed-exception coverage by entry point

`ScarletUserFailure` and `ScarletUnsupportedFailure` (both still
`IllegalArgumentException`s, `ScarletException.scala:63-69`) are raised through
`ScarletFailure.user` / `ScarletFailure.unsupported` (`ScarletFailure.scala:11-25`), with the
message unchanged. Which entry points guarantee them, on `origin/main`:

| Entry point | Error kinds | Exception class |
| --- | --- | --- |
| CSV reader (`CsvReader`, `CsvScanner`) | header and record shape, unterminated quoted field, text after a closing quote, non-positive `numPartitions`/`chunkRows`/`sampleRows` | `ScarletUserFailure` |
| NDJSON reader (`NdjsonReader`, `NdjsonParser`, `NdjsonSchema`) | parse errors by line, schema and projection problems, non-positive `numPartitions`/`chunkRows` | `ScarletUserFailure` (parser wraps keep the cause) |
| Text writers (`CsvWriter`, `NdjsonWriter`) | a `NaN` or infinite value with no text form, bad CSV delimiter | `ScarletUserFailure` |
| JDBC (`Jdbc`) | read failures while pulling rows | `ScarletUserFailure` |
| SQL (`Sql`, `SqlConvert` and the binders) | bad input, syntax, schema mismatch; unsupported statement, function, or plan shape | `ScarletUserFailure` / `ScarletUnsupportedFailure` |
| Parquet metadata (`ParquetMeta`) | short or truncated file, bad magic, implausible footer length | plain `IllegalArgumentException` — not yet typed |
| Number parsing (`NumberCodecs`) | malformed or out-of-range numbers in CSV/NDJSON values | plain `IllegalArgumentException` — not yet typed |
| CAST (`WideCast`, `WideTryCast`) | bad text for a numeric, date, or boolean target | plain `IllegalArgumentException` — not yet typed |
| Date functions (`WideDate`) | out-of-range date or timestamp arithmetic | plain `IllegalArgumentException` — not yet typed |

"Not yet typed" means the failure is still a plain `IllegalArgumentException`; no date is
promised for the conversion. The CSV minimum-buffer check
(`CsvScanner.scala:31`) is an internal invariant and stays a `require`, and malformed field
values from `FieldConverter` (`'$value' is not true or false`, `not a number`) are still plain
`IllegalArgumentException`s.

## Retry behavior

`com.ewoodbury.scarlet.core.NonRetryable`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/NonRetryable.scala:9`) is a
public marker trait: a `RetryPolicy` never retries a failure carrying it, even when the exception
type is listed in `retryableExceptions`. The execution context names the permanent failures it
never retries — cancellation, a closed morsel pool, a columnar decline or closed-kernel refusal,
and a user `ClassCastException` from a kernel
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/QueryContext.scala:73-74`).
A host-owned retry loop around a Scarlet call should treat every type below that is `NonRetryable`
as permanent.

## Public types a host can catch by name

### `MemoryLimitExceededException`

`final class MemoryLimitExceededException(val limitBytes: Long, val observedBytes: Long)`
extends `IllegalArgumentException` with `NonRetryable`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/MemoryLimitExceededException.scala:10-14`).

Raised when a query whose `QueryOptions.memoryLimitBytes`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:31`) is set
reserves past the limit: the accounted working set would exceed it
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/MemoryAccount.scala:59`).
Any action running with such options can raise it. The message names the limit and the observed
bytes — `query memory limit exceeded: accounted working set is N bytes, limit is M bytes` — and
both numbers are public fields. Spill, when enabled, moves data out of the account and keeps the
query under the limit.

### `MorselPoolClosed`

`final class MorselPoolClosed extends RejectedExecutionException("morsel pool closed") with NonRetryable`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/NonRetryable.scala:12-14`).

Raised when work is submitted to or left running on a morsel pool that has been shut down. A pool
shutdown fails live dispatches with it and counts their latches down so a blocked `map` returns
instead of hanging (`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/MorselScheduler.scala:127-133`,
`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/MorselScheduler.scala:231-236`).
A host sees it when it installs and closes its own `MorselExecutor` — for example a custom
`ScarletRuntime.RuntimeComponents`
(`modules/scarlet-runtime/src/main/scala/com/ewoodbury/scarlet/runtime/ScarletRuntime.scala:54-71`) —
and then runs an action. Catch it as `MorselPoolClosed` or as the JDK
`java.util.concurrent.RejectedExecutionException`.

### `NonRetryable`

Public trait (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/NonRetryable.scala:9`).
A host can test a caught failure with `isInstanceOf[NonRetryable]` to classify it as permanent for
any retry loop the host runs around Scarlet calls.

### `java.util.concurrent.CancellationException`

A JDK type, so a host catches it by name. `CancellationToken.cancel()` fires it with the message
`query cancelled` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/CancellationToken.scala:27-28`).
Checkpoints throw the fired failure: `QueryContext.run` checks the token before the body and once
more after it, so a cancelled query produces no result
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/QueryContext.scala:315`,
`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/QueryContext.scala:329`),
and every morsel dispatch checkpoint does the same
(`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/MorselScheduler.scala:156`,
`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/MorselScheduler.scala:170`,
`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/MorselScheduler.scala:265`,
through `CancellationToken.checkCurrent` / `throwIfCancelled`,
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/CancellationToken.scala:50-54`,
`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/CancellationToken.scala:65-67`).
A token cancelled before the action starts fails the action before any work runs.

### `java.util.concurrent.TimeoutException`

The supertype a host catches. The failure itself, `QueryTimeoutException`, is `private` inside
`CancellationToken`: a `TimeoutException` with `NonRetryable` whose message is
`query timed out after Nms` (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/CancellationToken.scala:70-72`,
fired at `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/CancellationToken.scala:38`).
The query watchdog fires it when `QueryOptions.timeout`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:41`) elapses
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryWatchdog.scala:33`); a
context with a timeout and no explicit token attaches one so the checkpoints see it
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/QueryContext.scala:102-105`).

## Types a host cannot name but can still observe

These are `private[scarlet]` (or private nested): a host outside `com.ewoodbury.scarlet` cannot
reference them, but their supertypes are public, so a catch or an `isInstanceOf` on the supertype
observes them.

### `SpillFailure` and `SpillFileFailure` — observe as `ScarletResourceException`

A disk write or folder failure while spilling throws a private `SpillFailure`, which is an
`IOException`, a `ScarletResourceException`, and `NonRetryable`. A spill file that cannot be
opened or read because its folder or file disappeared throws a private `SpillFileFailure`, which is
an `IllegalArgumentException`, a `ScarletResourceException`, and `NonRetryable`. Both messages
name the spill folder or file and say how to choose another folder or turn spilling off. A query
that never spills does not create or check the spill folder. `MemoryLimitExceededException`,
`SpillLimitExceededException`, and a spill cap refusal also implement `ScarletResourceException`.

### `SpillHotKeyException` — observe as `IllegalArgumentException`

`private[scarlet] final class SpillHotKeyException(message: String) extends IllegalArgumentException(message) with NonRetryable`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/SpillHotKeyException.scala:4-6`).

Raised by the wide group spill when a single hot key's group cannot be split and the measures are
not mergable, with the message `spill cannot split hot key`
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/RowGroupSpill.scala`).
It is permanent: no retry changes the key distribution.

### `ClosedKernelRefusal` — observe as `RuntimeException`

`private[scarlet] final class ClosedKernelRefusal(val rows: Long, val bytes: Long, val budget: Long)`
extends `RuntimeException` with `NonRetryable`
(`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/ColumnarFallback.scala:28-32`).
The message is `N input rows (B bytes) exceed the X byte budget`; `rows`, `bytes`, and `budget` are
public fields of the class.

Raised when a closed-kernel group operator will not run an input in memory under the spill
budget — a spill-enabled group action whose batch is larger than the budget allows. It is not one
of the declines the row path can run, so the action fails instead of rerunning on rows, and a spill
file for an earlier piece may already have been deleted
(`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/ColumnarFallback.scala:19-27`).

### `ColumnarFallback` — internal; a host should never observe it

`private[scarlet] final class ColumnarFallback(message: String) extends RuntimeException(message, null, false, false) with NonRetryable`
(`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/ColumnarFallback.scala:15-17`).
It is a dedicated control exception for a shape the columnar path declines on purpose: the
planner's try-paths catch only this type and return `None` so the row path runs
(`modules/scarlet-columnar/src/main/scala/com/ewoodbury/scarlet/columnar/ColumnarFallback.scala:5-13`).
A user or kernel `ClassCastException` is not a decline and propagates to the host.

### `QueryTimeoutException` — observe as `TimeoutException`

Covered above: `private` inside `CancellationToken`
(`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/CancellationToken.scala:70-72`).

## Standard exceptions from public calls

### Argument validation — `IllegalArgumentException`

`require` checks refuse bad arguments at the call that makes them:

- `EngineConfig` construction validates every field — `spillFanIn must be >= 2, got X`,
  `threadPoolSize must be > 0, got X`, `columnarBatchSize must be > 0, got X`,
  `sortMaxSample must be > 0, got X`, `spillMaxFiles must be > 0, got X`,
  `spillMaxBytes must be > 0, got X`, and the rest
  (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/EngineConfig.scala:141-164`).
- `QueryOptions` construction validates the caps — `memoryLimitBytes must be > 0, got X`,
  `spillMaxFiles must be > 0, got X`, `spillMaxBytes must be > 0, got X`
  (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/QueryOptions.scala:47-52`).
- Every collection factory refuses a non-positive partition count — `Number of partitions must be positive.`
  (`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/DatasetSource.scala:12`,
  `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/DatasetSource.scala:112`).
- `limitColumns` refuses a negative count or skip — `limit must not be negative`,
  `offset must not be negative`
  (`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/Dataset.scala:195-196`).
- Group plans refuse duplicate or equal keys and measures — `group keys must be different columns`,
  `a second sum needs another column`, `a second string min needs another column`
  (`modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/GroupPlan.scala:17`,
  `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/GroupPlan.scala:28`,
  `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/GroupPlan.scala:51`,
  `modules/scarlet-api/src/main/scala/com/ewoodbury/scarlet/api/GroupPlan.scala:96`).
- Wide schemas and projections refuse empty, duplicate, or unknown columns — `a wide row needs at
  least one column`, `project needs a column`, `column names must be unique`,
  `column N outside width M`
  (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/internal/WideColumns.scala:97`,
  `:60`, `:63`, `:72`).
  A packed row that is shorter than its schema, and a scan whose batch columns or kinds disagree
  with the schema, throw the same messages as a `ScarletUserFailure`
  (`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/WidePack.scala:26`,
  `modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/TableScanRun.scala:141`).
- Public batch accessors refuse an out-of-range ordinal or a wrong-kind column — `column N outside
  width M`, `column N is KIND, expected X`
  (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ColumnarBatch.scala:109`,
  `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ColumnarBatch.scala:114`).

### SQL — `IllegalArgumentException`

- An empty statement is refused — `sql must not be empty`
  (`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/Sql.scala:35`,
  `modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/Sql.scala:65`,
  `modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/Sql.scala:94`).
- The statement set is closed: a `PlainSelect` or a `SetOperationList` converts, anything else
  throws `<SimpleName> is not supported`, naming the parser node
  (`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/SqlConvert.scala:82-86`,
  `modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/SqlConvert.scala:93-100`,
  `modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/SqlConvert.scala:727-728`).
- Unsupported aggregates and expressions name themselves — `distinct of X is not supported`,
  `X is not supported`
  (`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/SqlConvert.scala:251`,
  `modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/SqlConvert.scala:259`); subqueries
  are refused — `a nested subquery is not supported`, `a correlated subquery is not supported`
  (`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/MinMatch.scala:144`,
  `modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/MinMatch.scala:239`); decimal
  literals are validated — `a decimal literal is empty`, `a decimal exponent is not supported`,
  `decimal value does not fit precision P`
  (`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/DecimalLiteral.scala:17`,
  `modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/DecimalLiteral.scala:19`,
  `modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/DecimalLiteral.scala:58`).
- `Sql.explain` of a scalar statement — `explain does not compute a scalar`
  (`modules/scarlet-sql/src/main/scala/com/ewoodbury/scarlet/sql/SqlConvert.scala:104`).

### Batch iterators and cursors

- `next` on an exhausted iterator throws `NoSuchElementException` with `no more batches`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/internal/ChunkedBatches.scala:27`,
  `:32`; `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/internal/ParquetBatches.scala:48`,
  `:53`).
- `next` after `close` throws `IllegalStateException` with `the batch iterator is closed`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/internal/ChunkedBatches.scala:21`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/internal/ParquetBatches.scala:43`).
- A `ColumnarCursor` throws `NoSuchElementException` with `columnar cursor is closed` or
  `columnar cursor is exhausted`
  (`modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ColumnarCursor.scala:34`,
  `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/ColumnarCursor.scala:38`).

### scarlet-io (CSV and NDJSON)

- CSV parse errors are `IllegalArgumentException`s naming the line: `line N: record has X fields,
  the schema has Y` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:50-52`),
  `line N: record has more than X fields`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:66`),
  `line N: unterminated quoted field`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:88`),
  `line N: unexpected text after the closing quote`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:132`).
- A malformed value is refused with `'$value' is not true or false`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/FieldConverter.scala:82`) or
  `not a number` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/FieldConverter.scala:147`).
- Header and schema problems — `the header record is empty`, `the file has no header record to
  infer from`, and the inference refusals
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:149-164`); option
  validation refuses a non-positive `chunkRows` or `sampleRows`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:165`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvReader.scala:196`), and the
  scanner refuses a buffer under 16 bytes
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvScanner.scala:31`).
- Schemas and projections — `a schema needs at least one column`, `schema column names must be
  unique`, `a projection needs a column`, `projection names must be unique`,
  `projection column 'X' is not in the schema`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/ColumnBuilders.scala:221-229`,
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonSchema.scala:31`).
- NDJSON parse errors name the line — `line N: <message>`
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonParser.scala:287`, wrapped at
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonParser.scala:148` and
  `modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonParser.scala:165`).
- Writers refuse a `NaN` or infinite double/float — `row R, column C: a double value of X has no
  CSV form` (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/CsvWriter.scala:101-111`)
  and the same for JSON (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/NdjsonWriter.scala:81-91`).
- An `IOException` from the underlying stream propagates; a batch iterator closes itself when a
  parse fails, so a failed read never leaks the stream
  (`modules/scarlet-io/src/main/scala/com/ewoodbury/scarlet/io/internal/CsvBatches.scala:32-35`).

### scarlet-parquet

- DATE and TIMESTAMP are mapped, not refused: an INT32 DATE leaf becomes the `Date` kind and an
  INT64 TIMESTAMP in MILLIS or MICROS becomes the `Timestamp` kind
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:114-121`);
  a MILLIS value whose x1000 leaves the micros range is refused —
  `column 'X' is a TIMESTAMP of N millis, whose x1000 leaves the micros range`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ColumnBuffers.scala:78-80`).
- Refused types are refused by name, each an `IllegalArgumentException`
  (via `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:197-198`):
  `column 'X' is a TIMESTAMP(NANOS), which this reader does not map`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:122-123`),
  `column 'X' is a TIMESTAMP without a readable unit, which this reader does not map`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:124-127`),
  `column 'X' is FIXED_LEN_BYTE_ARRAY without a decimal annotation`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:146-147`),
  `column 'X' is BYTE_ARRAY without a UTF8 annotation`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:148-149`),
  and `column 'X' is the deprecated INT96 type`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFormat.scala:150-151`).
- Structural and truncated-file errors name the location — `the file ends inside a page header`,
  `the page header exceeds the read window`, `the file ends inside a page`, `v2 data pages are not
  supported` (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:117`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:120`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:125`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:133`),
  and the page, dictionary, and length refusals of the same reader
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:139`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:196`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetFileReader.scala:210`).
- The writer validates its options and collection — `rowGroupRows N must be positive`,
  `the collection's rows disagree on their schema`, `the collection has no schema`
  (`modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:34`,
  `modules/scarlet-parquet/src/main/scala/com/ewoodbury/scarlet/parquet/ParquetWriter.scala:47-59`).

## What hosts should catch

| Situation | What a public call throws | Catch |
| --- | --- | --- |
| Bad argument (conf, options, factory, plan, projection) | `IllegalArgumentException` from a `require` | `IllegalArgumentException` |
| Bad SQL (syntax, a missing column or table, a schema mismatch) | `ScarletUserFailure`, an `IllegalArgumentException` and a `ScarletUserException` | `IllegalArgumentException` or `ScarletUserException` |
| Unsupported SQL or plan shape | `ScarletUnsupportedFailure`, an `IllegalArgumentException` and a `ScarletUnsupportedException`. The throw site chooses this; the message need not contain `not supported` | `IllegalArgumentException` or `ScarletUnsupportedException` |
| Memory limit | `MemoryLimitExceededException` (an `IllegalArgumentException`) | `MemoryLimitExceededException` |
| Cancellation | `java.util.concurrent.CancellationException` | `CancellationException` |
| Timeout | private `QueryTimeoutException` (a `TimeoutException`) | `java.util.concurrent.TimeoutException` |
| Closed morsel pool | `MorselPoolClosed` (a `RejectedExecutionException`) | `MorselPoolClosed` or `RejectedExecutionException` |
| Hot-key spill | private `SpillHotKeyException` (an `IllegalArgumentException`) | `IllegalArgumentException` |
| Closed-kernel spill | private `ClosedKernelRefusal` (a `RuntimeException`) | `RuntimeException` |
| CSV/NDJSON/Parquet parse error | `IllegalArgumentException` naming the line or location | `IllegalArgumentException` |
| Refused Parquet type | `IllegalArgumentException` naming the type | `IllegalArgumentException` |
| Iterator or cursor misuse | `IllegalStateException` (closed), `NoSuchElementException` (exhausted) | those JDK types |
| Stream failure | `IOException` from the underlying stream | `IOException` |

A failure that is not in this table — a user function throwing, a planner bug, a JDK failure —
propagates as thrown, and a `ClassCastException` from a kernel is never retried
(`modules/scarlet-execution/src/main/scala/com/ewoodbury/scarlet/execution/QueryContext.scala:73-74`).
