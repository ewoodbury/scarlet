# Type coverage design: temporal, binary, and UUID types

Status: **design only**. Nothing here is implemented, and no proposal below is an API decision
presented as already made — undecided points are marked **OPEN**. Baseline: `origin/main`
`1219dfd5` (#988). Every code claim cites the file (and line) checked at that baseline.

Nested row and list/struct types are out of scope (see "Out of scope").

## 1. What exists today

### 1.1 The two kind enums and the cell type

- `enum ColumnKind` — `modules/scarlet-core/src/main/scala/com/ewoodbury/scarlet/core/WideSchema.scala:18-20`:
  `Int32, Int64, Float64, Bool, Utf8, Float32, Decimal(precision, scale)`. This is the public
  logical kind; `ColumnField(name, kind)` (`:23-27`) validates decimal precision/scale through
  `DecimalRules.check`.
- `enum Cell` — same file, lines 211-219 (doc comment `:210`): one cell of a wide row —
  `Int32(Int), Int64(Long), Float64(Double), Bool(Boolean), Utf8(String), Float32(Float),
  Decimal(precision, scale, Long), Null`. `WideRow(fields, cells)` (`:221`) pairs them.
  `Cell.Null` is "a clear validity bit, not a stored zero" (`:210`).
- `enum ColumnLiteral` — `WideSchema.scala:55-67`: scalar and in-list forms for Int32, Int64,
  Float64, Bool, Decimal, Utf8 — **no Float32 literal**. The file header (`:14`) states the rule:
  "Float32 compares are not in this set."
- The compare set is closed: `CompareOp.allows` (`WideSchema.scala:104-119`) admits only a numeric
  column against a same-kind constant (Gt/Ge/Lt/Le/Eq/Ne), Eq/Ne on bool, decimal against a decimal
  constant, Utf8 against a string literal (all ops incl. Like/Unlike), Eq against a same-kind list,
  and the absence compare (`Bool(false)` Ne on a non-bool column, `:118`). Everything else is
  refused (`case _ => false`). `CompareOp.apply` (`:148-200`) is an exhaustive triple match
  (op, literal, cell) per kind pair and throws for any other combination; `keep` (`:134`) /
  `matches` (`:142`) gate on validity and refuse what `apply` refuses.
- Schema agreement for joins is per-kind pair matching, not coercion: `Schema.sameKind`
  (`modules/scarlet-core/.../Schema.scala:26-38`) — decimal agreement includes precision and scale
  (`:8` doc: "Agreement is not a coercion"); the fallback returns `false` (`:38`), so an unlisted
  kind fails closed.

### 1.2 Column storage (columnar)

- Physical mirror: `private[scarlet] enum LogicalType` —
  `modules/scarlet-columnar/.../LogicalType.scala:4-6`: `Int32, Int64, Float64, Bool, Utf8Dict,
  Float32, Decimal(precision, scale)`. "Nested values are not in this set" (`:3`). Utf8 is stored
  dictionary-encoded (`Utf8Dict`).
- One sealed trait, seven implementations: `private[scarlet] sealed trait Column` —
  `modules/scarlet-columnar/.../Column.scala:17` (`logicalType`, `validity`, `length`), with
  `Int32Column` (`:44`, plus an outer-join `absence` bitmap), `Int64Column` (`:111`),
  `Float64Column` (`:173`), `Float32Column` (`:202`), `BoolColumn` (`:230`), `DictUtf8Column`
  (`:269`, int codes; code 0 is also the null code, so readers check validity before indexing the
  dictionary), `DecimalColumn` (`:420`).
- Null convention (`Column.scala:6-15` header): a null slot stores `0` and is gated by the validity
  bitmap; columns keep the arrays they are given and kernels allocate fresh columns for output.
- A published batch checks column type against schema at construction: `ColumnBatch`
  (`modules/scarlet-columnar/.../ColumnBatch.scala:7-28`) requires `column.logicalType == expected`
  per ordinal — a `Date` column that reused `Int32Column` would be indistinguishable here, which
  argues for dedicated column classes (see §2).
- Kind mapping at the batch boundary: `WideBatch.kindOfType`
  (`modules/scarlet-columnar/.../WideBatch.scala:139-146`) — exhaustive `LogicalType` →
  `ColumnKind` match (Utf8Dict → Utf8).

### 1.3 Spill encoding

- `private[columnar] object SpillLayout` — `modules/scarlet-columnar/.../SpillStore.scala:435`:
  magic `SCRSPILL`, writer `Version = 4` (`:440`), readers accept `accepts(version)` = 2, 3, or 4
  (`:503-505`).
- Column tags (`:448-458`): Int32=1, Int64=2, Utf8(→`Utf8Dict`)=3, Int64-with-absence-bitmap=4
  (since version 2), Float64=5, Float32=6, Bool=7 (these three since version 3, `FloatVersion`),
  Decimal=8 with precision in the next byte and scale in the byte after (since version 4,
  `DecimalVersion`).
- `SpillLayout.tag(logicalType)` (`:473-482`) is an **exhaustive** match on `LogicalType` — no
  wildcard. `SpillLayout.logicalType(tag, version)` (`:488-502`) decodes with version gating
  (Float/Bool need version >= 3; a decimal tag in an older file is refused) and throws
  `unknown spill column tag` for anything else.
- The file encodes its own precedence pattern for a new kind: Float32/Bool arrived as tags 5-7
  gated at version 3; Decimal arrived as tag 8 with a precision/scale payload gated at version 4.
  A temporal/binary/UUID design follows the same pattern: new tag numbers, a bumped `Version`, and
  `accepts` extended only when a writer emits them.

### 1.4 Kernel flow (core, columnar, execution)

Files mentioning `ColumnKind` in main sources: scarlet-sql 22, scarlet-execution 17, scarlet-core
16, scarlet-columnar 13, scarlet-parquet 4, scarlet-api 4, scarlet-io 2, scarlet-runtime 0.

- **Expressions and filters.** `ColumnExpr` (`modules/scarlet-core/.../ColumnExpr.scala`, 119
  mentions) is the expression ADT; decimal helpers `decimalPartner` (`:316-320`, exhaustive) and
  the `isDecimal`/`isFloat`/`rank`/`boolKind` gates (`:336-355`, wildcard) dispatch per kind.
  Filters run through `ColumnCompare` (§1.1) and the decimal compare rule
  `DecimalRules.compare` (`modules/scarlet-core/.../DecimalRules.scala:150-152`: align scales by
  max, `Long.compare` of aligned unscaled longs), consumed by `WideDecimal`
  (`modules/scarlet-columnar/.../WideDecimal.scala:48-66` compare, `:100-125` filter, `:132-154`
  oneOf).
- **Sort/ordering.** The sort key builder is per physical type — `WideOrder.sortKey`
  (`modules/scarlet-columnar/.../WideOrder.scala:480-500`): Int32/Int64 → `SortKey.Number`,
  Utf8Dict → `SortKey.Text`, Float64 → `SortKey.Real`, Decimal → `SortKey.Decimal`, `case other =>
  throw` (`:499-500`). The planner gate matches: `PhysicalPlanner.sortable`
  (`modules/scarlet-execution/.../PhysicalPlanner.scala:482-490`) admits Int32, Int64, Float64,
  Utf8, Decimal and refuses the rest (`case _ => false`) — **Float32 and Bool are not sortable
  today**. `requireSortable` (`WideOrder.scala:606`) enforces it at the kernel.
- **Group keys.** The list kernel's group-key gate — `GroupList.groupKey`
  (`modules/scarlet-core/.../GroupList.scala:85-91`): Int32, Int64, Utf8, Decimal, wildcard false.
  Decimal keys are normalized first: `DecimalRules.keyCell` (`DecimalRules.scala:171-173`) builds
  the canonical `Cell.Decimal(MaxPrecision, scale, value)` used at `GroupList.scala:59`/`:146`;
  identity is `DecimalRules.canonical`/`hash` (`:158-166`).
- **Join keys.** `WideLowering.joinKey` (`modules/scarlet-execution/.../WideLowering.scala:108-113`):
  Int32, Int64, Decimal only, wildcard false; `keysMatch` (`:80-92`) requires `Schema.sameKind` or
  any-two-decimals (`:119-122` delegates to `Schema.sameKind`). The SQL-side join gate matches:
  `SqlFrom.joinKey` (`modules/scarlet-sql/.../SqlFrom.scala:417-418`) admits Int32/Int64/Decimal.
  **Float32 and Bool are join keys nowhere.** Exchange partitioning follows the group set:
  `WideColumnExchange.partitionByKey` (`modules/scarlet-execution/.../WideColumnExchange.scala:80-94`)
  partitions Int32/Int64/Utf8/Decimal and throws otherwise (`:93-94`); single-key scatter falls
  back to row-hash for the rest (`:137-158`).
- **Aggregates.** The kind gates are exhaustive matches in `GroupShape`
  (`modules/scarlet-core/.../GroupShape.scala:161-186`: `groupKey`, `summed`, `comparable`,
  `presentKind`, `distinctKind`) and `WideAggregate` (`modules/scarlet-core/.../WideAggregate.scala:67-118`:
  `distinctKind`, `groupKey`, `summed`). SQL-side gates (`modules/scarlet-sql/.../SqlGroup.scala:177-203`):
  `sumKind` = Int32/Int64/Float32/Float64/Decimal (Utf8 explicit refusal `:182-183`),
  `extremeKind` adds Utf8, `distinctKind` = Int32/Int64/Utf8/Decimal, `presentKind` = presence of
  any kind; all wildcard-throw. `count(distinct)` is Int32/Int64/Utf8 only
  (`SqlConvert.scala:246-250`); `averageColumn` divides decimals at scale and casts everything
  else to Float64 (`SqlGroup.scala:525-536`).
- **Decimal is storage-parasitic in core, real in columnar.** Core storage has no decimal class:
  `DecimalInput` rides `WideInt64` with a `Decimal` field (`modules/scarlet-core/.../WideColumns.scala:505-514`);
  columnar has `DecimalColumn` (`Column.scala:420`) and its own kernels (`WideDecimal`,
  `DecimalHashJoin`, `HashExchange.partitionAllDecimal`). Both patterns are precedents for the
  new types (§2 marks which one each proposal follows).
- **Fusion codes.** `NarrowPipeline.code` (`modules/scarlet-columnar/.../NarrowPipeline.scala:215-222`)
  maps kinds to fusion codes I/L/D/B/F/M with `case _ => Other` (no fusion) — Utf8 lands in Other
  today; a new kind defaults to Other until given a code.

### 1.5 CSV and NDJSON (scarlet-io)

- CSV inference — `modules/scarlet-io/.../CsvReader.scala:172-179` (`kindOf`, over non-empty
  samples; header names `:147-155`, sampling `:156-161`): all values parse as int32 → `Int32`
  (`:175`); else all int64 → `Int64` (`:176`); else all `"true"`/`"false"` → `Bool` (`:177`,
  `isBool :188`); else all strict number shape → `Float64` (`:178`, `NumberCodecs.numberShape`
  `NumberCodecs.scala:19-40`); else `Utf8` (`:179`); a column with no present value is `Utf8`
  (`:174`). Inference **never produces `Float32` or `Decimal`** (`CsvReader.scala:22-23` doc: pass
  an explicit schema for those). There is no temporal/binary/UUID inference — a new kind would
  extend this ladder only if inference for it is decided (OPEN, §5).
- Explicit-schema reading (CSV and NDJSON share it) — `FieldConverter.projected`,
  `modules/scarlet-io/.../FieldConverter.scala:25-106`: **exhaustive match on `ColumnKind`, no
  wildcard** (arms `:27, :37, :47, :59, :71, :85, :96`), one builder+converter per kind; empty
  field = null for every kind (`:128-129`, doc `:8-9`); error text names line, column, and a
  64-char preview (`:132-143`). Builders: `ColumnBuilders.scala:24-163` (one per kind), wired by
  `Prepared.of` `:176-202`.
- NDJSON: schema is explicit, no inference (`NdjsonReader.scala:19-21` doc; plan
  `NdjsonSchema.scala:16-40` reuses `FieldConverter.projected` at `:37`). JSON value → kind
  dispatch in `NdjsonParser.scalarValue`, `modules/scarlet-io/.../NdjsonParser.scala:81-106`:
  `null` → absent (`:83-85`); `true`/`false` only for a `BoolBuilder` (`:86-91`, `:108-111`);
  strings only for `Utf8Builder` (`:92-96`); nested JSON refused (`:97-98`); numbers must pass
  `NumberCodecs.jsonNumberShape` (`NumberCodecs.scala:43-80`) then dispatch per builder
  (`:113-134`, wrong-builder refusal `:153-154`). Numeric errors name line and column
  (`NdjsonParser.scala:139-146`).
- Writing — exhaustive matches on `Cell`, no wildcard: `CsvWriter.csvCell`,
  `modules/scarlet-io/.../CsvWriter.scala:65-83` (Null → `""` `:72`; non-finite floats refused
  `:85-95`); `NdjsonWriter.jsonCell`, `modules/scarlet-io/.../NdjsonWriter.scala:48-61` (Null →
  `null` `:50`; non-finite refused `:63-73`).

### 1.6 Parquet (scarlet-parquet)

- The reader refuses temporal columns by name — `modules/scarlet-parquet/.../ParquetReader.scala:14-21`
  header, key sentence `:16-18`: "It reads uncompressed files with PLAIN or RLE_DICTIONARY values
  and v1 data pages; compressed files, v2 pages, dictionary-encoded files with other encodings,
  nested schemas, and DATE, TIMESTAMP, or INT96 columns are refused by name."
- Physical → `ColumnKind` mapping — `ParquetFormat.LeafSchema.kind`,
  `modules/scarlet-parquet/.../ParquetFormat.scala:103-135`: `BOOLEAN` → `Bool` (`:105`);
  `INT32`+DATE converted/logical → **refused** "is a DATE, which this reader does not map"
  (`:106-107`); `INT64`+TIMESTAMP_MILLIS/MICROS or LogicalTimestamp → **refused** "is a TIMESTAMP,
  which this reader does not map" (`:108-110`); `INT32` (converted None|Int8|Int16|Int32) →
  `Int32` (`:111-116`); `INT64` → `Int64` (`:117-118`); `FLOAT` → `Float32` (`:119`); `DOUBLE` →
  `Float64` (`:120`); `BYTE_ARRAY`+UTF8/LogicalString → `Utf8` (`:121-122`); DECIMAL on
  INT32/INT64/FIXED → `decimal()` (`:123-128`, validation `:137-168`). Refusals: FIXED without
  decimal (`:129-130`), `BYTE_ARRAY` without UTF8 (`:131-132`), INT96 (`:133-134`), catch-all
  "unsupported type" (`:135`, wildcard). The refusal arms at `:106-110` (DATE, TIMESTAMP) and
  `:129-132` (FIXED, bare BYTE_ARRAY) are exactly where UUID, binary, and the temporal types would
  land.
- Decoded encodings/physical types — `ParquetFileReader.scala`: PLAIN values `:218-233`,
  `decodeOne` `:285-316` (INT32/INT64/DOUBLE/FLOAT/BOOLEAN bit-packed/BYTE_ARRAY/FIXED for
  decimals); RLE_DICTIONARY `:234-270`; other encodings refused `:271-275`; v2 pages refused
  `:127-128`; compression refused `:37-41`; nested schema refused (`ParquetMeta.scala:136-142`).
- Writer — all seven kinds writable — `ParquetWriter.writeColumnChunk`,
  `modules/scarlet-parquet/.../ParquetWriter.scala:104-145`: **exhaustive match on `ColumnKind`,
  no wildcard** (Utf8 byte-wise bounds `:343-358`; Decimal physical via
  `ParquetFormat.decimalPhysical` `ParquetFormat.scala:74-79`: INT32 if precision ≤ 9 else INT64,
  > 18 refused); `physicalOf` `:371-378` **exhaustive**; footer annotations `:213-232` (Utf8 →
  ConvertedUtf8+LogicalString `:219-221`, Decimal → LogicalDecimal `:222-229`, others bare `:230`);
  cell validation `checkCell` `:380-396` (pair match, wildcard refusal). Reader-side buffers per
  kind: `ColumnBuffers.scala:115-123` **exhaustive** (decimal rides a long buffer);
  `ParquetReader.describe` `:104-111` **exhaustive** (error text only).

### 1.7 SQL (scarlet-sql)

- SQL type names exist only in CAST — `SqlCast.kindOf`, `modules/scarlet-sql/.../SqlCast.scala:45-58`:
  `varchar|text|string|character varying` → `Utf8` (`:51`); `int|integer|int4|int32|signed` →
  `Int32` (`:52`); `bigint|int8|int64|long` → `Int64` (`:53`); `real|float4|float` → `Float32`
  (`:54`); `double|float8|double precision` → `Float64` (`:55`); `decimal|numeric|dec(p[, s])` →
  `Decimal` (`:56-57`, `:60-66`). **No BOOLEAN target and no DATE/TIME/TIMESTAMP names** —
  everything else is unsupported (`:35`). The CAST allow matrix is `SqlCast.allowed` `:68-82`
  (wildcard false at `:82`).
- Temporal today is a literal-folding convention over numeric columns, not kinds —
  `SqlDate.scala:23-31`: `'YYYY-MM-DD'` becomes `ColumnLiteral.Int32(day)` beside an Int32 column
  or `Int64(midnight seconds)` beside an Int64 (`forKind :55-59`); a timestamp literal becomes
  `ColumnLiteral.Int64(epoch)` only (`:28-31`); interval stepping `:121-144`; parse via `DateRule`
  `:97-105`. `SqlCast.bind` folds temporal literals before column casts (`:28-29`).
- Literals — `SqlExpr.typedLiteral`, `modules/scarlet-sql/.../SqlExpr.scala:223-244` maps SQL
  literals onto a target kind (date-shaped strings fall through to `SqlDate.literal` `:240-244`);
  `literalFor` `:246-255` covers Int32/Int64/Float64/Decimal with a wildcard throw (`:255`);
  bare integers become `Int32` if they fit else `Int64` (`:257-259`); fractional tokens parse to
  scaled decimals (`:282-284`). `SqlBind` itself does no literal mapping — it reads
  `ScarletConf.get.optimize` at `SqlBind.scala:22`/`:37` to decide whether to optimize.
- Kind gates in SQL: `count(distinct)` on Int32/Int64/Utf8 only (`SqlConvert.scala:246-250`);
  sums on Int32/Int64 (`:266-272`); group keys Int32/Int64/Utf8/Decimal (`:439`, `:456`);
  arithmetic leaves Int32/Int64 only (`:480`); the `SqlGroup` gates of §1.4; correlation keys
  int/long/decimal of identical precision+scale (`SqlCorrelate.scala:221-229`); the join gate of
  §1.4; BETWEEN bound classification (`SqlBetween.scala:276-305`, Date bounds on Int32/Int64
  columns only `:301-305`). Date-part extraction today works on the numeric convention: `extract`
  year..isoyear on Int32/Int64 (`SqlExpr.scala:100-102`), `minute` on Int64 (`:113-115`),
  `date_trunc('minute', …)` on Int64 (`:176-178`).
- Exhaustive sites a new kind must enter: `SqlScalar.sampleOf`
  (`modules/scarlet-sql/.../SqlScalar.scala:110-118`); `SqlIn.refusedNumber`/`membership`
  (`SqlIn.scala:253-256`, `:266-276` — Float32 throws "Eq on Float32 is not supported"
  `:275-276`); `MinMatch.summed`/`extremum`/`numeric` (`MinMatch.scala:319-334`).

### 1.8 Public columnar batch API (scarlet-core)

- `ColumnarBatch` — `modules/scarlet-core/.../ColumnarBatch.scala`: `fields` (`:19`), `length`
  (`:22`), typed accessors dispatched on the sealed `WideColumn` subtype, not on `ColumnKind`:
  `ints` (`:33-35`), `longs` (`:41-43` — Decimal columns also return unscaled `Long` here, doc
  `:12-13`, `:38-39`), `doubles` (`:48-50`), `floats` (`:55-57`), `bools` (`:62-64`), `strings`
  (`:69-71`); mismatch refusal `:92-95`; `presence` `:77-83` is an **exhaustive match on the six
  sealed `WideColumn` subtypes, no wildcard**. `fromRows` `:102-121` builds via
  `WideInput.ofCells`.
- `WideColumn` hierarchy — `modules/scarlet-core/.../WideColumns.scala:517-650`: sealed trait
  `:517-523`, `WideInt32` `:525`, `WideInt64` `:552` (its `cell()` `:559-564` maps a `Decimal`
  field kind to `Cell.Decimal`, wildcard to `Cell.Int64`), `WideFloat64` `:580`, `WideBool` `:604`,
  `WideUtf8` `:627` (`Array[String]` + `Array[Boolean]` present flags), `WideFloat32` `:650`;
  `WideInput.ofCells` `:93-123` is an **exhaustive match on `ColumnKind`, no wildcard**, with
  per-kind cell pickers `:125-151`; decimal storage rides `WideInt64` with a `Decimal` field
  (`DecimalInput` `:505-514`). Pair-array storage types already exist in core:
  `IntPairArrays.scala`, `LongPairArrays.scala`.
- `ColumnarCursor` — `modules/scarlet-core/.../ColumnarCursor.scala:12`:
  `trait ColumnarCursor extends Iterator[ColumnarBatch] with AutoCloseable` — no kind dispatch;
  nothing to change here for new kinds.

### 1.9 Compile-breaking exhaustive matches (the insertion list)

Adding one `ColumnKind` case fails compilation at these sites (each verified by reading the file):

| # | Site | Match |
| --: | --- | --- |
| 1 | `FieldConverter.scala:26-106` (io) | `projected` — kind → builder/converter |
| 2 | `ColumnBuffers.scala:116-123` (parquet) | `ColumnBuffer.of` |
| 3 | `ParquetReader.scala:104-111` (parquet) | `describe` |
| 4 | `ParquetWriter.scala:104-145` (parquet) | `writeColumnChunk` |
| 5 | `ParquetWriter.scala:371-378` (parquet) | `physicalOf` |
| 6 | `WideColumns.scala:93-123` (core) | `WideInput.ofCells` |
| 7 | `GroupShape.scala:161-186` (core) | `groupKey`, `summed`, `comparable`, `presentKind`, `distinctKind` (5 matches) |
| 8 | `WideAggregate.scala:67-118` (core) | `distinctKind`, `groupKey`, `summed` (3 matches) |
| 9 | `ColumnExpr.scala:316-320` (core) | `decimalPartner` |
| 10 | `SqlScalar.scala:110-118` (sql) | `sampleOf` |
| 11 | `SqlIn.scala:253-276` (sql) | `refusedNumber`, `membership` |
| 12 | `MinMatch.scala:319-334` (sql) | `summed`, `extremum`, `numeric` |
| 13 | `WideCase.scala:27-35` (columnar) | `column` |
| 14 | `WideJoin.scala:401-410` (columnar) | `emptyColumn` |
| 15 | `WideOrderSpill.scala:310-320` (execution) | `schemaOf` — kind → `LogicalType` |
| 16 | `WideBatch.scala:139-146` (columnar) | `kindOfType` — `LogicalType` → kind |
| 17 | `WideExpr.scala:395-402` (columnar) | `kindOf` — `LogicalType` → kind |

Adding one `Cell` case fails at **3 sites**: `CsvWriter.csvCell` (`:71-83`), `NdjsonWriter.jsonCell`
(`:49-61`), `BatchFold.literalOf` (`BatchFold.scala:101-109` — the only fully exhaustive `Cell`
match in the compute kernels). Adding `ColumnLiteral` cases fails at `ColumnLiteral.kind`
(`WideSchema.scala:69-83`), `BatchFold.present` (`:83-99`), `WideMembers.accepts`/`filter`
(`WideMembers.scala:13-37`), and `WideExpr.literal` (`WideExpr.scala:201-218`). Adding a
`WideColumn` subtype fails at `ColumnarBatch.presence` (`:77-83`) and `WideBatch.encodeColumn`
(`WideBatch.scala:89-109`); adding a columnar `Column` subtype fails at `WideJoin.absent`
(`WideJoin.scala:354-370`) and the `SpillLayout.tag`/encode paths of §1.3.

Roughly 30 further sites are wildcard-with-throw or wildcard-refuse. Two behaviors matter for the
design: **fail-closed** gates return false/Other, so an un-updated site refuses a new kind rather
than corrupting data — `Schema.sameKind` (`Schema.scala:26-38`), `ColumnCompare.allows`
(`WideSchema.scala:104-119`), `GroupList.groupKey` (`:85-91`), `WideLowering.joinKey`
(`:108-113`), `PhysicalPlanner.sortable` (`:482-490`), `NarrowPipeline.code` (`:215-222`);
and **fail-loud** gates throw, so an un-updated kernel fails visibly — `WideOrder.sortKey`
(`:480-500`), `WideColumnExchange.partitionByKey` (`:93-94`), the `GroupList`/`WindowFn`/
`DecimalRules` measure folds, `SqlExpr.literalFor` (`:255`), the `SqlGroup`/`SqlConvert`/
`SqlCorrelate` kind gates, `WideDistinct`/`WideGroup`/`WideGroupPair` family gates.

## 2. Per-type proposals

Common to all five: **null handling** follows the existing convention — a null slot stores the
zero of its storage type and is gated by the validity bitmap (`Column.scala:6-15`); all five are
nullable, since `ColumnField` carries no nullability flag today (`WideSchema.scala:23-27`). Each
type needs, at minimum: a `ColumnKind` case, a `Cell` case, a `ColumnLiteral` case (scalar form;
in-list form only where Eq-in-list is supported), a `LogicalType` case, a columnar `Column` class,
a core `WideColumn` class + `WideInput` builder, entries at every §1.9 site, and the §1.3 spill
tag. The proposals below say what each type adds beyond that minimum.

### 2.1 DATE — propose: days from epoch as Int32

- **Representation:** days since 1970-01-01 (Parquet's DATE epoch and `SqlDate`'s existing
  `'YYYY-MM-DD'` → `ColumnLiteral.Int32(day)` convention, `SqlDate.scala:23-31`, `:55-59`, agree).
  Int32 covers roughly ±5.9M years, far beyond any use.
- **Storage:** dedicated `WideDate` (Array[Int] + present flags, the `WideUtf8` shape,
  `WideColumns.scala:627-631`) and `DateColumn` (Int32 storage without the join-absence bitmap).
  The parasitic alternative (ride `WideInt32`/`Int32Column` with a `Date` field, as Decimal rides
  `WideInt64`, `WideColumns.scala:505-514`) is rejected for the columnar side because
  `ColumnBatch`'s construction check compares `column.logicalType` against the schema
  (`ColumnBatch.scala:19-24`) — a reused `Int32Column` would make a Date column indistinguishable
  at the batch level. **OPEN:** whether core storage rides `WideInt32` (Decimal precedent, fewer
  classes) or gets `WideDate` (uniformity with the accessors).
- **Comparison/ordering:** ordered, in the numeric family — `SortKey.Number` treatment in
  `WideOrder.sortKey` (`:480-500`); `ColumnCompare.allows` gains Date/`ColumnLiteral.Date` arms
  for Gt/Ge/Lt/Le/Eq/Ne (no Like/Unlike, which stay Utf8-only, `WideSchema.scala:104-119`).
- **Group/join keys:** groupable (`GroupList.groupKey` `:85-91` arm; key cell = the day count)
  and joinable (`WideLowering.joinKey` `:108-113` arm) — both reuse the existing long/int key
  hash paths. Exchange partitioning reuses the Int32 path (`WideColumnExchange.scala:80-94`).
- **Aggregates:** count (any), min/max (ordered set, `extremeKind` arms); no sum/avg.
- **Spill:** new tag (propose 9) at a bumped writer version, following the Float/Bool-at-v3 and
  Decimal-at-v4 precedent (`SpillStore.scala:441-458`, `:503-505`); Int32-based encoding reuses
  the Int32Tag write path.
- **Text:** `YYYY-MM-DD` (ISO-8601 date) — the form `DateRule` already parses
  (`SqlDate.scala:97-105`). CSV writer arm in `csvCell` (`CsvWriter.scala:65-83`); NDJSON writer
  arm in `jsonCell` (`NdjsonWriter.scala:48-61`) as a JSON **string** (JSON has no date type).
  Reader arms in `FieldConverter.projected` (`:25-106`) parsing via the `DateRule` grammar.
  **Propose no CSV inference for DATE** — explicit schema only, the `Float32`/`Decimal` precedent
  (`CsvReader.scala:22-23`); inference for temporal is an OPEN question (§5).
- **Parquet:** read the currently refused `INT32`+DATE arm (`ParquetFormat.scala:106-107`) →
  `Date`; write `INT32` physical with the DATE converted/logical annotation (the writer's
  `footerOf` annotation pattern, `ParquetWriter.scala:213-232`). Same epoch, no conversion.
- **SQL:** `CAST(... AS DATE)` target name (`SqlCast.kindOf` `:45-58`); date-shaped literals
  beside a Date column become `ColumnLiteral.Date` (the `SqlExpr.typedLiteral` fall-through at
  `:240-244` changes from `SqlDate.literal` to the Date literal); `extract` year/month/day and
  `date_trunc` day-level parts move from the Int32/Int64 convention (`SqlExpr.scala:100-102`,
  `:176-178`) onto the kind. The `SqlDate` folding stays for the numeric columns it serves today
  (static facade unchanged is a standing constraint of this codebase's assignments).

### 2.2 TIME — propose: micros from midnight as Int64

- **Representation:** microseconds since midnight, 0..86_399_999_999 — fits Int64 with room; no
  date component, so no epoch ambiguity.
- **Storage:** `WideTime`/`TimeColumn` over Int64 (same reasoning as DATE for the dedicated
  classes; **OPEN:** ride vs dedicated, same question as §2.1).
- **Comparison/ordering:** ordered, numeric family (as DATE).
- **Group/join:** groupable and joinable via the existing Int64 key paths — same stage as the
  other temporal types.
- **Aggregates:** count, min/max; no sum/avg.
- **Spill:** new tag (propose 10) at the bumped version; Int64-based encoding reuses the Int64Tag
  path.
- **Text:** `HH:MM:SS[.ffffff]` (fractional part optional, fixed at 6 digits on write —
  **OPEN:** trailing-zero trimming policy on write; propose fixed-width for round-trip
  simplicity). NDJSON: JSON string. Reader arm in `FieldConverter.projected`.
- **Parquet:** Parquet defines a TIME logical type (INT32 millis / INT64 micros, no zone), but
  this reader's constant set carries no TIME constants (`ParquetFormat.scala:15-68`). **OPEN:**
  propose reading `INT64`+TIME_MICROS only and refusing millis with a named message (the
  DATE/TIMESTAMP refusal style, `:106-110`), or refusing TIME entirely in the first stage;
  writing `INT64`+TIME_MICROS. Marked undecided because it extends the hand-rolled constant set.
- **SQL:** `CAST(... AS TIME)`; no literal-folding precedent exists for bare times (`SqlDate`
  covers dates/timestamps only, `SqlDate.scala:23-31`) — **OPEN:** the literal syntax
  (`TIME 'HH:MM:SS'` vs a bare quoted string beside a Time column); propose the bare quoted string
  beside a Time column, mirroring how `'YYYY-MM-DD'` behaves today.

### 2.3 TIMESTAMP — propose: micros from epoch as Int64, no zone first

- **Representation:** microseconds since 1970-01-01T00:00:00, Int64 (±292 years — **OPEN:**
  whether that range is enough or whether the design should note a wider-epoch escape hatch;
  propose noting it, not solving it).
- **Zone:** propose **no zone** for the first temporal stage (`Timestamp`). A zoned variant
  (`TimestampTz`) needs a zone database and DST rules that nothing in the tree provides today;
  deferred to §5 open questions. The design decision recorded here: zone-less first, because the
  existing literal convention is already zone-less (`SqlDate.scala:28-31`: timestamp literal →
  `ColumnLiteral.Int64(epoch)` only).
- **Storage:** `WideTimestamp`/`TimestampColumn` over Int64 (same OPEN as §2.1/§2.2).
- **Comparison/ordering:** ordered, numeric family. Equality across zones is out of scope with
  the zone-less choice.
- **Group/join:** groupable and joinable via the Int64 key paths.
- **Aggregates:** count, min/max; `date_trunc`/`minute`/`extract` migrate from the Int64 gates
  (`SqlExpr.scala:113-115`, `:176-178`) onto the kind.
- **Spill:** new tag (propose 11) at the bumped version; Int64-based.
- **Text:** ISO-8601 `YYYY-MM-DDTHH:MM:SS[.ffffff]`; NDJSON: JSON string. Reader arm in
  `FieldConverter.projected`.
- **Parquet:** read the currently refused `INT64`+TIMESTAMP arm (`ParquetFormat.scala:108-110`).
  **OPEN:** the arm covers TIMESTAMP_MILLIS and TIMESTAMP_MICROS — propose mapping MICROS natively
  and MILLIS with an explicit ×1000 conversion (lossless), or refusing MILLIS by name in the
  first stage; both keep the refusal-message style. Write `INT64`+TIMESTAMP_MICROS. Note the
  existing `SqlDate` epoch convention is **seconds** (`SqlDate.scala:28-31`) while this proposal
  is micros — the new kind does not change the old convention (static facade unchanged), but the
  unit difference is recorded here so the implementation does not conflate them.
- **SQL:** `CAST(... AS TIMESTAMP)`; timestamp literals beside a Timestamp column become
  `ColumnLiteral.Timestamp` (the `:240-244` fall-through).

### 2.4 BINARY — propose: byte arrays, equality only

- **Representation:** a byte array per cell. No ordering proposed in the first design (equality
  and membership only) — lexicographic ordering is **OPEN** (§5), because ordering implies a
  collation question (unsigned vs signed bytes) the codebase has no precedent for.
- **Storage:** core `WideBinary` (`Array[Array[Byte]]` + present flags, the `WideUtf8` shape,
  `WideColumns.scala:627-631`); columnar `BinaryColumn` with an offsets+bytes layout — the
  dictionary encoding of `DictUtf8Column` (`Column.scala:269`) does not fit binary (no code
  domain), so this is a new spill/encode path, not a reuse (§1.3 note below).
- **Comparison:** Eq/Ne and Eq-in-list only — `ColumnCompare.allows` arms without Like/Unlike and
  without the ordered ops; `SqlIn.membership` (`SqlIn.scala:266-276`) gains a Binary arm.
- **Group/join:** **OPEN** whether binary gets group/join key support in the first design — the
  key paths today are long/int/utf8/decimal (`GroupList.groupKey` `:85-91`,
  `WideLowering.joinKey` `:108-113`); a byte-array key needs a new hash (propose: bytes hash into
  the existing key-cell machinery only if join support is in scope; otherwise equality filters
  only, which need no key path).
- **Aggregates:** count only (min/max only if ordering is decided).
- **Spill:** new tag (propose 12) at the bumped version with a raw bytes encoding (offsets+length
  per row) — the Utf8Dict path spills dictionary codes as Int32 (`SpillStore.scala:26-28`), which
  binary cannot use.
- **Text:** **OPEN:** base64 (proposed — compact, standard, round-trips) vs hex. CSV and NDJSON
  both write the chosen form as a string (`csvCell`/`jsonCell` arms); reader arms in
  `FieldConverter.projected` decode it. NDJSON: JSON string.
- **Parquet:** read the currently refused bare `BYTE_ARRAY` arm (`ParquetFormat.scala:131-132`) →
  `Binary` (the UTF8 arms at `:121-122` keep priority, so the refusal arm only fires for
  non-UTF8-converted byte arrays); write `BYTE_ARRAY` with no converted/logical annotation (the
  `footerOf` bare-kinds pattern, `ParquetWriter.scala:230`).
- **SQL:** `CAST(... AS BINARY)` (and `BYTEA` as an alias — **OPEN**, propose both names). No
  string→binary literal casting in the first design (**OPEN**: whether a Utf8 column may CAST to
  Binary via the text form; propose refusing, since the text form is a scarlet convention, not a
  Parquet/SQL one).

### 2.5 UUID — propose: two Int64s (most/least significant bits)

- **Representation:** 128 bits as two Int64s — the JDK `java.util.UUID` split — which lets core
  storage ride the existing pair-array types (`LongPairArrays.scala` exists in core; the
  Decimal-rides-`WideInt64` precedent is `WideColumns.scala:505-514`).
- **Storage:** core `WideUuid` over `LongPairArrays` (the parasitic pattern) or a dedicated class
  — **OPEN**, same question as §2.1; columnar `UuidColumn` with two long arrays (dedicated, for
  the `ColumnBatch` schema-check reason above).
- **Comparison:** Eq/Ne and Eq-in-list only in the first design; ordering (lexicographic by
  msb, then unsigned lsb) is **OPEN** (§5) — propose deferring, since UUID ordering has no
  temporal meaning and the key paths would need a new comparator.
- **Group/join:** same OPEN as BINARY — equality filters first; join/group keys need the new
  128-bit key hash (propose: msb/lsb pair hash only if in scope).
- **Aggregates:** count only.
- **Spill:** new tag (propose 13) at the bumped version; two-long payload per row (the Decimal
  tag's multi-byte payload pattern, `SpillStore.scala:457-458`, is the precedent for a
  non-single-word tag).
- **Text:** canonical 8-4-4-4-12 lowercase hex (the JDK `toString` form); NDJSON: JSON string.
  Reader arm in `FieldConverter.projected` validating the canonical form (propose: strict —
  refuse malformed, the `NumberCodecs` strictness precedent, `NumberCodecs.scala:19-40`).
- **Parquet:** read the currently refused FIXED-without-decimal arm (`ParquetFormat.scala:129-130`)
  → `Uuid` when the length is 16 (the FIXED decode path exists for decimals,
  `ParquetFileReader.scala:308-312`); write `FIXED(16)` with no logical annotation (Parquet has
  no UUID logical type).
- **SQL:** `CAST(... AS UUID)`; a quoted canonical-hex literal beside a Uuid column becomes
  `ColumnLiteral.Uuid` (the `SqlExpr.typedLiteral` string fall-through, `:240-244`, gains the
  Uuid case — **OPEN:** whether to validate hex-ness at bind time or at cast time; propose bind
  time, refusing malformed literals like the number codecs do).

## 3. Compatibility impact (per `docs/BINARY-COMPATIBILITY.md`)

- **Adding an enum case to public `ColumnKind`/`Cell` is a source break for exhaustive external
  matches** (`docs/BINARY-COMPATIBILITY.md`, "Rules for case classes, enums, and sealed traits":
  adding a case breaks exhaustive external matches). Nothing is published yet ("Nothing is
  published yet" — the policy takes effect at the first `0.1.0` release), so within 0.1.x the
  addition lands under the minor-release rules with a `CHANGELOG.md` entry; deprecation-before-
  removal does not apply (this is an addition, not a removal).
- **The design limits the break in four ways:**
  1. The §1.9 insertion list is compiler-enforced: every exhaustive site in the project fails to
     compile at once, so no internal site can be missed. The first implementation PR touches all
     of them deliberately.
  2. The closed compare set stays closed: `ColumnCompare.allows` fails closed
     (`WideSchema.scala:104-119`) — a new kind is refused by every existing comparison until an
     explicit arm is added, so existing-kind behavior cannot change by accident.
  3. The fail-closed gates (§1.9: `Schema.sameKind`, `GroupList.groupKey`, `WideLowering.joinKey`,
     `PhysicalPlanner.sortable`, `NarrowPipeline.code`) refuse or degrade an un-updated new kind
     instead of misrouting it, so the staged order (§4) is safe: a stage that lands storage before
     kernels yields refusals, never wrong results.
  4. The fail-loud gates (`WideOrder.sortKey:480-500`, `WideColumnExchange:93-94`, the measure
     folds) throw with the kind named, so any missed kernel fails visibly in tests.
- **External consumers:** a new `ColumnKind`/`Cell`/`ColumnLiteral` case breaks exhaustive external
  matches at source (not binary — the enum ABI grows additively; `javap -public` per
  `docs/BINARY-COMPATIBILITY.md` shows the added cases). The `CHANGELOG.md` entry for the release
  that adds them names the new cases and the minor bump.
- **Spill files:** new tags require the version bump and `accepts` update of §1.3 — old readers
  refuse new files by version (the version-gating precedent, `SpillStore.scala:488-505`), which is
  the safe direction (refuse, not misread).

## 4. Staged order (proposal)

1. **Stage 1 — DATE and TIMESTAMP.** The two types with the strongest existing conventions:
   `SqlDate` already folds both onto Int32/Int64 (`SqlDate.scala:23-31`), Parquet already names
   their refusal arms (`ParquetFormat.scala:106-110`), and both are ordered numeric-family types
   that reuse `SortKey.Number`, the long/int key hashes, and the Int32/Int64 spill paths. Within
   the stage: enums + storage + the §1.9 sites first (compiler-forced), then sort/group/join,
   then io and Parquet, then SQL, then the spill tag last (file-format changes are the riskiest
   and isolate best).
2. **Stage 2 — TIME, BINARY, UUID.** TIME reuses the temporal machinery (Int64, ordered) and only
   adds the Parquet TIME question (§2.2 OPEN). BINARY and UUID need new encodings (raw bytes
   spill, pair-array keys) and carry the ordering/key OPENs — they land after the temporal path
   is proven, equality-first.
3. **Stage 3 — open items.** `TimestampTz`, BINARY/UUID ordering and join/group keys, Parquet
   TIME/millis decisions, CSV inference decisions — each gated on resolving its §5 question.

## 5. Open questions

- **OPEN — zone handling:** `TimestampTz` (with zone) is deferred; it needs a zone database and
  DST rules the tree does not provide. Decide whether 0.1.x ever carries a zone, or documents
  zone-less as the contract.
- **OPEN — Parquet TIMESTAMP unit:** map TIMESTAMP_MILLIS with ×1000 conversion, or refuse it by
  name in the first stage (§2.3).
- **OPEN — Parquet TIME support:** the reader's constant set has no TIME constants; support
  INT64+TIME_MICROS only, or refuse TIME entirely first (§2.2).
- **OPEN — TIMESTAMP epoch unit vs the `SqlDate` convention:** the proposal is micros; the
  existing `SqlDate` timestamp literal is epoch seconds (`SqlDate.scala:28-31`). The old
  convention is unchanged (static facade), but the unit difference must not be conflated.
- **OPEN — BINARY text form:** base64 (proposed) vs hex; and whether CSV can round-trip it at
  all (a CSV column is text; base64 makes it round-trippable, hex is wider).
- **OPEN — UUID ordering:** lexicographic by (msb, unsigned lsb) or equality-only (§2.5).
- **OPEN — BINARY/UUID group and join keys:** equality filters only in the first design, or the
  new key hashes land with them (§2.4/§2.5).
- **OPEN — core storage: parasitic vs dedicated:** ride existing `Wide*` classes with a kind
  field (Decimal precedent, `WideColumns.scala:505-514`) or add one `Wide*` class per type
  (uniformity with the `ColumnarBatch` accessors, `ColumnarBatch.scala:33-71`).
- **OPEN — CSV inference for the new types:** propose none (explicit schema only, the
  `Float32`/`Decimal` precedent, `CsvReader.scala:22-23`); inference would extend the
  `kindOf` ladder (`:172-179`) and risks misreading date-shaped strings as numbers.
- **OPEN — `Cell` value shape:** boxed value classes (`Cell.Date(days: Int)`) vs primitives —
  an API-shape decision for the first implementation PR.
- **OPEN — CAST matrix entries:** which new casts are allowed (`SqlCast.allowed` `:68-82` grows;
  propose: text→temporal/binary/uuid via parse refused at first, temporal↔temporal allowed,
  numeric↔temporal refused).

## 6. Out of scope

Nested row and list/struct types: out of scope here — `LogicalType`'s header already states "Nested
values are not in this set" (`LogicalType.scala:3`), and `WideSchema`'s header states "There is no
nested row and no array column" (`WideSchema.scala:8`). Adding them would change `Cell`,
`ColumnBatch`, and every kernel at once; this document stays with the five flat types.