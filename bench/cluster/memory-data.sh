#!/bin/sh
# Generate TPC-H as eight uncompressed Parquet files, plus the query text and
# a Scarlet schema. SCALE=10 is the existing SF10 set. SCALE=100 writes SF100
# under /data, in ten dbgen steps so one step stays small, and refuses to
# start unless 200 GiB is free. Runs on the host, pinned to CPUs 0-7.
# Does not copy onto the benchmark disk unless COPY_TO_BENCH=1 and no bench pod
# exists. DRY_RUN=1 prints the plan and does not call DuckDB.
set -eu

SCALE=${SCALE:-10}
CHILDREN=${CHILDREN:-10}
DUCK_BIN=${DUCK_BIN:-/data/opencode-state/memory-1183/tools/duckdb}
COPY_TO_BENCH=${COPY_TO_BENCH:-0}
KUBECTL=${KUBECTL:-kubectl}
case $SCALE in
  10)
    GEN=${GEN_DIR:-/data/opencode-state/memory-1183/tpch-sf10}
    BENCH_DATA=${BENCH_DATA:-/home/ethanw/scarlet-audit-20261226/data/tpch-sf-10.0}
    ;;
  100)
    GEN=${GEN_DIR:-/data/opencode-state/memory-1183/tpch-sf100}
    BENCH_DATA=${BENCH_DATA:-/home/ethanw/scarlet-audit-20261226/data/tpch-sf-100.0}
    ;;
  *)
    echo "memory-data: scale must be 10 or 100" >&2
    exit 1
    ;;
esac
case $CHILDREN in
  ''|*[!0-9]*) echo "memory-data: children must be a positive integer" >&2; exit 1 ;;
esac
[ "$CHILDREN" -ge 1 ] || { echo "memory-data: children must be a positive integer" >&2; exit 1; }

mkdir -p "$GEN/tmp" "$GEN/extensions" "$GEN/queries"
STATUS=$GEN/status
DB=$GEN/tpch.duckdb

# 200 GiB, in the 1 KiB blocks df -k prints. SF100 is the only scale that asks.
if [ "$SCALE" = 100 ]; then
  need_kb=209715200
  avail_kb=$(df -k "$(dirname "$GEN")" | awk 'NR==2 { print $4 }')
  case $avail_kb in
    ''|*[!0-9]*) echo "memory-data: could not read free space for $GEN" >&2; exit 1 ;;
  esac
  if [ "$avail_kb" -lt "$need_kb" ]; then
    echo "memory-data: $(dirname "$GEN") has ${avail_kb} KiB free, need 200 GiB before SF100" >&2
    exit 1
  fi
fi

if [ "${DRY_RUN:-0}" = 1 ]; then
  echo "scale=$SCALE"
  echo "gen=$GEN"
  echo "bench_data=$BENCH_DATA"
  if [ "$SCALE" = 100 ]; then
    echo "free_kb=$avail_kb"
    echo "need_kb=$need_kb"
    echo "children=$CHILDREN"
    step=0
    while [ "$step" -lt "$CHILDREN" ]; do
      echo "dbgen sf=100 children=$CHILDREN step=$step"
      step=$((step + 1))
    done
  else
    echo "dbgen sf=10"
  fi
  exit 0
fi

status() {
  printf '%s\n' "$1" > "$STATUS"
  echo "memory-data: $1"
}

trap 'code=$?; if [ "$code" -ne 0 ]; then status failed; fi; exit "$code"' EXIT

[ -x "$DUCK_BIN" ] || { echo "memory-data: missing $DUCK_BIN" >&2; exit 1; }
command -v taskset >/dev/null 2>&1 || { echo "memory-data: taskset is required" >&2; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "memory-data: python3 is required" >&2; exit 1; }

# The release binary is dynamically linked. On NixOS the host loader refuses it.
# Inside the bench image it runs directly. Here, fall back to the store loader.
DUCK_LOADER=""
DUCK_LIBPATH=""
if ! "$DUCK_BIN" -version >/dev/null 2>&1; then
  loader=$(ldd "$DUCK_BIN" | awk '/ld-linux/ { for (i = 1; i <= NF; i++) if ($i ~ /ld-linux/ && $i ~ /^\//) p = $i } END { print p }')
  libc=$(ldd "$DUCK_BIN" | awk '/libc\.so/ { print $3; exit }')
  [ -n "$loader" ] && [ -n "$libc" ] || { echo "memory-data: cannot resolve duckdb's loader" >&2; exit 1; }
  found=""
  for candidate in /nix/store/*gcc-*-lib/lib/libstdc++.so.6; do
    [ -e "$candidate" ] || continue
    libpath="$(dirname "$candidate"):$(dirname "$libc")"
    if "$loader" --library-path "$libpath" "$DUCK_BIN" -version >/dev/null 2>&1; then
      found=$libpath
      break
    fi
  done
  [ -n "$found" ] || { echo "memory-data: duckdb will not start" >&2; exit 1; }
  DUCK_LOADER=$loader
  DUCK_LIBPATH=$found
fi

run_duck() {
  if [ -n "$DUCK_LOADER" ]; then
    taskset -c 0-7 "$DUCK_LOADER" --library-path "$DUCK_LIBPATH" "$DUCK_BIN" "$@"
  else
    taskset -c 0-7 "$DUCK_BIN" "$@"
  fi
}

status probe
mkdir -p "$GEN/probe"
run_duck -version > "$GEN/duckdb-version.txt"
run_duck -batch -c "
COPY (SELECT 1 AS n) TO '$GEN/probe/one.parquet' (FORMAT PARQUET, COMPRESSION uncompressed);
"
codec=$(run_duck -batch -csv -noheader -c "SELECT DISTINCT compression FROM parquet_metadata('$GEN/probe/one.parquet');")
case $codec in
  *UNCOMPRESSED*) ;;
  *) echo "memory-data: parquet probe compression is $codec" >&2; exit 1 ;;
esac
# A trailing B is an exact byte count. '1B' must be one byte, not a rejected unit.
if run_duck -batch -c "SET memory_limit='1B'; SELECT 1;" > "$GEN/byte-unit.txt" 2>&1; then
  echo "memory-data: 1B was accepted as a usable limit" >&2
  exit 1
fi
grep -q '1 byte' "$GEN/byte-unit.txt" || {
  echo "memory-data: memory_limit B suffix did not mean bytes" >&2
  cat "$GEN/byte-unit.txt" >&2
  exit 1
}

run_duck -batch -c "
SET extension_directory='$GEN/extensions';
INSTALL tpch;
LOAD tpch;
SELECT query_nr, length(query) FROM tpch_queries() WHERE query_nr = 6;
" > "$GEN/tpch-probe.txt"

if [ ! -f "$GEN/dbgen-done" ]; then
  status dbgen
  rm -f "$DB" "$DB.wal"
  if [ "$SCALE" = 100 ]; then
    # Ten steps. Each step is one partition, so the generator does not hold
    # SF100 at once. 8 GiB is the cap for a step.
    {
      echo "SET memory_limit='8GiB';"
      echo "SET threads=4;"
      echo "SET temp_directory='$GEN/tmp';"
      echo "SET preserve_insertion_order=false;"
      echo "SET extension_directory='$GEN/extensions';"
      echo "LOAD tpch;"
      step=0
      while [ "$step" -lt "$CHILDREN" ]; do
        echo "CALL dbgen(sf=100, children=$CHILDREN, step=$step);"
        step=$((step + 1))
      done
    } > "$GEN/dbgen.sql"
    run_duck "$DB" -batch -c "$(cat "$GEN/dbgen.sql")"
  else
    run_duck "$DB" -batch -c "
SET memory_limit='12GiB';
SET threads=4;
SET temp_directory='$GEN/tmp';
SET preserve_insertion_order=false;
SET extension_directory='$GEN/extensions';
LOAD tpch;
CALL dbgen(sf=10);
"
  fi
  : > "$GEN/dbgen-done"
fi

expect() {
  case $SCALE in
    100)
      case $1 in
        lineitem) echo 600037902 ;;
        orders) echo 150000000 ;;
        customer) echo 15000000 ;;
        part) echo 20000000 ;;
        supplier) echo 1000000 ;;
        partsupp) echo 80000000 ;;
        nation) echo 25 ;;
        region) echo 5 ;;
        *) echo "memory-data: unknown table $1" >&2; exit 1 ;;
      esac
      ;;
    *)
      case $1 in
        lineitem) echo 59986052 ;;
        orders) echo 15000000 ;;
        customer) echo 1500000 ;;
        part) echo 2000000 ;;
        supplier) echo 100000 ;;
        partsupp) echo 8000000 ;;
        nation) echo 25 ;;
        region) echo 5 ;;
        *) echo "memory-data: unknown table $1" >&2; exit 1 ;;
      esac
      ;;
  esac
}

status copy
: > "$GEN/counts.tsv"
for table in customer lineitem nation orders part partsupp region supplier; do
  want=$(expect "$table")
  out="$GEN/$table.parquet"
  if [ -f "$out" ]; then
    have=$(run_duck -batch -csv -noheader -c "SELECT count(*) FROM read_parquet('$out');")
    if [ "$have" = "$want" ]; then
      echo "$table $have reused" >> "$GEN/counts.tsv"
      continue
    fi
    rm -f "$out"
  fi
  run_duck "$DB" -batch -c "
COPY $table TO '$out' (FORMAT PARQUET, COMPRESSION uncompressed);
"
  have=$(run_duck -batch -csv -noheader -c "SELECT count(*) FROM read_parquet('$out');")
  [ "$have" = "$want" ] || {
    echo "memory-data: $table has $have rows, official count is $want" >&2
    exit 1
  }
  codec=$(run_duck -batch -csv -noheader -c "SELECT DISTINCT compression FROM parquet_metadata('$out');")
  case $codec in
    *UNCOMPRESSED*) ;;
    *) echo "memory-data: $table compression is $codec" >&2; exit 1 ;;
  esac
  echo "$table $have $codec" >> "$GEN/counts.tsv"
done

status schema
run_duck "$DB" -json -c "
SELECT table_name, column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'main'
ORDER BY table_name, ordinal_position;
" > "$GEN/columns.json"

python3 - "$GEN/columns.json" "$GEN/schema.tsv" <<'PY'
import json, re, sys
src, dest = sys.argv[1], sys.argv[2]
rows = json.load(open(src))
order = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]
mapped = {
    "BOOLEAN": "Bool", "BOOL": "Bool",
    "TINYINT": "Int32", "SMALLINT": "Int32", "INTEGER": "Int32", "INT": "Int32", "INT4": "Int32",
    "BIGINT": "Int64", "INT8": "Int64",
    "FLOAT": "Float32", "REAL": "Float32", "FLOAT4": "Float32",
    "DOUBLE": "Float64", "FLOAT8": "Float64",
    "VARCHAR": "Utf8", "TEXT": "Utf8", "STRING": "Utf8",
    "DATE": "Date", "TIMESTAMP": "Timestamp", "TIME": "Time",
    "BLOB": "Binary", "UUID": "Uuid",
}
def kind(type_name):
    match = re.fullmatch(r"DECIMAL\((\d+),\s*(\d+)\)", type_name.strip(), re.IGNORECASE)
    if match:
        return f"Decimal({match.group(1)}, {match.group(2)})"
    found = mapped.get(type_name.strip().upper())
    if found is None:
        raise SystemExit(f"unknown type {type_name}")
    return found
lines = []
for table in order:
    cols = [row for row in rows if row["table_name"] == table]
    if not cols:
        raise SystemExit(f"no columns for {table}")
    for row in cols:
        lines.append(f"{table}\t{row['column_name']}\t{kind(row['data_type'])}")
open(dest, "w").write("\n".join(lines) + "\n")
PY

status queries
# The generated database already has tpch loaded. Setting extension_directory
# here prints a deprecation warning on stdout and breaks the JSON parse.
run_duck "$DB" -json -c "
SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr;
" > "$GEN/queries.json"

python3 - "$GEN/queries.json" "$GEN/queries" <<'PY'
import json, re, sys
# SET extension_directory prints a deprecation warning on stdout, with ANSI
# color codes, before the JSON array. Drop the color, then decode from the
# first '['. The warning text itself has no '['.
raw = open(sys.argv[1], encoding="utf-8").read()
raw = re.sub(r"\x1b\[[0-9;]*m", "", raw)
start = raw.find("[")
if start < 0:
    raise SystemExit("queries.json has no JSON array")
rows, _ = json.JSONDecoder().raw_decode(raw, start)
dest = sys.argv[2]
numbers = []
for row in rows:
    number = int(row["query_nr"])
    numbers.append(number)
    text = row["query"]
    if not text.endswith("\n"):
        text += "\n"
    open(f"{dest}/Q{number}.sql", "w").write(text)
if numbers != list(range(1, 23)):
    raise SystemExit(f"query numbers are {numbers}")
PY

if [ "$SCALE" = 100 ]; then
  # Extra statements the SF100 measurement runs after Q1 through Q22.
  # S1 is a full sort. J1 is lineitem joined to orders with no filter.
  # G1 groups by l_orderkey. W1 is a window over lineitem. K1 groups by
  # l_returnflag, a few keys, so one key is almost the whole table.
  cat > "$GEN/queries/S1.sql" <<'EOF'
SELECT l_orderkey, l_linenumber, l_extendedprice
FROM lineitem
ORDER BY l_orderkey, l_linenumber
EOF
  cat > "$GEN/queries/J1.sql" <<'EOF'
SELECT count(*)
FROM lineitem
JOIN orders ON l_orderkey = o_orderkey
EOF
  cat > "$GEN/queries/G1.sql" <<'EOF'
SELECT l_orderkey, count(*), sum(l_extendedprice)
FROM lineitem
GROUP BY l_orderkey
EOF
  cat > "$GEN/queries/W1.sql" <<'EOF'
SELECT l_orderkey, l_linenumber,
  sum(l_extendedprice) OVER (PARTITION BY l_orderkey ORDER BY l_linenumber)
FROM lineitem
EOF
  cat > "$GEN/queries/K1.sql" <<'EOF'
SELECT l_returnflag, count(*)
FROM lineitem
GROUP BY l_returnflag
EOF
fi

status checksums
(
  cd "$GEN"
  sha256sum customer.parquet lineitem.parquet nation.parquet orders.parquet \
    part.parquet partsupp.parquet region.parquet supplier.parquet \
    > checksums.sha256
)
( cd "$GEN" && sha256sum -c checksums.sha256 )

status done
trap - EXIT

if [ "$COPY_TO_BENCH" = 1 ]; then
  pods=$("$KUBECTL" -n bench get pods --no-headers 2>/dev/null | wc -l | tr -d ' ')
  if [ "$pods" != 0 ]; then
    echo "memory-data: bench pod exists; leaving files in $GEN" >&2
    exit 1
  fi
  mkdir -p "$BENCH_DATA/queries"
  cp -p "$GEN"/*.parquet "$GEN/schema.tsv" "$GEN/checksums.sha256" "$GEN/counts.tsv" "$BENCH_DATA/"
  cp -p "$GEN/queries/"*.sql "$BENCH_DATA/queries/"
  echo "copied to $BENCH_DATA"
fi
exit 0
