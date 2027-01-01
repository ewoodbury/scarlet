#!/bin/sh
# Sample host CPU time on the benchmark CPUs and their SMT siblings.
# Subtract the benchmark process and the processes it starts, so its own work
# is not interference. The profile starts one child JVM per query to measure
# the memory of DuckDB.
# /proc/stat is host-wide inside the container; other pods' pids are not
# visible, and their CPU time still shows up here. hostwatch.pl runs on the
# host next to the pod and names them.
#
# One awk process takes both readings back to back. The first version forked
# cp once per file, so a delay between the two copies looked like foreign
# time, and a JVM that exited inside a sample had its whole second counted
# as somebody else's.
set -eu

BENCH_FOREIGN_MAX="${BENCH_FOREIGN_MAX:-0.50}"
BENCH_SIBLING_MAX="${BENCH_SIBLING_MAX:-0.25}"
PROC="${BENCH_PROC:-/proc}"

siblings_of() {
  lo=${1%-*}
  hi=${1#*-}
  case $lo$hi in
    *[!0-9]*) echo "interference: bad cpu range $1" >&2; return 1 ;;
  esac
  echo "$((lo + 16))-$((hi + 16))"
}

# sampler <range> <pid> <count> <abort>
# Prints "foreign_cores sibling_cores mean_mhz" per second. count 0 runs until
# the process is gone. With abort=1 the process is killed as soon as the
# samples are enough to call the pass invalid, and the last line is ABORT.
sampler() {
  range=$1
  sib=$(siblings_of "$range")
  awk -v lo="${range%-*}" -v hi="${range#*-}" -v slo="${sib%-*}" -v shi="${sib#*-}" \
      -v pid="$2" -v count="$3" -v abort="$4" -v proc="$PROC" -v nap="${BENCH_NAP:-1}" \
      -v bm="$BENCH_FOREIGN_MAX" -v sm="$BENCH_SIBLING_MAX" '
    # Reads /proc/<p>/stat into state, parent, used and reaped.
    function process(p,   line, f, file, ok) {
      file = proc "/" p "/stat"
      ok = ((getline line < file) > 0)
      close(file)
      if (!ok) return 0
      sub(/.*\) /, "", line)
      split(line, f, " ")
      state = f[1]
      parent = f[2]
      used = f[12] + f[13]
      reaped = f[14] + f[15]
      return 1
    }
    # The CPU time of the process, of the descendants it has waited for, and
    # of those that still exist. The watched pid is usually taskset, so the
    # JVM and any child it starts (the DuckDB peak process) sit two levels
    # down; a direct-children-only sum left their work looking like
    # interference. A descendant that is waited for during the reading moves
    # from one group to the other, so the reading is repeated. The root reaped
    # time already includes every reaped descendant, so only the root
    # contributes reaped time; live descendants contribute their own use.
    function tree(   k, n, ids, id, p, anc, steps, desc, before, sum, turn) {
      alive = 0
      for (turn = 0; turn < 5; turn++) {
        n = 0
        delete uparent; delete uused
        while ((("ls " proc) | getline id) > 0) if (id ~ /^[0-9]+$/) ids[++n] = id
        close("ls " proc)
        if (!process(pid)) return 0
        before = reaped
        for (k = 1; k <= n; k++) {
          p = ids[k]
          if (process(p)) { uparent[p] = parent; uused[p] = used }
        }
        if (!process(pid)) return 0
        alive = (state != "Z" && state != "X")
        sum = used + reaped
        for (k = 1; k <= n; k++) {
          p = ids[k]
          if (p == pid || !(p in uused)) continue
          desc = 0
          steps = 0
          anc = uparent[p]
          for (; steps <= n && (anc in uused); steps++) {
            if (anc == pid) { desc = 1; break }
            anc = uparent[anc]
          }
          if (desc) sum += uused[p]
        }
        if (reaped == before) break
      }
      return sum
    }
    function snap(   line, f, c, n, t, b, file) {
      bb = 0; bt = 0; sb = 0; st = 0; bn = 0; sn = 0
      file = proc "/stat"
      while ((getline line < file) > 0) {
        if (line !~ /^cpu[0-9]/) continue
        n = split(line, f, " ")
        c = substr(f[1], 4) + 0
        b = f[2] + f[3] + f[4] + f[7] + f[8] + f[9]
        t = b + f[5] + f[6]
        if (c >= lo && c <= hi) { bb += b; bt += t; bn++ }
        if (c >= slo && c <= shi) { sb += b; st += t; sn++ }
      }
      close(file)
      own = 0
      alive = 1
      if (pid > 0) own = tree()
    }
    function mhz(   i, file, khz, sum, n) {
      for (i = lo; i <= hi; i++) {
        file = "/sys/devices/system/cpu/cpu" i "/cpufreq/scaling_cur_freq"
        if ((getline khz < file) > 0) { sum += khz; n++ }
        close(file)
      }
      return n ? sum / n / 1000 : 0
    }
    BEGIN {
      snap()
      if (!alive) exit 0
      while (1) {
        pbb = bb; pbt = bt; psb = sb; pst = st; pown = own
        if (system("sleep " nap) != 0) exit 1
        snap()
        # The last partial second has no reading of the process. Drop it.
        if (!alive) exit 0
        if (bn == 0 || sn == 0 || bt <= pbt || st <= pst) continue
        foreign = ((bb - pbb) - (own - pown)) / ((bt - pbt) / bn)
        sibling = (sb - psb) / ((st - pst) / sn)
        if (foreign < 0) foreign = 0
        if (sibling < 0) sibling = 0
        printf "%.4f %.4f %.0f\n", foreign, sibling, mhz()
        fflush()
        done++
        hot = (foreign > bm || sibling > sm)
        spike = (foreign > bm * 2 || sibling > sm * 2)
        if (abort && pid > 0 && (spike || (hot && washot))) {
          print "ABORT"
          fflush()
          system("kill -9 " pid)
          exit 0
        }
        washot = hot
        if (count > 0 && done >= count) exit 0
      }
    }
  '
}

judge_file() {
  awk -v bm="$BENCH_FOREIGN_MAX" -v sm="$BENCH_SIBLING_MAX" '
    $1 == "ABORT" { aborted = 1; next }
    NF >= 2 && $1 ~ /^[0-9]/ {
      n++
      b = $1 + 0
      s = $2 + 0
      if (b > mb) mb = b
      if (s > ms) ms = s
      if ($3 > 0) { mhz += $3; nm++; if (!lowest || $3 < lowest) lowest = $3 }
      hot = (b > bm || s > sm)
      nhot += hot
      if (hot && prev) cons = 1
      prev = hot
      if (b > bm * 2 || s > sm * 2) spike = 1
    }
    END {
      printf "bench_max=%.4f sibling_max=%.4f samples=%d hot=%d mhz_mean=%.0f mhz_min=%.0f%s\n", \
        mb, ms, n, nhot, (nm ? mhz / nm : 0), lowest, (aborted ? " aborted=1" : "")
      if (n == 0) exit 2
      if (cons || spike) exit 0
      exit 1
    }
  ' "$1"
}

selftest() {
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  # A fake /proc. "sleep" between readings is replaced by a step that swaps
  # in the next reading, so no real load is needed.
  mkdir -p "$tmp/bin"
  cat > "$tmp/bin/sleep" <<'STEP'
#!/bin/sh
n=$(cat "$FAKE/n"); n=$((n + 1)); echo "$n" > "$FAKE/n"
if [ -d "$FAKE/$n" ]; then
  cp "$FAKE/$n/stat" "$FAKE/proc/stat"
  if [ -f "$FAKE/$n/pid" ]; then cp "$FAKE/$n/pid" "$FAKE/proc/77/stat"; else rm -rf "$FAKE/proc/77"; fi
  if [ -f "$FAKE/$n/child" ]; then
    mkdir -p "$FAKE/proc/78"
    cp "$FAKE/$n/child" "$FAKE/proc/78/stat"
  else
    rm -rf "$FAKE/proc/78"
  fi
  if [ -f "$FAKE/$n/grand" ]; then
    mkdir -p "$FAKE/proc/79"
    cp "$FAKE/$n/grand" "$FAKE/proc/79/stat"
  else
    rm -rf "$FAKE/proc/79"
  fi
else
  exit 1
fi
STEP
  chmod +x "$tmp/bin/sleep"
  # step <case> <n> <bench busy per cpu> <sibling busy per cpu> <elapsed ticks> [java ticks]
  #      [ticks of children it waited for] [ticks of a live child] [parent of that child]
  #      [ticks of a live grandchild] [parent of that grandchild]
  step() {
    d="$tmp/$1/$2"
    mkdir -p "$d"
    {
      c=0
      while [ "$c" -le 31 ]; do
        u=0
        if [ "$c" -ge 8 ] && [ "$c" -le 15 ]; then u=$3; fi
        if [ "$c" -ge 24 ]; then u=$4; fi
        echo "cpu$c $u 0 0 $(($5 - u)) 0 0 0 0 0 0"
        c=$((c + 1))
      done
    } > "$d/stat"
    if [ -n "${6:-}" ]; then
      echo "77 (java x) S 0 0 0 0 0 0 0 0 0 0 $6 0 ${7:-0} 0" > "$d/pid"
    fi
    if [ -n "${8:-}" ]; then
      echo "78 (java y) S ${9:-77} 0 0 0 0 0 0 0 0 0 $8 0 0 0" > "$d/child"
    fi
    if [ -n "${10:-}" ]; then
      echo "79 (java z) S ${11:-78} 0 0 0 0 0 0 0 0 0 ${10} 0 0 0" > "$d/grand"
    fi
  }
  play() {
    mkdir -p "$tmp/$1/proc/77"
    echo 0 > "$tmp/$1/n"
    cp "$tmp/$1/0/stat" "$tmp/$1/proc/stat"
    cp "$tmp/$1/0/pid" "$tmp/$1/proc/77/stat"
    FAKE="$tmp/$1" BENCH_PROC="$tmp/$1/proc" PATH="$tmp/bin:$PATH" \
      sh "$0" watch 77 "$tmp/$1/out" 8-15 0 || true
  }
  expect() {
    set +e
    verdict=$(judge_file "$tmp/$1/out")
    rc=$?
    set -e
    if [ "$rc" -ne "$2" ]; then
      echo "selftest: $1 judged $rc, wanted $2: $verdict" >&2
      cat "$tmp/$1/out" >&2
      exit 1
    fi
  }
  # The JVM uses 8 full cores and nobody else runs.
  step quiet 0 0 0 0 0
  step quiet 1 100 0 100 800
  step quiet 2 200 0 200 1600
  play quiet
  expect quiet 1
  # Same, and the JVM exits inside the last second. Not interference.
  step exits 0 0 0 0 0
  step exits 1 100 0 100 800
  step exits 2 200 0 200
  play exits
  expect exits 1
  # Half a core on every sibling is another workload.
  step sibling 0 0 0 0 0
  step sibling 1 100 50 100 800
  step sibling 2 200 100 200 1600
  play sibling
  expect sibling 0
  # Two foreign cores on the benchmark CPUs.
  step foreign 0 0 0 0 0
  step foreign 1 100 0 100 600
  play foreign
  expect foreign 0
  # A child of the JVM uses 6 cores, and the JVM then waits for it.
  step child 0 0 0 0 0
  step child 1 75 0 100 0 0 600
  step child 2 150 0 200 0 0 1200
  step child 3 150 0 300 0 1200
  play child
  expect child 1
  # The same load from a process that the JVM did not start.
  step stranger 0 0 0 0 0
  step stranger 1 75 0 100 0 0 600 1
  play stranger
  expect stranger 0
  # A grandchild of the JVM uses 8 cores. The watched pid is taskset, so the
  # JVM is its child and this grandchild is two levels down; it still counts.
  step grand 0 0 0 0 0
  step grand 1 100 0 100 0 0 0 77 800 78
  step grand 2 200 0 200 0 0 0 77 1600 78
  play grand
  expect grand 1
  echo "interference selftest ok"
}

CPUS_DEFAULT=${BENCH_CPUS:-8-15}
case ${1:-} in
  siblings) siblings_of "${2:?range}" ;;
  sample) sampler "${3:-$CPUS_DEFAULT}" 0 "${2:-3}" 0 ;;
  judge) judge_file "${2:?file}" ;;
  watch) sampler "${4:-$CPUS_DEFAULT}" "${2:?pid}" 0 "${5:-0}" >> "${3:?dest}" ;;
  selftest) selftest ;;
  *)
    echo "usage: interference.sh sample [seconds] [cpus] | judge <file> | watch <pid> <file> [cpus] [abort] | selftest" >&2
    exit 1
    ;;
esac
