#!/bin/sh
# Sample host CPU time on the benchmark CPUs and their SMT siblings.
# Subtract the benchmark process so its own threads are not interference.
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
    function snap(   line, f, c, i, n, t, b, file, s) {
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
      if (pid > 0) {
        file = proc "/" pid "/stat"
        alive = 0
        if ((getline line < file) > 0) {
          s = line
          sub(/.*\) /, "", s)
          split(s, f, " ")
          own = f[12] + f[13]
          alive = (f[1] != "Z" && f[1] != "X")
        }
        close(file)
      }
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
else
  exit 1
fi
STEP
  chmod +x "$tmp/bin/sleep"
  # step <case> <n> <bench busy per cpu> <sibling busy per cpu> <elapsed ticks> [java ticks]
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
      echo "77 (java x) S 0 0 0 0 0 0 0 0 0 0 $6 0" > "$d/pid"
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
