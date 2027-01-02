# Score DuckDbProfile RANKED tables.
# Exit 0 when the expected queries are present once and any mismatch is known.
# Exit 3 on a new mismatch, a missing or extra query, a duplicate, a crash,
# or a peak regression (every head pass over 10% past the highest base pass,
# by more than 16 MiB, in processPeakKb).
# A query that is unsupported on every pass is reported and does not fail,
# unless one commit is checked alone (same=1). Then it has no base to show it
# was already unsupported, so it fails unless known-mismatch.txt lists it.
# A head that becomes unsupported or mismatched still fails.
# Exit 4 when the logs contain no ranked query row.
#
# A non-row ends the current table. Progress lines between RANKED TPC-H and
# RANKED ClickBench reuse Q10-Q22 and must not be scored as TPC-H.

function trim(s) {
  sub(/^[ \t]+/, "", s)
  sub(/[ \t]+$/, "", s)
  return s
}

function add_exp(suite, q,   k) {
  k = suite SUBSEP q
  if (k in wanted) return
  wanted[k] = 1
  nwanted++
  wanted_order[nwanted] = k
}

function query_wanted(q,   n, i, piece) {
  if (query == "") return 1
  n = split(query, pieces, ",")
  for (i = 1; i <= n; i++) {
    piece = trim(pieces[i])
    if (piece == q) return 1
  }
  return 0
}

function load_known(file,   line, n, a) {
  if (file == "") return
  while ((getline line < file) > 0) {
    sub(/\r$/, "", line)
    if (line ~ /^[ \t]*#/ || line ~ /^[ \t]*$/) continue
    n = split(line, a, /[ \t]+/)
    if (n >= 2) knownk[a[1] SUBSEP a[2]] = 1
  }
  close(file)
}

function load_expect(file,   line, n, a) {
  while ((getline line < file) > 0) {
    sub(/\r$/, "", line)
    if (line ~ /^[ \t]*#/ || line ~ /^[ \t]*$/) continue
    n = split(line, a, /[ \t]+/)
    if (n >= 2) add_exp(a[1], a[2])
  }
  close(file)
}

function build_expect(   i, q) {
  if (expect != "") {
    load_expect(expect)
    return
  }
  if (part == "all" || part == "tpch" || part == "tpch-sf10") {
    for (i = 1; i <= 22; i++) {
      q = sprintf("Q%d", i)
      if (query_wanted(q)) add_exp("TPC-H", q)
    }
  }
  if (part == "tpcds") {
    for (i = 1; i <= 99; i++) {
      q = sprintf("Q%d", i)
      if (query_wanted(q)) add_exp("TPC-DS", q)
    }
  }
  if (part == "all" || part == "click" || part == "click-10m" || part == "click-100m") {
    for (i = 0; i <= 42; i++) {
      q = sprintf("Q%02d", i)
      if (query_wanted(q)) add_exp("ClickBench", q)
    }
  }
}

function pass_count() {
  if (same + 0 == 1) return 1
  if (mode == "check") return 2
  return 4
}

function pass_name(i) {
  if (i == 1) return "b1"
  if (i == 2) return "h1"
  if (i == 3) return "b2"
  return "h2"
}

function pass_file(i) {
  if (i == 1) return out "/base1.log"
  if (i == 2) return out "/head1.log"
  if (i == 3) return out "/base2.log"
  return out "/head2.log"
}

function note(file, key,   line, suite, n, id, k) {
  suite = ""
  while ((getline line < file) > 0) {
    sub(/\r$/, "", line)
    n = split(line, f, "\t")
    if (line ~ /^RANKED /) {
      split(line, h, " ")
      if (h[2] == "TPC-H" || h[2] == "ClickBench" || h[2] == "TPC-DS") suite = h[2]
      else suite = ""
      continue
    }
    if (suite == "") continue
    if (f[1] == "query") continue
    # Progress lines sit between the two ranked tables and reuse query ids.
    # A non-row ends the table so those lines are not scored twice.
    if (n < 6 || f[1] !~ /^Q[0-9][0-9]*$/) {
      suite = ""
      continue
    }
    id = f[1]
    k = suite SUBSEP id
    if ((k SUBSEP key) in rowseen) dup[k] = 1
    rowseen[k SUBSEP key] = 1
    status[k SUBSEP key] = f[6]
    present[k] = 1
    parsed++
    if ((f[2] + 0) > 0 && (f[3] + 0) > 0) {
      scarlet[k SUBSEP key] = f[2] + 0
      duck[k SUBSEP key] = f[3] + 0
      numeric[k SUBSEP key] = 1
    }
    # f[12] is processPeakKb, the VmHWM of the JVM that ran the query.
    # Logs written before the peak columns existed have no value here.
    if (n >= 12 && (f[12] + 0) > 0) peak[k SUBSEP key] = f[12] + 0
  }
  close(file)
}

function fail(msg) {
  print "FAIL " msg > "/dev/stderr"
  bad = 1
}

function seen_pass(k, p) {
  return (k SUBSEP p) in rowseen
}

function is_bad_status(st) {
  return st ~ /^(mismatch|unsupported|refused)/
}

function all_numeric(k,   i, n, p) {
  n = pass_count()
  for (i = 1; i <= n; i++) {
    p = pass_name(i)
    if (!((k SUBSEP p) in numeric)) return 0
  }
  return 1
}

function all_known_bad(k,   i, n, p, st) {
  if (!(k in knownk)) return 0
  n = pass_count()
  for (i = 1; i <= n; i++) {
    p = pass_name(i)
    if (!seen_pass(k, p)) return 0
    st = status[k SUBSEP p]
    if (!is_bad_status(st)) return 0
    if ((k SUBSEP p) in numeric) return 0
  }
  return 1
}

function head_regressed(k,   sh, sb) {
  if (!seen_pass(k, "b1") || !seen_pass(k, "h1")) return 0
  sh = status[k SUBSEP "h1"]
  sb = status[k SUBSEP "b1"]
  if (is_bad_status(sh) && !is_bad_status(sb)) return 1
  return 0
}

function is_sf10_q1(k,   name) {
  split(k, name, SUBSEP)
  return part == "tpch-sf10" && name[1] == "TPC-H" && name[2] == "Q1"
}

function all_unsupported(k,   i, n, p, st) {
  if (is_sf10_q1(k)) return 0
  n = pass_count()
  for (i = 1; i <= n; i++) {
    p = pass_name(i)
    if (!seen_pass(k, p)) return 0
    st = status[k SUBSEP p]
    if (st !~ /^unsupported/) return 0
    if ((k SUBSEP p) in numeric) return 0
  }
  return 1
}

# Same-SHA check has one pass, and that pass is the result under test.
# A comparison fails when a head pass disagrees or cannot run.
function result_is_bad(k) {
  if (same + 0 == 1) return is_bad_status(status[k SUBSEP "b1"])
  if (seen_pass(k, "h1") && is_bad_status(status[k SUBSEP "h1"])) return 1
  if (seen_pass(k, "h2") && is_bad_status(status[k SUBSEP "h2"])) return 1
  return 0
}

function any_bad_status(k,   i, n, p) {
  n = pass_count()
  for (i = 1; i <= n; i++) {
    p = pass_name(i)
    if (seen_pass(k, p) && is_bad_status(status[k SUBSEP p])) return 1
  }
  return 0
}

function cell(k, p) {
  if ((k SUBSEP p) in numeric) return sprintf("%.1f", scarlet[k SUBSEP p])
  return "-"
}

function emit(verdict, k,   name) {
  split(k, name, SUBSEP)
  printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", verdict, name[1], name[2], \
    cell(k, "b1"), cell(k, "b2"), cell(k, "h1"), cell(k, "h2")
}

# DuckDB is the same program on both sides. When both of its head passes are
# more than 15% away from both base passes, the machine changed, not Scarlet.
# One pass against one pass is not enough: a DuckDB query of a few
# milliseconds moves 15% between launches by itself.
function duck_moved(k,   b1, b2, h1, h2, bl, bh, hl, hh) {
  b1 = duck[k SUBSEP "b1"]; b2 = duck[k SUBSEP "b2"]
  h1 = duck[k SUBSEP "h1"]; h2 = duck[k SUBSEP "h2"]
  bl = b1 < b2 ? b1 : b2; bh = b1 < b2 ? b2 : b1
  hl = h1 < h2 ? h1 : h2; hh = h1 < h2 ? h2 : h1
  return bl > 0 && hl > 0 && (hl > bh * 1.15 || hh < bl * 0.85)
}

# A peak regression needs both sides of the comparison, so single-commit
# runs (same=1) never flag. Every head pass must beat every base pass past
# the limit, as with the timing verdicts, so one noisy pass cannot fail a
# run. The floor keeps small queries, whose VmHWM moves by a few MiB with
# allocation noise, from failing on percentage alone. On a flag, peak_base
# and peak_head carry the figures the failure message names.
function peak_regressed(k,   i, n, p, bases, heads, bl, bh, hl, hh) {
  if (same + 0 == 1 || peaks == "off") return 0
  n = pass_count()
  bases = 0; heads = 0; bl = 0; bh = 0; hl = 0; hh = 0
  for (i = 1; i <= n; i++) {
    p = pass_name(i)
    if (!((k SUBSEP p) in peak)) continue
    if (p == "b1" || p == "b2") {
      bases++
      if (bl == 0 || peak[k SUBSEP p] < bl) bl = peak[k SUBSEP p]
      if (bh == 0 || peak[k SUBSEP p] > bh) bh = peak[k SUBSEP p]
    } else {
      heads++
      if (hl == 0 || peak[k SUBSEP p] < hl) hl = peak[k SUBSEP p]
      if (hh == 0 || peak[k SUBSEP p] > hh) hh = peak[k SUBSEP p]
    }
  }
  if (bases == 0 || heads == 0 || bl == 0 || bh == 0 || hl == 0) return 0
  if (hl <= bh * peak_pct || hl - bh <= peak_floor) return 0
  peak_base = bh
  peak_head = hl
  return 1
}

BEGIN {
  if (mode == "") mode = "full"
  if (part == "") part = "all"
  # Scarlet peak (processPeakKb) limit: every head pass over 10% past the
  # highest base pass, by more than 16 MiB, is a regression.
  if (peak_pct == "") peak_pct = 1.10
  if (peak_floor == "") peak_floor = 16384
  if (out == "") {
    print "FAIL score.awk needs -v out=..." > "/dev/stderr"
    exit 3
  }
  load_known(known)
  build_expect()
  npass = pass_count()
  for (i = 1; i <= npass; i++) note(pass_file(i), pass_name(i))
  if (crash != "") {
    while ((getline line < crash) > 0) {
      if (line ~ /[^ \t]/) crashed = 1
    }
    close(crash)
  }
  if (crashed) fail("crash")
  if (parsed == 0 && !crashed) {
    print "SUMMARY scored=0 faster=0 slower=0 noise=0 unstable=0 missing=0 known=0 mismatch=0 duplicate=0 extra=0 unsupported=0 refused=0 ok=0 peakregressions=0"
    print "EMPTY no ranked query rows" > "/dev/stderr"
    exit 4
  }
  for (ei = 1; ei <= nwanted; ei++) {
    k = wanted_order[ei]
    missing_here = 0
    for (i = 1; i <= npass; i++) {
      if (!seen_pass(k, pass_name(i))) missing_here = 1
    }
    if (k in dup) {
      duplicate++
      emit("duplicate", k)
      split(k, name, SUBSEP)
      fail("duplicate " name[1] " " name[2])
      continue
    }
    if (missing_here) {
      missing++
      emit("missing", k)
      split(k, name, SUBSEP)
      fail("missing " name[1] " " name[2])
      continue
    }
    if (head_regressed(k)) {
      mismatch++
      emit("mismatch", k)
      split(k, name, SUBSEP)
      fail("new mismatch " name[1] " " name[2])
      continue
    }
    if (all_known_bad(k)) {
      known_n++
      emit("known", k)
      continue
    }
    if (all_unsupported(k)) {
      unsupported_n++
      emit("unsupported", k)
      # One commit checked alone has no base to call this standing. It fails,
      # as it does in the CI match gate, unless the query is listed as known.
      if (same + 0 == 1 && !(k in knownk)) {
        split(k, name, SUBSEP)
        fail("unsupported " name[1] " " name[2])
      }
      continue
    }
    if (!all_numeric(k) || any_bad_status(k)) {
      if (any_bad_status(k) && result_is_bad(k) && !(k in knownk)) {
        mismatch++
        emit("mismatch", k)
        split(k, name, SUBSEP)
        fail("mismatch " name[1] " " name[2])
      } else if (!result_is_bad(k) && any_bad_status(k)) {
        ok++
        emit("ok", k)
      } else {
        unstable++
        emit("unstable", k)
        split(k, name, SUBSEP)
        fail("incomplete " name[1] " " name[2])
      }
      continue
    }
    if (peak_regressed(k)) {
      peakregressions++
      emit("peak-regression", k)
      split(k, name, SUBSEP)
      if (peaks != "report") fail(sprintf("peak regression %s %s baseline %d KiB new %d KiB", name[1], name[2], peak_base, peak_head))
      continue
    }
    if (mode == "check") {
      ok++
      emit("ok", k)
      continue
    }
    if (duck_moved(k)) {
      unstable++
      emit("unstable", k)
      continue
    }
    b1 = scarlet[k SUBSEP "b1"]
    b2 = scarlet[k SUBSEP "b2"]
    h1 = scarlet[k SUBSEP "h1"]
    h2 = scarlet[k SUBSEP "h2"]
    scored++
    if (h1 < b1 * 0.95 && h1 < b2 * 0.95 && h2 < b1 * 0.95 && h2 < b2 * 0.95) {
      faster++
      emit("faster", k)
    } else if (h1 > b1 * 1.05 && h1 > b2 * 1.05 && h2 > b1 * 1.05 && h2 > b2 * 1.05) {
      slower++
      emit("slower", k)
    } else {
      noise++
      emit("noise", k)
    }
  }
  for (k in present) {
    if (!(k in wanted)) {
      extra++
      emit("extra", k)
      split(k, name, SUBSEP)
      fail("extra " name[1] " " name[2])
    }
  }
  printf "SUMMARY scored=%d faster=%d slower=%d noise=%d unstable=%d missing=%d known=%d mismatch=%d duplicate=%d extra=%d unsupported=%d refused=%d ok=%d peakregressions=%d\n", \
    scored + 0, faster + 0, slower + 0, noise + 0, unstable + 0, missing + 0, \
    known_n + 0, mismatch + 0, duplicate + 0, extra + 0, unsupported_n + 0, refused_n + 0, ok + 0, peakregressions + 0
  if (bad) exit 3
  exit 0
}
