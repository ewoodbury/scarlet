#!/usr/bin/env python3
"""Differential mutation check for a D (typed case table) PR. See notes slim-cd D.0.

Every mutant the old suites (at BASE) kill must also be killed by the new suites (at HEAD).

The mutant spec is a TSV kept out of the repo (mutants and results go in the PR body):
  id <TAB> repo-relative main path <TAB> exact old text <TAB> new text
`old` must occur exactly once in the file, and the file must be identical at BASE and HEAD.
`\\n` and `\\t` in old/new are newline and tab.

The BASE tree is a detached git worktree (default target/d-mutants/base, which git ignores). Both trees run
`sbt -batch "scarlet-tests/testOnly ..."` one after the other, never at once. Each mutant is
restored before the next one, also on error or Ctrl-C. `--keep` leaves the tree (and its
compiled target) for the next run, which checks it out at that run's BASE.

A mutant that does not compile in either tree is `stillborn` and is reported, not counted.

Usage:
  d-mutants.py --base REF --spec FILE --old SUITE... --new SUITE... [--worktree DIR] [--keep]
Suites are testOnly patterns, e.g. '*TestCountSum'. Exit 1 on a mutant only the old suites kill.
"""
import argparse
import os
import re
import subprocess
import sys

FAILED = re.compile(r"Tests: succeeded \d+, failed [1-9]|\*\*\* FAILED \*\*\*|TEST FAILED|Failed tests:")
COMPILE = re.compile(r"\[error\].*(Compilation failed|\.scala:\d+:\d+)")


def read_text(path):
    with open(path, encoding="utf-8") as handle:
        return handle.read()


def write_text(path, text):
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text)


def run_suites(tree, suites, log):
    command = ["sbt", "-batch", "scarlet-tests/testOnly " + " ".join(suites)]
    result = subprocess.run(command, cwd=tree, capture_output=True, text=True, check=False)
    output = result.stdout + result.stderr
    write_text(log, output)
    if result.returncode == 0:
        return "survived"
    if FAILED.search(output):
        return "killed"
    if COMPILE.search(output):
        return "stillborn"
    return f"error({result.returncode})"


def unescape(text):
    return text.replace("\\n", "\n").replace("\\t", "\t")


def load(spec):
    mutants = []
    for number, line in enumerate(read_text(spec).splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) != 4:
            sys.exit(f"{spec}:{number}: want 4 tab-separated fields, got {len(parts)}")
        mutants.append((parts[0], parts[1], unescape(parts[2]), unescape(parts[3])))
    return mutants


def validate(head, base, mutants):
    for mid, path, old, _ in mutants:
        base_text = subprocess.run(["git", "show", f"{base}:{path}"], cwd=head,
                                   capture_output=True, text=True, check=False).stdout
        head_text = read_text(os.path.join(head, path))
        if base_text != head_text:
            sys.exit(f"{mid}: {path} differs between {base} and HEAD; a D PR mutates shared main code only")
        if head_text.count(old) != 1:
            sys.exit(f"{mid}: old text occurs {head_text.count(old)} times in {path}, want 1")


def run_mutant(args, head, logs, mutant):
    mid, path, old, new = mutant
    files = [os.path.join(args.worktree, path), os.path.join(head, path)]
    saved = [read_text(f) for f in files]
    try:
        for f, text in zip(files, saved):
            write_text(f, text.replace(old, new, 1))
        old_result = run_suites(args.worktree, args.old, os.path.join(logs, f"{mid}-old.log"))
        new_result = run_suites(head, args.new, os.path.join(logs, f"{mid}-new.log"))
    finally:
        for f, text in zip(files, saved):
            write_text(f, text)
    return mid, path, old_result, new_result


def report(rows):
    lost = [r for r in rows if r[2] == "killed" and r[3] != "killed"]
    counted = [r for r in rows if "stillborn" not in (r[2], r[3])]
    print(f"d-mutants: {len(rows)} mutants, {len(counted)} counted, "
          f"old kills {sum(r[2] == 'killed' for r in counted)}, new kills {sum(r[3] == 'killed' for r in counted)}, "
          f"lost {len(lost)}")
    for mid, path, _, new_result in lost:
        print(f"LOST {mid} ({path}): old suites kill it, new suites {new_result}")
    return 1 if lost else 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", required=True)
    parser.add_argument("--spec", required=True)
    parser.add_argument("--old", nargs="+", required=True)
    parser.add_argument("--new", nargs="+", required=True)
    parser.add_argument("--worktree")
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()

    head = subprocess.run(["git", "rev-parse", "--show-toplevel"], capture_output=True, text=True, check=True).stdout.strip()
    mutants = load(args.spec)
    validate(head, args.base, mutants)
    args.worktree = args.worktree or os.path.join(head, "target", "d-mutants", "base")
    if not os.path.exists(args.worktree):
        subprocess.run(["git", "worktree", "add", "--detach", args.worktree, args.base], cwd=head, check=True)
    else:  # a --keep tree from an earlier run: move it to this BASE, keeping its compiled target
        subprocess.run(["git", "checkout", "-q", "--detach", args.base], cwd=args.worktree, check=True)
    logs = os.path.join(head, "target", "d-mutants")
    os.makedirs(logs, exist_ok=True)

    rows = []
    try:
        old0 = run_suites(args.worktree, args.old, os.path.join(logs, "baseline-old.log"))
        new0 = run_suites(head, args.new, os.path.join(logs, "baseline-new.log"))
        if old0 != "survived" or new0 != "survived":
            sys.exit(f"baseline must pass: old {old0}, new {new0} (logs in {logs})")
        for mutant in mutants:
            rows.append(run_mutant(args, head, logs, mutant))
            mid, path, old_result, new_result = rows[-1]
            print(f"{mid}\t{os.path.basename(path)}\told={old_result}\tnew={new_result}", flush=True)
    finally:
        if not args.keep:
            subprocess.run(["git", "worktree", "remove", "--force", args.worktree], cwd=head, check=False)
    return report(rows)


if __name__ == "__main__":
    sys.exit(main())
