#!/usr/bin/env python3
"""Coverage proof for a D (typed case table) PR. See notes slim-cd D.0.

Checks, all against the tree at HEAD and the replaced suites at BASE:

  names     every test of a replaced suite (JUnit XML at BASE) that is gone at HEAD maps to a
            kept HEAD test: `- Suite: name -> Suite: name` or a duplicate with a cited line.
  literals  every expected-row literal and refusal string in a replaced suite at BASE appears
            verbatim (whitespace and trailing commas ignored) in that suite at HEAD, in a table
            file, or in a `- literal` mapping whose cited line window holds it.
  probes    every `Obj.nameForTest` a replaced suite asserts at BASE (reset* excluded) is
            asserted in that suite at HEAD, named in a table file, or in a `- probe` mapping
            whose cited line window holds it.

Limits: a one- or two-character expected value such as `0` or `1L` matches almost any table, so
it is checked in name only; the differential mutation check (d-mutants.py) carries those.
BASE reports come from running the replaced suites at BASE (d-mutants.py --keep leaves them in
its worktree); HEAD reports from running the new suites. A report for a suite with no source at
HEAD is ignored.

Mapping lines (in the PR's slim-d-coverage appendix), one per item:
  - test <Suite>: <name> -> <Suite>: <name>
  - test <Suite>: <name> -> duplicate of <Suite>: <name> (<path>:<line>)
  - literal <text> -> duplicate (<path>:<line>)
  - probe <Obj.nameForTest> -> duplicate (<path>:<line>)
A cited window is the cited line and the 15 after it, at HEAD. A literal must be in the window
verbatim. A probe passes when the window names it, or names both its object and its counter
(a kind table that binds `spill = LongHashJoinSpill` and reads `kind.spill.filesWrittenForTest`).

Usage:
  d-coverage.py --base REF --base-reports DIR --head-reports DIR --mapping FILE
                --replaced PATH... --tables PATH...
Paths are repo-relative. Exit 1 on any unmapped item.
"""
import argparse
import glob
import os
import re
import subprocess
import sys
from html import unescape

TESTCASE = re.compile(r"<testcase\b([^>]*)>")
ATTRIBUTE = re.compile(r'(\w+)="([^"]*)"')
# A string literal (to its closing quote, or the end of text), one bracket, a newline, or other text.
TOKEN = re.compile(r'"(?:\\.|[^"\\])*"?|[()\[\]{}\n]|[^"()\[\]{}\n]+')

WINDOW = 16
ASSERT = re.compile(r"shouldBe|shouldEqual|should\s|assert\(|assertResult|mustBe")
REFUSAL_LINE = re.compile(r"\b(include|startWith|endWith|getMessage|message|withMessage)\b")
STRING = re.compile(r'"(?:[^"\\]|\\.)*"')
PROBE = re.compile(r"\b([A-Z]\w*(?:\.\w+)*\.(\w+ForTest))\b")
RHS_START = re.compile(r"(shouldBe|shouldEqual|should\s+(?:be|equal|contain\s+theSameElementsAs|contain\s+theSameElementsInOrderAs))\s*")


def norm(text):
    text = re.sub(r"\s+", "", text)
    return re.sub(r",([)\]}])", r"\1", text)


def show(ref, path):
    try:
        return subprocess.run(["git", "show", f"{ref}:{path}"], check=True, capture_output=True, text=True).stdout
    except subprocess.CalledProcessError:
        return ""


def read_head(path):
    if not os.path.exists(path):
        return ""
    with open(path, encoding="utf-8") as handle:
        return handle.read()


def suite_of(path):
    return os.path.splitext(os.path.basename(path))[0]


def head_suites():
    """Suites with a source file at HEAD. A report left over from a deleted suite does not count."""
    return {suite_of(p) for p in glob.glob("modules/*/src/test/scala/**/*.scala", recursive=True)}


def report_names(directory, suites):
    names = set()
    for file in glob.glob(os.path.join(directory, "TEST-*.xml")):
        for case in TESTCASE.finditer(read_head(file)):
            attributes = dict(ATTRIBUTE.findall(case.group(1)))
            suite = unescape(attributes.get("classname", "")).rsplit(".", 1)[-1]
            if suites is None or suite in suites:
                names.add((suite, unescape(attributes.get("name", ""))))
    return names


def balanced(text, start):
    """The expression starting at `start`, up to its balanced end (or end of line at depth 0)."""
    depth, end = 0, start
    for token in TOKEN.finditer(text, start):
        piece = token.group()
        if piece in ("(", "[", "{"):
            depth += 1
        elif piece in (")", "]", "}") or piece == "\n":
            if depth == 0:
                break
            depth -= piece != "\n"
        end = token.end()
    return text[start:end].strip()


def literals(source):
    found = set()
    for match in RHS_START.finditer(source):
        rhs = balanced(source, match.end())
        if re.search(r'[0-9"]', rhs):
            found.add(rhs)
    for line in source.splitlines():
        if REFUSAL_LINE.search(line):
            found.update(s for s in STRING.findall(line) if len(s) > 4)
    return found


def probes(source):
    found = set()
    for line in source.splitlines():
        if ASSERT.search(line):
            for full, name in PROBE.findall(line):
                if not name.startswith("reset"):
                    found.add(full)
    return found


def window(cite):
    path, line = cite.rsplit(":", 1)
    lines = read_head(path).splitlines()
    start = int(line) - 1
    if not 0 <= start < len(lines):
        return None
    return "\n".join(lines[start:start + WINDOW])


def parse_mapping(path):
    tests, dup_literals, dup_probes, errors = {}, {}, {}, []
    arrow = re.compile(r"^- (test|literal|probe) (.+?) -> (.+)$")
    for number, line in enumerate(read_head(path).splitlines(), 1):
        match = arrow.match(line.strip())
        if not match:
            continue
        kind, left, right = match.groups()
        cite = re.search(r"\(([^()]+:\d+)\)\s*$", right)
        if kind == "test":
            tests[left.strip()] = (right.strip(), cite.group(1) if cite else None)
        elif cite is None:
            errors.append(f"{path}:{number}: {kind} mapping needs a (path:line) citation")
        elif kind == "literal":
            dup_literals[norm(left)] = cite.group(1)
        else:
            dup_probes[left.strip()] = cite.group(1)
    return tests, dup_literals, dup_probes, errors


def check_tests(tests, base_names, head_names):
    errors = []
    for suite, name in sorted(base_names - head_names):
        key = f"{suite}: {name}"
        target = tests.get(key)
        if target is None:
            errors.append(f"unmapped test  {key}")
            continue
        right, cite = target
        kept = re.sub(r"^duplicate of\s+", "", re.sub(r"\s*\([^()]+:\d+\)\s*$", "", right))
        kept_suite, _, kept_name = kept.partition(": ")
        if (kept_suite, kept_name) not in head_names:
            errors.append(f"mapped to a test HEAD does not run  {key} -> {kept}")
        if right.startswith("duplicate of") and (cite is None or window(cite) is None):
            errors.append(f"duplicate without a valid citation  {key}")
    return errors


def cited(cites, key):
    cite = cites.get(key)
    return window(cite) if cite else None


def check_literals(suite, base_source, head_source, tables, dup_literals):
    errors = []
    head_norm, tables_norm = norm(head_source), norm(tables)
    for literal in sorted(literals(base_source)):
        n = norm(literal)
        if n in head_norm or n in tables_norm:
            continue
        text = cited(dup_literals, n)
        if text is None or n not in norm(text):
            errors.append(f"missing literal  {suite}: {literal[:160]}")
    return errors


def check_probes(suite, base_source, head_source, tables, dup_probes):
    errors = []
    kept_probes = probes(head_source) | probes(tables)
    for probe in sorted(probes(base_source)):
        if probe in kept_probes or f'"{probe}"' in tables:
            continue
        text = cited(dup_probes, probe)
        owner, _, counter = probe.rpartition(".")
        if text is None or not (probe in text or (owner in text and counter in text)):
            errors.append(f"missing probe  {suite}: {probe}")
    return errors


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", required=True)
    parser.add_argument("--base-reports", required=True)
    parser.add_argument("--head-reports", required=True)
    parser.add_argument("--mapping", required=True)
    parser.add_argument("--replaced", nargs="+", required=True)
    parser.add_argument("--tables", nargs="+", required=True)
    args = parser.parse_args()

    tests, dup_literals, dup_probes, errors = parse_mapping(args.mapping)
    replaced = {suite_of(p) for p in args.replaced}
    base_names = report_names(args.base_reports, replaced)
    for suite in sorted(replaced - {suite for suite, _ in base_names}):
        errors.append(f"no BASE report for {suite} in {args.base_reports} (run it at BASE first)")
    errors += check_tests(tests, base_names, report_names(args.head_reports, head_suites()))

    tables = "".join(read_head(p) for p in args.tables)
    for path in args.replaced:
        base_source, head_source = show(args.base, path), read_head(path)
        if not base_source:
            errors.append(f"{path} not found at {args.base}")
            continue
        errors += check_literals(suite_of(path), base_source, head_source, tables, dup_literals)
        errors += check_probes(suite_of(path), base_source, head_source, tables, dup_probes)

    for error in errors:
        print(error)
    print(f"d-coverage: {len(base_names)} base tests, {len(errors)} problems")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
