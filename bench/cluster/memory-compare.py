#!/usr/bin/env python3
"""Compare two TPC-H result files.

The reference file is DuckDB at 24 GiB. Its first line is the column types,
then one CSV row per result row. Other engines write the same CSV without the
type line. A query with no top-level ORDER BY is sorted before it is compared.

Integers, text, dates, timestamps, and decimals are exact. Decimals compare as
numbers, so 1.50 and 1.5 agree. Floats agree within a relative 1e-9.
"""

from __future__ import annotations

import argparse
import re
import sys
from decimal import Decimal, InvalidOperation


def parse_line(line: str) -> list[str | None]:
    fields: list[str | None] = []
    i = 0
    n = len(line)
    while i <= n:
        if i == n:
            break
        if line.startswith("\\N", i) and (i + 2 == n or line[i + 2] == ","):
            fields.append(None)
            i += 2
        elif i < n and line[i] == '"':
            i += 1
            chars: list[str] = []
            while i < n:
                if line[i] == '"':
                    if i + 1 < n and line[i + 1] == '"':
                        chars.append('"')
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    chars.append(line[i])
                    i += 1
            else:
                raise ValueError("unterminated quote")
            fields.append("".join(chars))
        else:
            raise ValueError(f"bad field at {i}")
        if i < n:
            if line[i] != ",":
                raise ValueError("missing comma")
            i += 1
            if i == n:
                raise ValueError("trailing comma")
    return fields


_ORDER = re.compile(r"\border\s+by\b", re.IGNORECASE)


def top_level_order(sql: str) -> bool:
    """True when ORDER BY survives after strings and parentheses are removed."""
    out: list[str] = []
    i = 0
    depth = 0
    while i < len(sql):
        ch = sql[i]
        if ch == "-" and i + 1 < len(sql) and sql[i + 1] == "-":
            nl = sql.find("\n", i)
            i = len(sql) if nl < 0 else nl + 1
            continue
        if ch == "'":
            i += 1
            while i < len(sql):
                if sql[i] == "'":
                    if i + 1 < len(sql) and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0:
            out.append(ch)
        i += 1
    return _ORDER.search("".join(out)) is not None


def kind_of(type_name: str) -> str:
    name = type_name.strip().upper()
    if name.startswith("DECIMAL") or name.startswith("NUMERIC"):
        return "decimal"
    if name in {"FLOAT", "FLOAT4", "FLOAT8", "DOUBLE", "DOUBLE PRECISION", "REAL"}:
        return "float"
    if "INT" in name:
        return "int"
    return "text"


def agree(left: str | None, right: str | None, kind: str) -> bool:
    if left is None or right is None:
        return left is None and right is None
    if kind == "int":
        return left == right
    if kind == "decimal":
        try:
            return Decimal(left) == Decimal(right)
        except InvalidOperation:
            return False
    if kind == "float":
        try:
            a = float(left)
            b = float(right)
        except ValueError:
            return False
        scale = max(abs(a), abs(b), 1e-15)
        return abs(a - b) / scale <= 1e-9
    return left == right


def load(path: str, typed: bool) -> tuple[list[str], list[list[str | None]]]:
    with open(path, encoding="utf-8") as handle:
        lines = [line.rstrip("\n") for line in handle if line.strip() != ""]
    if not lines:
        raise ValueError(f"{path} is empty")
    types: list[str] = []
    body = lines
    if typed:
        if not lines[0].startswith("# types\t"):
            raise ValueError(f"{path} has no type line")
        types = lines[0].split("\t")[1:]
        body = lines[1:]
    rows = [parse_line(line) for line in body]
    return types, rows


def compare(reference: str, other: str, sql: str) -> str:
    types, left = load(reference, True)
    _, right = load(other, False)
    if not top_level_order(sql):
        left = sorted(left, key=lambda row: tuple("" if cell is None else cell for cell in row))
        right = sorted(right, key=lambda row: tuple("" if cell is None else cell for cell in row))
    if len(left) != len(right):
        return f"wrong rows: {len(left)} reference rows, {len(right)} other rows"
    kinds = [kind_of(name) for name in types]
    for index, (a, b) in enumerate(zip(left, right)):
        if len(a) != len(b) or len(a) != len(kinds):
            return f"wrong rows: row {index} has {len(a)} and {len(b)} fields, types {len(kinds)}"
        for column, (cell_a, cell_b, kind) in enumerate(zip(a, b, kinds)):
            if not agree(cell_a, cell_b, kind):
                return f"wrong rows: row {index} column {column} {cell_a!r} != {cell_b!r} ({kind})"
    return "ok"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("reference")
    parser.add_argument("other")
    parser.add_argument("sql")
    args = parser.parse_args()
    with open(args.sql, encoding="utf-8") as handle:
        sql = handle.read()
    print(compare(args.reference, args.other, sql))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        sys.exit(1)
