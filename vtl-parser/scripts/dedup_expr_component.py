#!/usr/bin/env python3
"""Derive Trevas Vtl.g4 from official SDMX-VTL 2.1 by dropping the exprComponent twin.

Reads stdin or --input, writes the deduplicated grammar to stdout / --output.
Only structural change: remove the parallel component expression cascade and
rewire call sites to `expr` / `optionalExpr` / `parameter` / `outputParameterType`.
"""

from __future__ import annotations

import argparse
import re
import sys

HEADER = """\
// SDMX-VTL 2.1 (official) + Trevas patch: dedup expr / exprComponent.
// Source of truth: vtl-parser/upstream/sdmx-vtl-2.1/ + patches/0001-dedup-expr-component.patch
// Do not hand-edit for non-dedup changes; update upstream or the patch instead.

"""

# Whole rules to drop (official parallel component cascade).
DROP_RULES = frozenset(
    {
        "exprComponent",
        "functionsComponents",
        "genericOperatorsComponent",
        "parameterComponent",
        "stringOperatorsComponent",
        "numericOperatorsComponent",
        "comparisonOperatorsComponent",
        "timeOperatorsComponent",
        "conditionalOperatorsComponent",
        "anFunctionComponent",
        "optionalExprComponent",
        "outputParameterTypeComponent",
    }
)

# Identifier rewrites outside dropped rules.
REWRITES = (
    (re.compile(r"\bexprComponent\b"), "expr"),
    (re.compile(r"\boptionalExprComponent\b"), "optionalExpr"),
    (re.compile(r"\bparameterComponent\b"), "parameter"),
    (re.compile(r"\boutputParameterTypeComponent\b"), "outputParameterType"),
    (re.compile(r"\bfunctionsComponents\b"), "functions"),
)


def split_rules(text: str) -> list[tuple[str | None, str]]:
    """Return [(rule_name_or_None, chunk)] preserving preamble and rule order."""
    # Match start of a rule at line beginning: name :
    # Official grammar sometimes indents rule names (e.g. " anFunctionComponent:").
    starts = list(re.finditer(r"(?m)^[ \t]*([A-Za-z_][A-Za-z0-9_]*)\s*:", text))
    if not starts:
        return [(None, text)]
    chunks: list[tuple[str | None, str]] = []
    if starts[0].start() > 0:
        chunks.append((None, text[: starts[0].start()]))
    for i, m in enumerate(starts):
        end = starts[i + 1].start() if i + 1 < len(starts) else len(text)
        chunks.append((m.group(1), text[m.start() : end]))
    return chunks


def rewrite_body(chunk: str) -> str:
    out = chunk
    for pattern, repl in REWRITES:
        out = pattern.sub(repl, out)
    return out


def transform(official: str) -> str:
    parts: list[str] = [HEADER]
    for name, chunk in split_rules(official):
        if name is None:
            # Drop a leading blank-only official header if present; keep grammar line.
            parts.append(chunk)
            continue
        if name in DROP_RULES:
            continue
        parts.append(rewrite_body(chunk))
    text = "".join(parts)
    # Collapse excessive blank lines left by removals.
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", "-i", type=argparse.FileType("r"), default=sys.stdin)
    p.add_argument("--output", "-o", type=argparse.FileType("w"), default=sys.stdout)
    args = p.parse_args()
    args.output.write(transform(args.input.read()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
