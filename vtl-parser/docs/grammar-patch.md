# Trevas grammar = official SDMX-VTL 2.1 + patch

## Approach

1. **Immutable upstream**: `upstream/sdmx-vtl-2.1/{Vtl,VtlTokens}.g4` (copy of `sdmx-twg/vtl` `v2.1/...`).
2. **Trevas patch**: `patches/0001-dedup-expr-component.patch` - only the `expr` / `exprComponent` deduplication (drop the parallel `*Component` cascade, rewire call sites to `expr`, fold Component-only alternatives such as `RANK` into `anFunction`, and hang `aggrOperators` off `functions` after `aggrOperatorsGrouping` so `count()` remains parseable in having while `avg(ds)` stays a dataset aggregate).
3. **Output**: `src/main/antlr4/fr/insee/vtl/parser/` (what `antlr4-maven-plugin` reads).

No other grammar forks (dedicated levenshtein, `TIME_UNIT`, `GROUP ALL expr`, enabled `customPivot`, `GETYEAR` rename, etc.): stay aligned with official 2.1.

## Apply (after clone / upstream refresh)

```bash
./vtl-parser/scripts/apply-grammar-patch.sh
```

## Regenerate the patch (after changing the transform or upstream)

```bash
# 1. Replace upstream/sdmx-vtl-2.1/*.g4 with a fresh official copy if needed
# 2. Adjust scripts/dedup_expr_component.py if the dedup logic changes
./vtl-parser/scripts/regenerate-grammar-patch.sh
./vtl-parser/scripts/apply-grammar-patch.sh
```

The Python transform (`dedup_expr_component.py`) is only used to *author* the patch; day-to-day builds use `patch(1)` on the official files.

## Adding another intentional delta later

Add `patches/0002-….patch` (unified diff against the already-patched tree, or regenerate the chain). Document the why in the patch header. Prefer moving to upstream 2.2 when that release already covers the gap.
