#!/usr/bin/env bash
# Rebuild patches/0001-dedup-expr-component.patch from upstream + dedup_expr_component.py.
# Use after changing the dedup transform or refreshing upstream.
set -euo pipefail

PARSER_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
UPSTREAM="${PARSER_ROOT}/upstream/sdmx-vtl-2.1"
PATCHES="${PARSER_ROOT}/patches"
TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

python3 "${PARSER_ROOT}/scripts/dedup_expr_component.py" \
  --input "${UPSTREAM}/Vtl.g4" \
  --output "${TMP}/Vtl.g4"

mkdir -p "${PATCHES}"
# Paths inside the patch must match files in DEST after the upstream copy.
(
  cd "${TMP}"
  cp "${UPSTREAM}/Vtl.g4" ./Vtl.g4.orig
  diff -u Vtl.g4.orig Vtl.g4 > "${PATCHES}/0001-dedup-expr-component.patch" || true
)

# Normalize paths in the patch header to Vtl.g4 (no .orig).
sed -i.bak \
  -e 's|^--- Vtl.g4.orig|--- Vtl.g4|' \
  -e 's|^+++ Vtl.g4|+++ Vtl.g4|' \
  "${PATCHES}/0001-dedup-expr-component.patch"
rm -f "${PATCHES}/0001-dedup-expr-component.patch.bak"

wc -l "${PATCHES}/0001-dedup-expr-component.patch"
echo "Wrote ${PATCHES}/0001-dedup-expr-component.patch"
