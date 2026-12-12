#!/usr/bin/env bash
# Rebuild src/main/antlr4/... from upstream SDMX-VTL 2.1 + Trevas patches.
# Run from repo root or vtl-parser/:
#   ./vtl-parser/scripts/apply-grammar-patch.sh
set -euo pipefail

PARSER_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
UPSTREAM="${PARSER_ROOT}/upstream/sdmx-vtl-2.1"
DEST="${PARSER_ROOT}/src/main/antlr4/fr/insee/vtl/parser"
PATCHES="${PARSER_ROOT}/patches"

mkdir -p "${DEST}"
cp "${UPSTREAM}/Vtl.g4" "${DEST}/Vtl.g4"
cp "${UPSTREAM}/VtlTokens.g4" "${DEST}/VtlTokens.g4"

# Patches are relative to DEST (paths Vtl.g4 / VtlTokens.g4).
for patch in "${PATCHES}"/*.patch; do
  [[ -e "${patch}" ]] || continue
  echo "Applying $(basename "${patch}")"
  patch -p0 -d "${DEST}" < "${patch}"
done

echo "Grammar ready in ${DEST}"
