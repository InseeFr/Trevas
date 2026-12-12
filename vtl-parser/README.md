# VTL Parser

[![Maven Central](https://maven-badges.herokuapp.com/maven-central/fr.insee.trevas/vtl-parser/badge.svg)](https://maven-badges.herokuapp.com/maven-central/fr.insee.trevas/vtl-parser)

ANTLR artifacts for VTL. The `.g4` under `src/main/antlr4` are **derived**:

- base = official SDMX-VTL **2.1** (`upstream/sdmx-vtl-2.1/`)
- plus `patches/0001-dedup-expr-component.patch` (only Trevas delta)

See [docs/grammar-patch.md](docs/grammar-patch.md). Refresh with:

```bash
./vtl-parser/scripts/apply-grammar-patch.sh
```
