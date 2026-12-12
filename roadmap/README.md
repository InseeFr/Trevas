# Trevas roadmap (open issues)

Living triage of [open GitHub issues](https://github.com/InseeFr/Trevas/issues)
(snapshot 2026-12-11 — 24 open).

Difficulty is effort to ship a meaningful increment (not “years of research”).

Progress is measured in parallel by:

1. **TCK VTL 2.1** — `mvn test -pl coverage` (see [coverage/README.md](../coverage/README.md))
2. **Local unit / Spark tests** — reactor modules (`vtl-engine`, `vtl-spark`, `vtl-spark4`, `vtl-prov`, …)
3. **Coverage docs** — [user-guide/coverage](../docs/docs/user-guide/coverage/index-coverage.mdx)

When an operator lands, prefer updating those three signals and closing or shrinking the matching issue(s).
Coverage tables live in **both** `docs/docs/user-guide/coverage/` (EN) and
`docs/i18n/fr/.../user-guide/coverage/` (FR) - keep the two in sync in the same PR.

## Landed on develop (2026-12-11)

Closed after merge / triage. Keep for history; no further engine work expected.

| Issue | What landed |
| --- | --- |
| [#329](https://github.com/InseeFr/Trevas/issues/329) Analytic operators | Aggr + analytic windows |
| [#457](https://github.com/InseeFr/Trevas/issues/457) DAG scopes | DAG on by default |
| [#300](https://github.com/InseeFr/Trevas/issues/300) Sonar multi-module coverage | `jacoco:report-aggregate` |
| [#212](https://github.com/InseeFr/Trevas/issues/212) CoC / contributing | `CONTRIBUTING.md` present |
| [#238](https://github.com/InseeFr/Trevas/issues/238) SDMX Tools page | Closed (external / community) |
| [#332](https://github.com/InseeFr/Trevas/issues/332) Calculation accuracies | Closed as TCK tolerance |
| [#377](https://github.com/InseeFr/Trevas/issues/377) VTL ↔ Substrait | Closed (not near-term) |
| [#437](https://github.com/InseeFr/Trevas/issues/437) Spark Catalyst plan growth | Closed: `explain` = debug only; no prod logging / no opti without optimized-plan repro |
| [#393](https://github.com/InseeFr/Trevas/issues/393) Unimplemented operators (empty) | Superseded by this roadmap |
| [#316](https://github.com/InseeFr/Trevas/issues/316) Temporal types & operators (umbrella) | Closed → tracked as #398–#406 |
| [#321](https://github.com/InseeFr/Trevas/issues/321) Set operators (umbrella) | Closed → #394/#395/#396 |
| [#326](https://github.com/InseeFr/Trevas/issues/326) exists_in (umbrella) | Closed → #388 |

### Temporal operators (PR #588 / `feature/time-operators`)

| Issue | What landed |
| --- | --- |
| [#398](https://github.com/InseeFr/Trevas/issues/398) `period_indicator` | Closed — scalar + dataset |
| [#402](https://github.com/InseeFr/Trevas/issues/402) `time_agg` | Closed — `group all` + period roll-up |
| [#404](https://github.com/InseeFr/Trevas/issues/404) `fill_time_series` | Closed — SINGLE + ALL, multi-freq |

### S / numeric / temporal param fixes (PR #582)

| Issue | Notes |
| --- | --- |
| [#407](https://github.com/InseeFr/Trevas/issues/407) timeshift types | Instant / OffsetDateTime / ZonedDateTime + Interval |
| [#408](https://github.com/InseeFr/Trevas/issues/408) random types | `random(Double, Long)` seed cast |
| [#340](https://github.com/InseeFr/Trevas/issues/340) Mod negatives | Floor-modulo, sign of divisor |
| [#341](https://github.com/InseeFr/Trevas/issues/341) Sqrt null / NaN / neg | Return null, no throw |
| [#335](https://github.com/InseeFr/Trevas/issues/335) Optional `_` | round / trunc / substr / replace / instr |

### Set ops + exists_in (PR #583)

| Issue | Notes |
| --- | --- |
| [#395](https://github.com/InseeFr/Trevas/issues/395) intersect | Id-key intersection, leftmost values |
| [#396](https://github.com/InseeFr/Trevas/issues/396) setdiff | Id-key anti-join |
| [#394](https://github.com/InseeFr/Trevas/issues/394) symdiff | Exclusive union of setdiffs |
| [#388](https://github.com/InseeFr/Trevas/issues/388) exists_in | Left ids + `bool_var`, retain `true`/`false`/`all` |

### NaN policy (PR #584)

| Issue | Notes |
| --- | --- |
| [#337](https://github.com/InseeFr/Trevas/issues/337) NaNs | Map NaN / ±Infinity → `null` (BdI-style; `/0` included). Same policy as #341 |

### Substr / mixed measures (PR pending)

| Issue | Notes |
| --- | --- |
| [#327](https://github.com/InseeFr/Trevas/issues/327) substring | Dataset `substr` OK on string-only measures; mixed measures → clear `InvalidArgumentException` |

### Join alias clash (branch `fix/517-join-duplicate-names`, not pushed)

| Issue | Notes |
| --- | --- |
| [#517](https://github.com/InseeFr/Trevas/issues/517) Join duplicate column names | After strip of `alias#`, non-viral homonyms → `InvalidArgumentException` (`JoinAliasClash`). Viral attrs may still merge. |

### Group except / group all + join body (branch `fix/338-339-group-except-all`, not pushed)

| Issue | Notes |
| --- | --- |
| [#338](https://github.com/InseeFr/Trevas/issues/338) group except | Fixed in aggr / aggregate invocation: keys = all identifiers minus listed ones. Also works in join-body `aggr`. |
| [#339](https://github.com/InseeFr/Trevas/issues/339) group all | Convert one identifier in place; group by all identifiers. Unlocks `time_agg` (#402). |
| [#234](https://github.com/InseeFr/Trevas/issues/234) Refine join operators | Join body pipeline before alias strip: filter → calc\|apply\|aggr → keep\|drop → rename. `JoinBodyExecutor` / `JoinApplyExecutor`; PE stays mechanical. RM examples 1–5, 7 covered. |

## Remaining work by size

### S — small

None open. Last item:

| Issue | Notes |
| --- | --- |
| [#327](https://github.com/InseeFr/Trevas/issues/327) substring | Done on `fix/327-substr`: behaviour confirmed (dataset `substr` needs string measures only). Clearer `InvalidArgumentException` on mixed measures instead of `FunctionNotFoundException('substr(Double, …)')`. |

### M — medium

| Issue | Notes |
| --- | --- |
| [#105](https://github.com/InseeFr/Trevas/issues/105) Finish cast | SDMX period codes + ISO intervals + Time (`OffsetDateTime`) casted; coverage tables updated. Edge masks / valuedomain still open if needed |
| [#432](https://github.com/InseeFr/Trevas/issues/432) calc drops duration / time_period | Spark calc keeps `PeriodDuration`/`Interval` in structure + `vtlType` metadata; lexical String storage |
| [#89](https://github.com/InseeFr/Trevas/issues/89) Expose execution meta | Partial via `vtl-prov` / SDTH; runtime metrics still open (labelled L) |

### L — temporal operators (was umbrella #316)

Merged via `feature/time-operators` (PR #588). Time TCK leftover fails are broken fixtures
(daytoyear Id_1, yeartoday expected CSV, flow/stock ex_1 Me_1 type), not missing operators.

| Issue | Operator | Status |
| --- | --- | --- |
| [#399](https://github.com/InseeFr/Trevas/issues/399) | `datediff` | Closed |
| [#400](https://github.com/InseeFr/Trevas/issues/400) | `dateadd` | Closed |
| [#401](https://github.com/InseeFr/Trevas/issues/401) | `yeartoday` / `monthtoday` | Closed |
| [#403](https://github.com/InseeFr/Trevas/issues/403) | `getyear` / `getmonth` / `dayof*` | Closed |
| [#405](https://github.com/InseeFr/Trevas/issues/405) | `daytoyear` | Closed (TCK Id_1 fixture wrong) |
| [#406](https://github.com/InseeFr/Trevas/issues/406) | `daytomonth` | Closed |

Also still L:

| Issue | Notes |
| --- | --- |
| [#397](https://github.com/InseeFr/Trevas/issues/397) hierarchy (roll-up) | Closed — roll-up landed; TCK zip missing intro ruleset fixed via `TckScriptEnrichment` |
| [#523](https://github.com/InseeFr/Trevas/issues/523) VTL 2.2 | Grammar regen, visitors, TCK 2.2. Already applied: `sum`/`min`/`max` keep INTEGER ([sdmx-twg/vtl#708](https://github.com/sdmx-twg/vtl/issues/708)); provenance goldens follow that. |

### XL / research (parked)

| Issue | Notes |
| --- | --- |
| [#167](https://github.com/InseeFr/Trevas/issues/167) Nullable refactor (XXL) | Cross-cutting type system |

### Needs decision (stale / TCK)

Prefer close as **not planned** or **waiting on TCK/spec** rather than leaving forever:

| Issue | Label hint |
| --- | --- |
| [#330](https://github.com/InseeFr/Trevas/issues/330) Null in logical operators | TCK / semantics |
| [#331](https://github.com/InseeFr/Trevas/issues/331) Case-insensitive names | Spec vs Trevas choice |
| [#334](https://github.com/InseeFr/Trevas/issues/334) Regex syntax | Java vs VTL patterns |
| [#336](https://github.com/InseeFr/Trevas/issues/336) Key projection | Needs repro |

## Suggested near-term order (TCK-friendly)

1. **S** — done (incl. #327)
2. **M / temporal / cast** — landed on `feature/time-operators` (merged); coverage EN+FR refreshed
3. **L remaining 2.1** — `hierarchy` / `unpivot` / in-memory analytics landed. TCK Spark3: **24** fails (was 28): hierarchy+unpivot green after harness prelude. Leftovers: valuedomain `check_hierarchy`, time fixture CSV/types, numeric/agg/analytic structure mismatches, if-then-else / `in` NPEs.
4. Keep watching TCK pass count after each chunk; refresh EN+FR coverage tables in the same PR
