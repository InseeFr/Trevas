# Trevas roadmap (open issues)

Living triage of [open GitHub issues](https://github.com/InseeFr/Trevas/issues).
Difficulty is effort to ship a meaningful increment (not “years of research”).

Progress is measured in parallel by:

1. **TCK VTL 2.1** — `mvn test -pl coverage` (see [coverage/README.md](../coverage/README.md))
2. **Local unit / Spark tests** — reactor modules (`vtl-engine`, `vtl-spark`, `vtl-spark4`, `vtl-prov`, …)
3. **Coverage docs** — [user-guide/coverage](../docs/docs/user-guide/coverage/index-coverage.mdx)

When an operator lands, prefer updating those three signals and closing or shrinking the matching issue(s).

## Close candidates (job already done)

Confirm then close with a short comment pointing at the evidence:

| Issue | Why close |
| --- | --- |
| [#329](https://github.com/InseeFr/Trevas/issues/329) Analytic operators | Aggr shape `min/sum/…(DS group by …)` + analytic window suite in `vtl-spark` / `vtl-spark4` |
| [#457](https://github.com/InseeFr/Trevas/issues/457) DAG scopes | DAG on by default; `UnionFunctionsTest#testUnion456Issue` (LOOP) passes with DAG |
| [#300](https://github.com/InseeFr/Trevas/issues/300) Sonar multi-module coverage | `coverage` module `jacoco:report-aggregate` + parent `sonar.coverage.jacoco.xmlReportPaths` |
| [#212](https://github.com/InseeFr/Trevas/issues/212) Code of conduct & contributing | `CONTRIBUTING.md` is present; CoC still missing → close this and open a tiny S follow-up for CoC only if needed |

### Duplicates / umbrella (close as duplicate of the keeper)

| Close | Keeper |
| --- | --- |
| [#388](https://github.com/InseeFr/Trevas/issues/388) exists_in | [#326](https://github.com/InseeFr/Trevas/issues/326) |
| [#394](https://github.com/InseeFr/Trevas/issues/394) symdiff, [#395](https://github.com/InseeFr/Trevas/issues/395) intersect, [#396](https://github.com/InseeFr/Trevas/issues/396) setdiff | [#321](https://github.com/InseeFr/Trevas/issues/321) Support Set operators |
| [#398](https://github.com/InseeFr/Trevas/issues/398)–[#406](https://github.com/InseeFr/Trevas/issues/406) temporal ops one-shots | [#316](https://github.com/InseeFr/Trevas/issues/316) temporal types & operators |
| [#393](https://github.com/InseeFr/Trevas/issues/393) Unimplemented operators (empty) | this roadmap + #321 / #316 / #326 |

Suggested `gh` one-liner after `gh auth login`:

```bash
# done
gh issue close 329 457 300 212 --repo InseeFr/Trevas \
  --comment "Closing: work landed on develop (see roadmap/README.md close candidates)."

# duplicates
gh issue close 388 --repo InseeFr/Trevas --comment "Duplicate of #326"
gh issue close 394 395 396 --repo InseeFr/Trevas --comment "Duplicate of #321"
gh issue close 398 399 400 401 402 403 404 405 406 --repo InseeFr/Trevas --comment "Tracked under #316"
gh issue close 393 --repo InseeFr/Trevas --comment "Superseded by roadmap/README.md"
```

## Remaining work by size

### S — small (good first issues / focused fixes)

| Issue | Notes |
| --- | --- |
| [#238](https://github.com/InseeFr/Trevas/issues/238) Reference Trevas on SDMX Tools page | Docs / community, no engine work |
| [#407](https://github.com/InseeFr/Trevas/issues/407) timeshift unsupported param types | Done on `fix/s-issues-numeric-temporal` (Instant/ODT/ZDT + Interval) |
| [#408](https://github.com/InseeFr/Trevas/issues/408) random unsupported param types | Done (`random(Double, Long)` seed cast) |
| [#340](https://github.com/InseeFr/Trevas/issues/340) Mod (negatives) | Done (floor-modulo, sign of divisor; `mod(-5,2)=1`) |
| [#341](https://github.com/InseeFr/Trevas/issues/341) Sqrt null / NaN / negative → null | Done (return null, no throw) |
| [#327](https://github.com/InseeFr/Trevas/issues/327) substring | Stale “needs example”; close if no repro, else fix from TCK leaf |
| [#335](https://github.com/InseeFr/Trevas/issues/335) Support `_` to omit a parameter | Done for round/trunc/substr/replace/instr optional args |

### M — medium (operator or semantics chunk)

| Issue | Notes |
| --- | --- |
| [#105](https://github.com/InseeFr/Trevas/issues/105) Finish cast | Remaining: Time / Time_period / Duration |
| [#321](https://github.com/InseeFr/Trevas/issues/321) Set operators | `union` done; `intersect` / `setdiff` / `symdiff` done on `fix/m-set-ops-exists-in` (#395/#396/#394) |
| [#326](https://github.com/InseeFr/Trevas/issues/326) exists_in | Done on `fix/m-set-ops-exists-in` (#388) |
| [#338](https://github.com/InseeFr/Trevas/issues/338) group except | Partial visitor path; verify join + aggr (EXCEPT filter logic looks suspicious) |
| [#339](https://github.com/InseeFr/Trevas/issues/339) group all | Partial (`GroupAllVisitor` for aggr); join / `time_agg` still open |
| [#234](https://github.com/InseeFr/Trevas/issues/234) Refine join operators | Alias-only clauses, keep/apply in join |
| [#517](https://github.com/InseeFr/Trevas/issues/517) Join duplicate column names | Spec constraint: should error on ambiguous names |
| [#432](https://github.com/InseeFr/Trevas/issues/432) calc drops duration / time_period | Silent drop; tie to cast / temporal typing |
| [#89](https://github.com/InseeFr/Trevas/issues/89) Expose execution meta | Partial via `vtl-prov` / SDTH; runtime metrics still open |

### L — large (multi-sprint)

| Issue | Notes |
| --- | --- |
| [#316](https://github.com/InseeFr/Trevas/issues/316) Temporal types & operators | Types + `fill_time_series`, `time_agg`, `datediff`/`dateadd`, calendar helpers, … |
| [#397](https://github.com/InseeFr/Trevas/issues/397) hierarchy (roll-up) | `check_hierarchy` exists; hierarchical aggregation still :x: in coverage |
| [#523](https://github.com/InseeFr/Trevas/issues/523) VTL 2.2 | Grammar regen, visitors, TCK 2.2 |
| [#437](https://github.com/InseeFr/Trevas/issues/437) Spark Catalyst plan growth | Performance / plan hygiene on wide datasets |

### XL / research (parked)

| Issue | Notes |
| --- | --- |
| [#167](https://github.com/InseeFr/Trevas/issues/167) Nullable refactor (XXL) | Cross-cutting type system |
| [#377](https://github.com/InseeFr/Trevas/issues/377) VTL ↔ Substrait | Strategic, not near-term TCK |

### Needs decision (stale / external / TCK-only)

Many are 2024 “Needs more information” or labelled `TCK issue`. Prefer closing as **not planned** or **waiting on TCK/spec** rather than leaving forever:

| Issue | Label hint |
| --- | --- |
| [#330](https://github.com/InseeFr/Trevas/issues/330) Null in logical operators | TCK / semantics |
| [#331](https://github.com/InseeFr/Trevas/issues/331) Case-insensitive names | Spec vs Trevas choice |
| [#332](https://github.com/InseeFr/Trevas/issues/332) Calculation accuracies | Float noise; often TCK tolerance |
| [#334](https://github.com/InseeFr/Trevas/issues/334) Regex syntax | Java vs VTL patterns |
| [#336](https://github.com/InseeFr/Trevas/issues/336) Key projection | Needs repro |

## S progress (2026-12-11)

Implemented on branch `fix/s-issues-numeric-temporal` (no GH issue closes from the agent):
#407, #408, #340, #341, #335.

Left aside (not code / not actionable here): #238 (external SDMX.org page), #327 (needs repro).

### Follow-up (2026-12-11)

| Issue | Notes |
| --- | --- |
| [#337](https://github.com/InseeFr/Trevas/issues/337) NaNs | Done on `fix/337-nans`: map NaN/±Infinity → `null` (BdI-style; `/0` and `0/0` included). VTL runtime-error-on-`/0` not chosen — same null policy as #341. |

## M progress (2026-12-11)

Implemented on branch `fix/m-set-ops-exists-in` (no GH issue closes from the agent):
#395 `intersect`, #396 `setdiff`, #394 `symdiff`, #388 `exists_in`.

Still open among M: #105 cast remainder, #338/#339 group except/all, #234/#517 join, #432 calc temporal drop, #89 execution meta.

## Suggested near-term order (TCK-friendly)

1. **S** — #407 / #408 / #340 / #341 (unlock TCK leaves quickly)
2. **M** — set ops + `exists_in` done; next #338/#339 or #517
3. **M/L** — #316 temporal + #105 cast remainder (shared type work)
4. Keep watching TCK pass count after each chunk; refresh goldens/docs coverage tables in the same PR
