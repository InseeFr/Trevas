# TCK CSV loader notes

Local TCK runner lives in the `coverage` module.

- How to refresh the TCK zip and run tests: [coverage/README.md](../coverage/README.md)
- Issue triage / S·M·L roadmap: [README.md](./README.md)

CSV dataset loading for TCK examples is exercised through the Trevas CSV / SDMX paths used by `fr.insee.vtl.coverage.TCKTest`. Prefer fixing loader bugs with a failing TCK leaf id in the PR description.
