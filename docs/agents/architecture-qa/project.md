# Architecture-QA project notes

The role owns the review evidence, architecture maps and snapshot history under this directory. The research library owns market data, persistence and model execution. The frontend owns Qt interaction and tables. The [role rules](rules.md) define review permissions and snapshot naming.

## Snapshot history

| Date | Snapshot | Revision and review |
| --- | --- | --- |
| 2026-11-29 | [Architecture and data flow, v0.7.1 mk1](<maps/ArcaneQuant Architecture and Data Flow - v0.7.1 - mk1.md>) | Accepted by the orchestrator. `master` at `f8de27a` plus working-tree changes, compared with tag `0.7.0`. [Task, evidence and verification limits](tasks/architecture-map-2026-11-29.md) |

## Findings index

| Affected workflow and owner | Evidence, decision and status |
| --- | --- |
| Range reads and API download from a research script. Data library owner. | [Public call evidence](tasks/architecture-map-2026-11-29.md#checks-run-from-the-repository-root) reproduced the top-level `quantlib` import failure before I/O. Documented in mk1. |
| Full SQL refresh and retry. SQL storage owner. | [Call-order reproduction](tasks/architecture-map-2026-11-29.md#reproducing-the-full-sync-observation) observed a clear followed by an unset inventory lookup on both attempts. The database writes were mocked. Documented in mk1, with live persistence unverified. |
| Monthly data with converted metadata, including the desktop checkbox. Manifest library owner. | [Monthly fixture result](tasks/architecture-map-2026-11-29.md#checks-run-from-the-repository-root) reproduced the metadata dtype error on pandas 3.0.5. Documented in mk1. |
| Desktop download button. Frontend owner. | [QML click handler](../../../arcanequant/fend/DataController.qml) is empty. [Desktop trace and verification](<maps/ArcaneQuant Architecture and Data Flow - v0.7.1 - mk1.md#desktop-controls-and-displayed-state>) records the working unit-data route and the unwired action. |
