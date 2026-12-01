# Review of the current ArcaneQuant architecture

## Assignment

On 2026-11-29 the orchestrator assigned architecture-qa to trace the working checkout for researchers and desktop contributors. Deliver a navigable snapshot with public inputs, owners of state, persistence boundaries, observable outputs and evidence. The agent owns the [snapshot](<../maps/ArcaneQuant Architecture and Data Flow - v0.7.1 - mk1.md>), [role index](../project.md), this task record and its [checkpoint](../working/architecture-map-2026-11-29.md). The orchestrator owns the [shared plan](../../../plans/architecture-map-2026-11-29.md) and accepts the handover.

## Decisions and evidence

- 2026-11-29, orchestrator and architecture-qa — Use v0.7.1 mk1 to capture the current local edits. The release comparison is tag 0.7.0. The accepted scope covers acquisition, persistence and extraction, model execution, desktop surfaces and maintenance entry points. Use synthetic or checked-in data for local checks and source-trace external services.
- 2026-11-29, architecture-qa — `git diff 0.7.0 -- arcanequant/quantlib/__init__.py pyproject.toml`, `git diff --stat 0.7.0 -- arcanequant main.py pyproject.toml` and inspection of the changed function-local imports show that the public symbol list is intact. The tag uses older mixed-case relative imports in several function bodies. The working tree uses top-level `quantlib` at those sites. Model-engine, reference and desktop sources match the tag. No runtime comparison against a separate tag checkout was claimed.

## Checks run from the repository root

Python was the installed CPython 3.13.7 executable, with pandas 3.0.5. The shell's `python` alias could not launch. Invoking the installed executable directly worked. Python examples here use `python` to denote that interpreter.

| Path checked | Input, independent expectation and observed result |
| --- | --- |
| Monthly JSON and CSV → researcher | Loaded the [manifest](../../../../data/StockHistData/dataManifest.json), then read MSFT / 15 / 2022-01 using `loadData_fromcsv`. The manifest cell was 1. The frame had 1,268 rows and six columns. The first two stored timestamps were 19:45 and 19:30 on January 31, with closes 302.2047 and 301.8538 and volumes 6150 and 5629, matching the [raw CSV](../../../../data/StockHistData/MSFT/MSFT_15_2022-01.csv). Datetime conversion returned timezone-naive `datetime64[us]`. Separately, `meta=True` with default conversion returned the [metadata](../../../../data/StockHistData/MSFT/MSFT_15_2022-01_meta.csv) with `MSFT`, `15min` and `US/Eastern`. Combining `meta=True` with `convert_DateTime=True` raised `TypeError` while assigning a Timestamp into the metadata column of dtype `str`. |
| Stock frame ↔ SQL-shaped frame | Passed the first two bars through `DFtoSQLFormat(frame.copy(), "stock", ("MSFT", 15))`, checked the added ticker/interval values, then used `SQLtoDFFormat(..., "stock", convertDatetime=True)`. `pandas.testing.assert_frame_equal` confirmed both original rows, columns and dtypes. This exercises the in-memory conversion only. |
| Month → engine asset → model result | The [snapshot example](<../maps/ArcaneQuant Architecture and Data Flow - v0.7.1 - mk1.md#research-execution>) executed `max` on `Reference("bars", ["Volume"])`. The result 8,181,517 matched an independent `csv.DictReader` pass across the complete file. Replaced `bars` with `pd.DataFrame({"Volume": [17, 53, 8]})` and called the same named process again. Its return value and stored `peak` became 53. |
| Public range and download calls | Ran `ExtractData("stock", "2022-01-31 19:30", "2022-01-31 19:45", manifest, Ticker="MSFT", Interval=15)` and `DownloadIntraday(["DEMO"], [15], ["2022-01"], "unused", dataManifest=manifest)` after `from arcanequant import ...`. Each raised `ModuleNotFoundError` with `exc.name == "quantlib"`. A mocked `requests.get` recorded zero calls. |
| Full-sync failure and retry | The experiment below used a real one-month local inventory and intercepted SQL clear/save. Both attempts validated the file, called clear once, then raised `AttributeError` on `None.loc`. Each reached zero saves. `SQLClear` delegates to a committing `ExecuteSQL` in source. Live database state is inferred. |
| Desktop selection → rendered cell | Orchestrator's independent offscreen check entered `main.main()`, loaded the sample manifest into the backend, set the QML selection to MSFT / 5 / 2022 / 01 with metadata unchecked, activated **Extract Unit Data** and selected the stock tab. The table held 3,581 × 6 cells. Its visible delegates showed `2022-01-31 19:55:00` and `3045`, matching the [five-minute fixture](../../../../data/StockHistData/MSFT/MSFT_5_2022-01.csv). |
| Repository tests | Architecture-qa ran `python -m pytest -q tests/test_engine_operation.py tests/test_references.py tests/test_sql_keys_query_generator.py` and observed 191 passes, 26 warnings. The orchestrator ran the documented offline suite with a fresh pytest base temp directory and process-scoped PowerShell RemoteSigned, and reported 200 passes, 26 warnings. |

### Reproducing the full-sync observation

Run on a source checkout with its dependencies from the repository root. Both database-writing functions are intercepted, and the fixture uses a temporary directory.

```python
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory
from unittest.mock import patch
from arcanequant import DataManifest, SQLSync

source = Path("data/StockHistData/MSFT/MSFT_15_2022-01.csv")
with TemporaryDirectory() as tmp:
    ticker_dir = Path(tmp, "MSFT")
    ticker_dir.mkdir()
    copyfile(source, ticker_dir / source.name)
    manifest = DataManifest(directory=tmp + "/", SQLengine=object())
    manifest.setValue("MSFT", 15, "2022-01", 1)
    manifest.saveManifest(echo=False)
    for attempt in range(2):
        with (
            patch("arcanequant.quantlib.sql_manager.SQLClear") as clear,
            patch("arcanequant.quantlib.sql_manager.SQLSave") as save,
        ):
            try:
                SQLSync(manifest, fastSync=False)
            except AttributeError as exc:
                assert exc.name == "loc" and exc.obj is None
            else:
                raise AssertionError("Expected full-sync inventory lookup to fail")
            clear.assert_called_once()
            save.assert_not_called()
```

## Handover

The [map](<../maps/ArcaneQuant Architecture and Data Flow - v0.7.1 - mk1.md>) records each current boundary and its verification level. No live PostgreSQL refresh, API download, release publication, package installation or Python 3.14 run was performed. The [findings index](../project.md) identifies affected consumers and source owners. Production changes fall outside this documentation assignment. There is no disputed acceptance result.

2026-11-29 23:46 UTC — Architecture-qa checked the four new Markdown files for trailing whitespace, balanced code fences and 60 local file, heading or line links. Both Python examples ran verbatim from their Markdown fences, including the two-attempt full-sync reproduction. Ready for orchestrator review.

2026-11-29 23:47 UTC — On orchestrator review, architecture-qa added the provider and downloader to the overview diagram, labeled the source-traced writes to both stores, and verified the new edges and legend against the acquisition path. The SQL refresh paragraph now begins with fast-sync behavior.

2026-11-29 23:48 UTC — The orchestrator rendered both diagrams in VS Code. The top-down overview measured 933 × 854 pixels, and architecture-qa adopted that layout. The orchestrator accepted the snapshot and evidence. The role index and restart checkpoint are current. No dependencies or requested edits remain.
