# ArcaneQuant architecture and data flow

**2026-11-29 · v0.7.1 mk1 · working tree on `master` at `f8de27a` · comparison tag `0.7.0`**

ArcaneQuant has two main entry points. A researcher imports the Python library to read market data and execute named operations on in-memory assets. A desktop user launches `main.py` to choose a manifest, load data and inspect tables. The shared unit of market data is one ticker, one bar interval in minutes and one calendar month. A pandas DataFrame is the handoff from storage to either consumer. The researcher explicitly assigns that frame to a model engine. [Python exports](../../../../arcanequant/__init__.py) · [Desktop entry](../../../../main.py) · [Version configuration](../../../../.bumpversion.cfg)

```mermaid
flowchart TD
    provider["Alpha Vantage"] -.->|"intraday response"| download["DownloadIntraday"]
    download -.->|"CSV pair and JSON inventory"| files["Local JSON and CSVs"]
    download -.->|"bars, metadata and availability"| pg["PostgreSQL tables and views"]
    researcher["Python caller"] -->|"ticker, interval, month"| manifest["DataManifest"]
    desktop["Qt Quick controls"] -->|"selection"| backend["Backend"]
    backend -->|"load manifest or month"| manifest
    files -->|"availability, bars, metadata"| manifest
    pg -.->|"availability and selected rows"| manifest
    manifest -->|"monthly DataFrame"| researcher
    manifest -->|"manifest or monthly DataFrame"| backend
    backend -->|"Qt table and tab models"| table["QML TableView"]
    researcher -->|"assign frame and execute process"| engine["ModelEngine"]
    engine -->|"returned value or named asset"| researcher
```

Solid arrows show paths exercised from the checkout. Dashed arrows trace the provider, storage writes and database reads in source. The download call stopped before HTTP in the verified environment. [Review evidence](../tasks/architecture-map-2026-11-29.md)

## Acquisition, inventory and local reads

| Boundary | What crosses it and who owns the result |
| --- | --- |
| Request → provider | `DownloadIntraday` accepts tickers, intervals, months, an API key and a save mode. It checks the manifest before requesting Alpha Vantage intraday history. Complete historical months are skipped. Missing, incomplete and current months are requested. The response splits into a bar frame and a metadata frame. The public call currently stops at a package import before the HTTP request. [Downloader](../../../../arcanequant/quantlib/data_manager.py#L29) |
| Provider response → storage | In `direct` mode the writer saves `<ticker>/<ticker>_<interval>_<YYYY-MM>.csv` and its `_meta.csv` companion, sets the availability cell and writes JSON. `database` routes the frames to SQL. `both` uses the direct manifest as its starting inventory. Metadata, bars and inventory are separate writes, so a failure can leave them at different stages. [Write sequence](../../../../arcanequant/quantlib/data_manager.py#L201) |
| Inventory → month | `DataManifest.DF` indexes rows by `(Ticker, Interval)` and columns by `YYYY-MM`. Values are 0 for missing, 1 for present/complete and 2 for present/incomplete. The object also holds the directory, manifest filename and optional SQLAlchemy engine. Direct JSON loading restores the tuple keys as a pandas MultiIndex. Validation checks the bar files for known cells. The direct loader constructs paths by concatenation, so the directory string needs a trailing separator. [Manifest and loader](../../../../arcanequant/quantlib/data_manifest_manager.py) · [Sample inventory](../../../../data/StockHistData/dataManifest.json) |
| Month → Python | `loadData_fromcsv` reads one file in stored row order and returns `DateTime, Open, High, Low, Close, Volume`. With `meta=True` it also reads the metadata frame. Metadata includes the provider's time zone and bar interval. With conversion enabled, the bar timestamps are timezone-naive pandas datetimes. On pandas 3.0.5, requesting both metadata and datetime conversion raises a `TypeError` assigning the converted refresh timestamp to a string column. [Bar fixture](../../../../data/StockHistData/MSFT/MSFT_15_2022-01.csv) · [Metadata fixture](../../../../data/StockHistData/MSFT/MSFT_15_2022-01_meta.csv) |

`ExtractData` is the range API. The CSV branch intersects the requested months with the **already loaded** inventory, reloads the JSON, then stitches together the advertised files. The SQL branch queries the relevant view. For market bars, both branches use inclusive period bounds, then the caller's condition and equality filters. Stock postprocessing drops `Ticker` or `Interval` when that field has a single value. The code does not sort the final series chronologically. In this checkout, calling `ExtractData` from the normal package import raises `ModuleNotFoundError: quantlib` before either branch runs. The same bare import pattern affects SQL-backed monthly and manifest operations. [Range selection](../../../../arcanequant/quantlib/data_manager.py#L259) · [Frame conversion](../../../../arcanequant/quantlib/sql_manager.py#L1152) · [Monthly SQL loader](../../../../arcanequant/quantlib/data_manifest_manager.py#L339)

## PostgreSQL representation and refresh

```mermaid
flowchart TD
    direct["JSON inventory + monthly CSVs"] -->|"SQLSync validates local inventory"| sync["SQLSync"]
    sync -->|"selected bar and metadata frames"| fmt["DFtoSQLFormat"]
    fmt -->|"ticker, integer interval, month context"| save["SQLSave"]
    sync -->|"availability matrix saved last"| save
    save -->|"keyed upserts"| fact["marketTable, metaTable, manifestTable"]
    dims["tickerTable, dateTable, timeTable"] -->|"symbol and timestamp lookup"| views["stockData, metaData, manifestData"]
    fact -->|"bars, metadata, month columns"| views
    views -->|"filtered SQL rows"| extract["ExtractData / DataManifest"]
```

This diagram follows the write and read calls in source. `SQLEstablish` rebuilds six tables and the three views. `SQLSetup(new=True)` also provisions test infrastructure and applies keys. `SQLSave` maps symbols to ticker IDs, splits bar timestamps into date and time IDs, and adds month columns as the manifest grows. The bar primary key is ticker ID, interval, date ID and time ID. The views reconstruct a symbol and timestamp for readers. The metadata view also restores interval labels such as `15min`. [Schema, keys and views](../../../../arcanequant/quantlib/sql_manager.py#L27)

Fast sync reads the SQL inventory, validates the direct inventory and skips cells already marked complete in SQL. Full sync calls `SQLClear`, which commits deletion of market, metadata, manifest and ticker rows while retaining the date/time dimensions. For a nonempty inventory the full-sync loop then accesses `.loc` on an unset SQL inventory. In a local check with only SQL writes mocked, the initial attempt and retry each called clear once and reached zero saves. An actual database can therefore lose the previous readable rows at that point. Database contents after a real failure were not measured. [Sync and clear](../../../../arcanequant/quantlib/sql_manager.py#L497) · [Transaction handling](../../../../arcanequant/quantlib/sql_manager.py#L1068) · [Verification record](../tasks/architecture-map-2026-11-29.md)

## Research execution

A `ModelEngine` owns five dictionaries for assets, aliases, functions, processes and pipelines. A `Process` binds an operation to positional and keyword inputs and an optional output name. `executeProcess(name)` selects that process. It resolves each top-level `Reference` against the engine's current state and walks its path, such as a DataFrame column. A `Deferred` passes its wrapped reference to the callable. An operation may be a callable, a registered function with source metadata, or a name in the function store. The process can return its result and write it to `engine.assets[output_dest]`. `Pipeline` is a placeholder in this revision. [Engine and process](../../../../arcanequant/quantlib/model_manager.py) · [Reference and Deferred](../../../../arcanequant/quantlib/resolution.py) · [Registered operations](../../../../arcanequant/quantlib/operation.py)

For example, from the repository root this process returned **8,181,517**, the largest volume in the January 2022 MSFT 15-minute fixture. Replacing `bars` with a DataFrame containing volumes `[17, 53, 8]` and running the same process returned **53** and replaced the stored `peak`.

```python
from arcanequant import DataManifest, ModelEngine, Process, Reference

manifest = DataManifest(directory="data/StockHistData/")
bars = manifest.loadData_fromcsv("MSFT", 15, "2022-01", echo=False)
engine = ModelEngine()
engine.assign("bars", bars)
engine.add_process(Process("volume_max", max, [Reference("bars", ["Volume"])], output_dest="peak"))
peak = engine.executeProcess("volume_max")
```

## Desktop controls and displayed state

`main.py` imports the frontend. Its startup creates a Qt application, exposes `backend`, `dfModel` and `tabModel` as QML context properties, loads `SimpleView.qml` and enters the event loop. The manifest controller creates or loads the active `DataManifest`. The backend updates the manifest table and ticker/month/year choices. A database connection is held both by the manifest and by the backend. [Startup](../../../../arcanequant/fend/app.py) · [Window composition](../../../../arcanequant/fend/SimpleView.qml) · [Manifest controller](../../../../arcanequant/fend/DataManifestController.qml)

| User action | Handler and visible result |
| --- | --- |
| Choose a ticker, interval and month, then **Extract Unit Data** | The control checks availability, then calls `_loadData_fromcsv` or `_loadData_fromsql`. The backend wraps each returned frame in a `DataFrameModel` and appends a named entry to `TabListModel`. Selecting the new tab displays stringified cell values and headers. The metadata checkbox requests a second tab and enables the metadata conversion path described above. [Selection](../../../../arcanequant/fend/DataController.qml#L258) · [Monthly load slot](../../../../arcanequant/fend/backend_interfacer.py#L223) · [Tabs and table delegates](../../../../arcanequant/fend/TabView.qml#L193) |
| Choose a date range, target tickers and intervals, then **Extract Data** | `_ExtractData` calls the library range API with a membership filter. A successful call adds a result tab. The current package-import failure prevents that result from reaching the view. [Data controller](../../../../arcanequant/fend/DataController.qml) · [Backend](../../../../arcanequant/fend/backend_interfacer.py) |
| Select **Download Intraday** or a database action | The download button has an empty click handler. SQL sync calls `_SQLSync` and reloads the SQL manifest on success. The SQL controller also exposes setup and clear actions. [Data controller](../../../../arcanequant/fend/DataController.qml) · [SQL controller](../../../../arcanequant/fend/SQLController.qml) |

The orchestrator exercised the window offscreen through `main.main()`. After loading the sample manifest, selecting MSFT, 5 minutes, January 2022, and leaving metadata unchecked, **Extract Unit Data** opened a 3,581-row, six-column stock tab. The visible QML cell text included `2022-01-31 19:55:00` and volume `3045`, matching the first CSV row. [Five-minute fixture](../../../../data/StockHistData/MSFT/MSFT_5_2022-01.csv) · [Review evidence](../tasks/architecture-map-2026-11-29.md)

## Checkout and verification

The configured Python target is 3.14. This snapshot exercised a source checkout on Python 3.13.7 with pandas 3.0.5. The top-level import eagerly loads scientific and database dependencies. The notebooks contain research examples, including older module spellings. The public export lists and model/desktop sources match the latest local release tag `0.7.0` in substance. The current local edits change several delayed imports in data and SQL-backed manifest paths and remove `ModelManager_old.py`. For releases, the PowerShell workflows manage the version, changelog and signed Git operations. [Contributor setup](../../../../CONTRIBUTING.md) · [Package metadata](../../../../pyproject.toml) · [Exports](../../../../arcanequant/quantlib/__init__.py) · [Research notebook](../../../../DataAnalysis.ipynb) · [Branch publication](../../../../commit_branch_guide.md)

Verification included the archived monthly CSV and its metadata, an in-memory stock format round-trip, repeated model execution after rebinding, QML cell values, the failing public import paths, and full-sync call order with database writes mocked. The orchestrator ran the full offline contributor suite, which passed **200 tests**. Live Alpha Vantage and PostgreSQL were outside this snapshot's runtime checks. [Task evidence and verification limits](../tasks/architecture-map-2026-11-29.md) · [Snapshot history](../project.md)
