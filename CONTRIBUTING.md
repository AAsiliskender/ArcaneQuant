# Contributing to ArcaneQuant

Anyone with repository access can open an issue to report a bug or propose a feature. Include the version or commit, the expected and observed behavior, and a small example another researcher can run. For market data, specify the ticker, bar interval, and time window if they affect the result. Pull requests are open to invited collaborators. Use the team's private maintainer channel for suspected vulnerabilities or exposed credentials.

## Set up a source checkout

The team targets **Python 3.14** and uses pip. From the repository root in Windows PowerShell, create and activate a virtual environment, then install the packages used by the library and tests:

```powershell
py -3.14 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install pandas numpy matplotlib scipy statsmodels requests SQLAlchemy psycopg2-binary python-dotenv beautifulsoup4 colorama pytest typeguard tabulate
python -c "from arcanequant import DataManifest, ModelEngine, Reference"
```

The import is a smoke check for the source checkout. The top-level package imports the scientific and database libraries even for model-only work. Install the Qt bindings for desktop work with `python -m pip install PySide6`. If shell policy prevents activation, use `.\.venv\Scripts\python.exe` in place of `python` for the pip and pytest commands.

These commands install dependencies directly and run the code from the checkout. The [package metadata](pyproject.toml) currently omits a project version, includes standard-library modules among its dependencies, and omits the imported `typeguard` package. The source checkout has been exercised on Python 3.13.7. Clean installation and execution on the team's 3.14 target still need verification.

## Running tests

For a focused model change, start with `python -m pytest tests/test_engine_operation.py tests/test_references.py`. For all tests that run without a PostgreSQL service or a market-data API key, use:

```powershell
python -m pytest tests --ignore=tests/test_sql_execution.py --ignore=tests/test_sql_integration.py
```

This includes SQL query generation and the branch-publication tests. The latter create disposable local Git repositories, use test doubles for signing and GitHub, and skip when Git or PowerShell is unavailable. PowerShell must be able to run the locally generated test scripts.

**The full suite needs a disposable PostgreSQL database.** The [shared fixture](tests/test_sql_execution.py) reads `testSQLlogin.env` from the process working directory. Its teardown drops `testTable1`, `testTable2`, and `testTable3` with `CASCADE`. Check the database name and host before running these tests. Give the test role permission to create and drop tables in that database.

With a disposable instance configured for the repository's test settings, run `python -m pytest` from the root. The root `testSQLlogin.env` is tracked. To use private credentials, place a separate `testSQLlogin.env` in a private directory outside the checkout, using [the SQL example](SQLlogin_example.env) for the field names. With the virtual environment active, capture the tests path in PowerShell before changing to that directory:

```powershell
$aqTests = (Resolve-Path .\tests).Path
$aqTestConfig = Read-Host 'Private directory containing testSQLlogin.env'
Push-Location -LiteralPath $aqTestConfig -ErrorAction Stop
try { python -m pytest $aqTests } finally { Pop-Location }
```

Report the test command, interpreter version, and any skips or environment failures. Use the selected release procedure's full-suite and verification instructions when publishing a release.

## Preparing a change

1. Describe the observable outcome. Follow the [agent instructions](AGENTS.md) for compatibility and review and the [planning guide](PLANS.md) for work records. New systems and substantial reworks or major refactors need a permanent system spec. Routine fixes and individual utility functions need no spec of their own.
2. Trace the change through its public entry point. Test existing callers or stored formats where relevant. Update affected docstrings, usage guidance, and examples with the code in the same PR.
3. In the PR, explain the problem, the change, and the evidence that it works. Link the issue if there is one. Include relevant sample inputs, the expected result, tests run, and anything a reviewer still needs to verify. Run `git diff --check` and inspect new files as well as tracked changes.

For a versioned branch PR, follow the [branch publication guide](commit_branch_guide.md). The script stages **all nonignored pending changes**, including untracked files. Inspect `git status --short` before running it and keep unrelated work out of the publishing checkout. The workflow needs Git, PowerShell, `bump2version`, and GPG signing. Authenticated GitHub CLI enables automatic PR creation. Run the release checks before invoking the script. Branch publication opens the PR when available; merging and release tagging are separate steps.

## Security checklist

- Use synthetic inputs or the repository's approved sample data for reproductions. Before sharing, inspect notebooks and their saved outputs, logs, tracebacks, URLs, connection strings, and diffs for sensitive data. Use placeholder credentials in tracked fixtures.
- Keep private database and API credentials in local configuration. Use disposable services for integration tests. For changes to SQL writes, sync, repair, or release scripts, review the target and the effect of a partial failure or retry.
- Explain why a dependency is needed, check which package pip will install, and identify the affected library, desktop, or test path. Record the versions used for a reported regression.
- Report sensitive findings through the team's private maintainer channel with a sanitized description. If a credential was exposed, contact its owner privately so it can be revoked or rotated. Keep secret values and undisclosed exploit details out of issues and PRs.
