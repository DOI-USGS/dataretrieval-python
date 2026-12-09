# AGENTS.md

## Start here
- **`CONTEXT.md` is the shared vocabulary**: getter, query, chunk, plan, fan-out,
  page, adapter, facade, leaf, transport, collection, profile, effective
  configuration, and the legacy names that are deliberately not renamed. Read it
  before writing code, docstrings, or commit messages. It defines two
  kinds of term, which bind differently (ADR 0013). A **core** term is ours
  and has one name everywhere *including identifiers*, so a name in the
  code that conflicts with it is a defect. A **domain** term (*monitoring
  location*, *collection*) is fixed for prose only: each adapter uses its
  service's parameter names, so WQP's `siteid` and `Station`
  are that service's vocabulary rather than drift. A **standard** term
  (*pagination*, *concurrency*, *semaphore*) keeps its computer-science
  meaning and replaces any paraphrase in prose. Each entry states which kind
  it is.
- Architectural decisions and their rationale: `docs/source/architecture/decisions/`
  (ADRs, referenced by number throughout the code and by `.importlinter`).
- Contributor workflow, style, and the quality gates in detail: `CONTRIBUTING.md`.

## How the tree is organized
Use `ls`/`grep` for the file list; what follows is the placement logic, so you
can predict where a thing is defined.

- `dataretrieval/`: the public surface is one *adapter* module per service,
  named for the service (`nldi`, `nwdc`, `ngwmn`, `streamstats`, and `wqp`);
  each defines that service's URLs, parameters, and response
  formats. `waterdata/` is the one adapter large enough to be a package, split by
  collection family; its `api.py` is a compatibility facade containing no logic.
  Everything else in the package is shared code the adapters depend on:
  configuration, credentials, progress, exceptions, code tables, response
  formats. Shared code below the adapter layer must not reference any
  particular service.
- `dataretrieval/ogc/`: the OGC API protocol code (chunk planning,
  filters, request building, response shaping). Shared by the two OGC services
  only; `.importlinter` rejects any other importer.
- `dataretrieval/transport/`: service-neutral request code (HTTP, retry,
  pagination, fan-out). It names no service and no protocol, and is not public API.
- Leading-underscore top-level modules are private; the dependency-free *leaves*
  are at the bottom of the stack so anything may use them without importing the
  rest of the package. Check for an existing leaf before writing a small helper.
- **`.importlinter` records where every module belongs.** Its `layers` contract
  lists every top-level module in dependency order and is `exhaustive = True`,
  so it is both the authoritative statement of where a module belongs and the
  thing that fails when a new module has not been placed. Read it before adding
  a module or an import.
- `tests/`: flat, one `*_test.py` per module or concern, organized into four
  dependency-oriented layers (public contract, adapter contract, component,
  cross-component) that `tests/contracts/README.md` defines and assigns files to.
  `architecture_test.py` contains the fitness functions a boundary checker
  cannot express (symbols, `__all__`, AST shape, cycles); pure module-to-module
  direction belongs in `.importlinter` instead.
- `docs/source/`: `reference/` (one page per public module), `userguide/`
  (prose topics), `architecture/` (overview + ADRs), `meta/` (project docs),
  `examples/` (`.nblink` files pointing at `demos/`; the docs build executes them).
- `demos/`: one notebook per Water Data collection or topic, plus
  `hydroshare/` with matching notebooks per service for HydroShare, and
  `nwqn_data_pull/` as a non-notebook batch-pipeline example. When adding a
  collection, add a demo alongside the existing ones and an `.nblink` in
  `docs/source/examples/`.

## Not part of the repo
- `R/`, `experiments/`, `build/`, `dist/`, `.kiro/`, and any `Untitled*.ipynb` or
  `*_test.ipynb` at the top level are untracked local scratch. Don't edit,
  commit, or cite them.
- Exclude `.claude/worktrees/` from searches and edits; stale worktrees there
  add spurious results.

## Environment
- `pip install .[test,nldi]` (CI uses pip, not uv, despite `uv.lock`).
  Docs: `pip install .[doc,nldi]`. Gates: `pip install -e .[metrics]`.
- Python >= 3.11 and pandas >= 3; the CI test matrix is 3.11, 3.13, 3.14.

## Commands
- Lint: `ruff check .` and `ruff format --check .`
  (`pip install -e '.[lint]'` installs the pinned version;
  keep the `.pre-commit-config.yaml` revision aligned with it).
- Tests: `coverage run -m pytest tests/ && coverage report`, or focused like
  `pytest tests/waterdata_test.py::test_mock_get_samples`. `coverage report` is
  a merge gate: branch coverage with a `fail_under` ratchet in
  `[tool.coverage.report]`. Cover the uncovered *branch*, not the number. A
  test written only to mark a line as covered catches nothing and adds
  maintenance. If a path is unreachable, add it to `exclude_also`
  with a reason, or leave the ratchet unchanged.
- Types: `mypy` (`strict = true` in `pyproject.toml`; CI runs it over the
  PR-merged-into-main, so bare `dict`/`list` annotations fail there even if they
  pass on your branch).
- Structure: `lint-imports`, `xenon --max-absolute C --max-modules B --max-average A dataretrieval`,
  and `complexipy dataretrieval` (max complexity 10). All three gate merges.
- Docs: install docs deps, `ipython kernel install --name "python3" --user`, then
  `make html` from `docs/`. `make docs` adds doctest+linkcheck (network-dependent).

## Testing notes
- The suite is offline by default: `addopts = "-m 'not live'"`. Tests marked
  `@pytest.mark.live` call real USGS services and run on a schedule
  (`.github/workflows/live-api.yml`); run them locally with `pytest tests/ -m live`.
- HTTP is mocked with `pytest-httpx`'s `httpx_mock` fixture plus fixtures under
  `tests/data/`; keep new API tests offline. Until pytest-httpx supports
  `httpx2`, `tests/conftest.py` aliases `httpx` to `httpx2` and loads the
  plugin itself (its docstring says why).
- `tests/conftest.py` relaxes the fixture's strict-mode defaults and pins the
  fan-out env (`API_USGS_CONCURRENT=1`, `API_USGS_RETRIES=0`,
  `API_USGS_STALL_TIMEOUT=0`) plus a nonexistent `DATARETRIEVAL_CONFIG`, so tests
  are deterministic and never read a developer's real config. Concurrency and
  retry tests opt back in via `monkeypatch.setenv` inside the test body.

## Error messages
Most callers here are programs (a script, a pipeline stage, an agent), so a
message is the only channel through which a caller can correct itself. Every
raise states the problem and then the action that fixes it, in that order.

- Name the remedy along with the fault. `"Service not recognized"` gives a caller
  nothing to try next; listing the services it does accept does. For a transport
  failure the remedy is whether to retry, and `transport.pagination.
  paginated_failure_message()` is the model: cause, then `To recover: …`.
- Don't invent a phrasing for a check that recurs. `dataretrieval/_validation.py`
  defines the wording for the shared cases: bad value in a closed vocabulary
  (`require_one_of`), missing argument (`require_argument`), incomplete group
  (`require_together`), and conflicting arguments
  (`require_exactly_one`, `reject_together`). Use one before
  hand-writing a message. A service-specific pointer is not a reason to
  hand-write: every check takes a `remedy=` for the action it cannot derive.
  Every check raises `ValueError`, one class for a bad argument value, so a
  caller catches by error class rather than by which module rejected it.
- `require_argument` returns the narrowed value and `require_exactly_one` the
  selected `(name, value)` pair, so use their results rather than re-testing for
  `None` to satisfy mypy. A second, unreachable message beside the first is
  how the two drift apart.
- **Paste the remedy back before trusting it.** Whatever a message names must be
  a real parameter of the function the *caller* called (not a private helper's
  local, not a prose label), and following it literally must produce a working
  call. Messages that read well have failed all three: `datetime_input` was a
  private local no getter accepts, `configure(Configuration(...))` was a no-op that raised
  nothing because `configure` is a context manager, `pip install
  dataretrieval[nldi]` globs in zsh, and a navigation missing its `data_source`
  wrote `None` into the URL and returned an empty frame. Run the corrected
  call against the real service; wording review does not catch these.
- Shared checks take the caller's argument name. `_validate_data_source`,
  `_format_api_dates`, and `require_one_of` all accept a `name=` so the subject
  of the message is the argument that was passed. A helper that hard-codes
  one noun reports the wrong parameter the moment a second call site reuses it.
- Prefer raising over returning something empty when the library cannot distinguish
  an empty result from a service failure: a caller that gets an empty frame has
  no signal to act on. The only exception, by design, is `nldi._query_nldi`,
  which returns an empty GeoDataFrame for a 200 with a non-JSON body.

## Implementation notes
- HTTP client is `httpx2` (migrated from `requests` in #289); new code uses
  `httpx2` and tests mock with `httpx_mock`.
- Public getters return `(DataFrame, metadata)`.
- `dataretrieval/__init__.py` imports the service modules by name and lists them
  in `__all__`; it does not star-import them, so a getter is accessed through its
  module (`dataretrieval.wqp.get_results`), never from the top level. `nldi` is
  absent because it needs `geopandas` at import time, so it is imported on
  demand. `dataretrieval/waterdata/__init__.py` controls Water Data exports via
  `__all__`.
- The `credentials` leaf is responsible for the `API_USGS_PAT` credential.
  `transport.http.default_headers()` applies it as the `X-Api-Key` header and
  sends it only to the host it belongs to. Never hard-code tokens in examples or tests.
- Water Data request builders translate Python kwargs to API names
  (`skip_geometry` -> `skipGeometry`, `filter_lang` -> `filter-lang`); tests
  assert exact URLs and query params.
- Water Data sends a multi-value OGC filter as CQL2 JSON in a POST body
  (`OgcDialect.lists_as_cql2`): a comma-joined GET works there only for some
  identifier and code parameters, and returns no rows (or HTTP 400 for a numeric
  one) for the rest. With a CQL-text `filter`, the lists are combined into it as
  `IN (...)`. NGWMN uses comma-joined GETs. The OGC edge WAF caps total request
  bytes (URL + body) at ~8200, so `dataretrieval/ogc/chunking.py` auto-splits oversized queries
  across chunks (both GET and POST paths); preserve this when adding new
  list-shaped kwargs.
- NLDI requires `geopandas` at import time (`pip install .[nldi]`); other modules
  fall back to pandas when geopandas is absent.
