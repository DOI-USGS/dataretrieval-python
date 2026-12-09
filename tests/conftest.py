"""
Shared setup for the dataretrieval test suite.

* Loads ``pytest-httpx`` against ``httpx2``. The plugin imports ``httpx``,
  so ``httpx2.alias_httpx()`` runs first and that import resolves to
  ``httpx2``. Autoloading the plugin is disabled in ``pyproject.toml``
  (``-p no:pytest_httpx``) because it would import ``httpx`` before this file
  runs, so its fixture and hook are imported here instead. Drop both once
  pytest-httpx supports httpx2 (Colin-b/pytest_httpx#239).
* Relaxes ``pytest-httpx``'s strict-mode flags so unconsumed mocks and
  unmatched requests don't fail the suite (keeps mocked-URL setup terse).
* Pins the chunker env for every test (see ``_pin_chunker_env``), so
  chunk dispatch is deterministic and mocked retries measure attempt
  counts. Concurrency and retry tests opt in by re-setting the env vars
  inside their body via ``monkeypatch.setenv``.
"""

from __future__ import annotations

import importlib.util

import httpx2
import pytest

import dataretrieval
from dataretrieval import configuration

httpx2.alias_httpx()

# Re-exported so pytest finds the fixture and the marker registration here.
from pytest_httpx import httpx_mock, pytest_configure  # noqa: E402, F401


def pytest_collection_modifyitems(config, items):
    """Apply relaxed ``pytest-httpx`` strict-mode settings to every test
    so unconsumed mocks and unmatched requests don't fail the suite."""
    marker = pytest.mark.httpx_mock(
        assert_all_responses_were_requested=False,
        assert_all_requests_were_expected=False,
        can_send_already_matched_responses=True,
    )
    for item in items:
        item.add_marker(marker)


@pytest.fixture(autouse=True)
def _pin_chunker_env(monkeypatch, tmp_path):
    """Pin every test to one connection, no retries, and no stall budget.

    Production defaults ``API_USGS_CONCURRENT`` to 32,
    ``API_USGS_RETRIES`` to 4, and ``API_USGS_STALL_TIMEOUT`` to 60 s.
    Pinning ``API_USGS_CONCURRENT=1`` keeps chunk dispatch
    deterministic for the mocked suite, and ``API_USGS_RETRIES=0`` makes
    a single transient raise immediately, with no retry. Concurrency and
    retry tests opt in by overriding the env inside their body.

    The fixture also pins ``API_USGS_STALL_TIMEOUT=0``, so an opting-in retry test
    measures attempt counts. Left at the production 60 s, the real time the mocked
    attempts consume would cap the retries of a test that sets ``API_USGS_RETRIES``,
    without any signal, which is flaky on a busy CI machine and lets a passing
    retry test conceal a stall-budget bug. Tests of the budget itself set it explicitly.
    """
    monkeypatch.setenv("API_USGS_CONCURRENT", "1")
    monkeypatch.setenv("API_USGS_RETRIES", "0")
    monkeypatch.setenv("API_USGS_STALL_TIMEOUT", "0")
    # Point DATARETRIEVAL_CONFIG at a path that does not exist, so a developer's
    # real ~/.dataretrieval/config.toml (which may contain an API key or a raised
    # concurrency) can never influence a test run. Config tests opt in by
    # pointing the variable at a file they wrote.
    monkeypatch.setenv("DATARETRIEVAL_CONFIG", str(tmp_path / "no-such-config.toml"))
    configuration._reset_file_cache()


@pytest.fixture
def bulk_off():
    """Run the test with the Water Data ``bulk`` setting ``"off"``.

    For a test of the API path of ``get_daily`` or ``get_continuous``. Under the
    default, ``"auto"``, a large query reads the files instead, and a query the
    files can answer returns no record id (ADR 0014).
    """
    from dataretrieval.waterdata import WaterdataConfiguration

    with dataretrieval.configure(WaterdataConfiguration(bulk="off")):
        yield


@pytest.fixture
def no_pyarrow(monkeypatch):
    """Run the test as if pyarrow, which reads the Water Data files, were absent."""
    find_spec = importlib.util.find_spec
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name, *a: None if name == "pyarrow" else find_spec(name, *a),
    )
