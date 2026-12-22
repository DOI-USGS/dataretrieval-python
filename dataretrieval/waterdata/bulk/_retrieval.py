"""Bulk retrieval: the nightly Parquet files for history, the API for changes.

A caller turns a getter's request arguments into a :class:`Query` with
:func:`parse`, or :func:`files_query` when the files may not be able to answer
it, then answers it with :func:`read`. This module is the package's one entry
point for the router (ADR 0014). In short:

1. Send three calls side by side, as one fan-out: a search of the STAC catalog
   for each location's files; the downloads, from the URLs USGS gives the files,
   reading only the rows that match ``time`` and the query's filters on immutable
   columns; and the *change query*, an OGC query for the records changed in the
   last few days.
2. Keep the files the catalog lists, and download any it lists elsewhere.
3. Take each location's *cutoff*: the largest ``last_modified`` in its
   ``current`` file, or in its only file, which is the newest change the
   snapshot contains. A record changed later has a larger ``last_modified``.
   This assumes USGS rewrites a ``historical`` file after one of its records
   changes: a revision that an older ``historical`` file lacks would be missed.
4. Add to the change query what its guess left out: the changes at a location
   whose cutoff is older, the gap between a location's two files, and the whole
   query at locations without a file.
5. Combine, keeping the API's version of any record in both, then apply the
   filters on mutable columns, which a record can change after it is written.

Where one request cannot cover the query's ``time``, the change query is repeated
for each window of time that one can, and the first ``time`` of each location is
asked for before step 1.

The steps are in three modules: :mod:`._query` parses the call, :mod:`._files`
finds and reads the files, and :mod:`._changes` queries the API and merges. This
module runs them.

Limits: the result has no ``daily_id`` / ``continuous_id`` column, which the
files do not contain, and a record deleted from the API since its file was
written is still returned: a deletion has no row for the change query to select.
"""

from __future__ import annotations

import importlib.util
from datetime import timedelta
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast

import httpx2
import pandas as pd

from dataretrieval.transport.fanout import FanOut, JointFanOut
from dataretrieval.waterdata.bulk._changes import (
    call_metadata,
    change_call,
    change_requests,
    first_times,
    merge,
    starts_call,
)
from dataretrieval.waterdata.bulk._files import (
    Downloads,
    catalog_call,
    catalog_points,
    download_call,
    plan_downloads,
)
from dataretrieval.waterdata.bulk._query import Query, accepts, files_query, parse
from dataretrieval.waterdata.catalog import found_items

if TYPE_CHECKING:
    from dataretrieval._response_metadata import BaseMetadata

__all__ = [
    "INSTALL_PYARROW",
    "Query",
    "accepts",
    "files_only_error",
    "files_query",
    "has_pyarrow",
    "parse",
    "read",
]


#: The install command for pyarrow, which reads the files.
INSTALL_PYARROW = 'pip install "dataretrieval[pyarrow]"'


#: How far back the change query asks before the files are read. An active
#: location's file is at most this old. A longer guess saved the second request at
#: other locations, but its larger answer took more time (measured 2026-12-21).
_CHANGES_GUESS = timedelta(days=2)


def has_pyarrow() -> bool:
    """Whether pyarrow, which reads the files, is installed."""
    return importlib.util.find_spec("pyarrow") is not None


def files_only_error(query: Query) -> ValueError | None:
    """The error for ``query`` without pyarrow, if only the files can answer it.

    ``None`` when the API accepts the query's ``time``, so a caller without
    pyarrow can page the API instead.
    """
    if query.time_fits_api:
        return None
    max_days = query.layout.max_days
    return ValueError(
        f"This {query.collection} query needs pyarrow, which is not installed: "
        f"its time is wider than the {max_days:,} days the API accepts, or has "
        "an open start, so only the files can answer it. Install it with "
        f"{INSTALL_PYARROW}, or pass a time of at most {max_days:,} days with a "
        "start and an end date."
    )


def read(query: Query) -> tuple[pd.DataFrame, BaseMetadata]:
    """Return ``(df, md)`` for ``query`` from the files plus the API.

    Raises
    ------
    ImportError
        Without pyarrow, before any request.
    """
    if not has_pyarrow():
        raise ImportError(
            "Reading the published files needs pyarrow, which is not installed. "
            f"Install it with {INSTALL_PYARROW}."
        )
    return _Reading(query).run()


class _Reading:
    """One bulk query: its calls, and what each of them needs of the others.

    Every method can run again. ``exc.call.resume()`` after an interruption runs
    a call's ``finalize`` callback again (ADR 0008), and each call here sends only
    the requests that did not complete.
    """

    def __init__(self, query: Query) -> None:
        self.query = query
        self.guess = (pd.Timestamp.now(tz="UTC") - _CHANGES_GUESS).floor("D")
        self.downloads = Downloads()
        self.catalog = catalog_call(query)
        self.files = download_call(query, self.downloads)
        self.starts: dict[str, pd.Timestamp] = {}
        self.completed = False

    def run(self) -> tuple[pd.DataFrame, BaseMetadata]:
        if not self.query.needs_windows:
            return self.side_by_side.resume()
        series = starts_call(self.query)

        def then(*_: Any) -> tuple[pd.DataFrame, BaseMetadata]:
            self.starts = first_times(series.resume()[0])
            return self.side_by_side.resume()

        return JointFanOut(
            [self.catalog, series], rows=self.files, finalize=then
        ).resume()

    @cached_property
    def changes(self) -> FanOut[Any]:
        guess = dict.fromkeys(self.query.locations, self.guess)
        return change_call(self.query, change_requests(self.query, guess, self.starts))

    @cached_property
    def side_by_side(self) -> JointFanOut:
        # The change query starts first: it usually takes the longest.
        return JointFanOut(
            [self.catalog, self.changes, self.files],
            rows=self.files,
            finalize=self.finish,
        )

    def finish(
        self, file_rows: pd.DataFrame, _: httpx2.Response
    ) -> tuple[pd.DataFrame, BaseMetadata]:
        """The rest of the query, once the three calls are done."""
        items = found_items(self.catalog.partial_frame)
        if self.use_listed_files(items):
            file_rows = self.files.partial_frame
        if not self.completed:
            self.changes.add(self.not_guessed())
            self.completed = True
        api, md = self.changes.resume()
        searched = cast("httpx2.Response", self.catalog.partial_response)
        return merge(file_rows, api, self.query, catalog_points(items)), call_metadata(
            md, searched, self.files.partial_response
        )

    def use_listed_files(self, items: list[dict[str, Any]]) -> bool:
        """Read the files the catalog lists, and no others.

        Returns whether that changed the rows of the files guessed.
        """
        listed = set(
            plan_downloads(items, skip_historical=not self.query.needs_historical)
        )
        planned = set(self.files.plan)
        unlisted = planned - listed
        self.files.discard(unlisted)
        for file in unlisted:
            self.downloads.discard(file)
        self.files.add(sorted(listed - planned, key=lambda file: file.url))
        pending = self.files.completed_chunks < len(self.files.plan)
        if pending:
            self.files.resume()
        return pending or bool(unlisted)

    def not_guessed(self) -> list[dict[str, Any]]:
        """The chunks of the change query that need the files' cutoffs."""
        cutoffs = self.downloads.cutoffs()
        # A location whose only file is absent has no cutoff; one with two files
        # and one absent has a cutoff but incomplete rows. Both get the whole
        # query.
        absent = {file.monitoring_location_id for file in self.downloads.absent}
        missing = (set(self.query.locations) - cutoffs.keys()) | absent
        requests = change_requests(
            self.query,
            {k: v for k, v in cutoffs.items() if v.floor("D") < self.guess},
            self.starts,
            missing=missing,
            gaps=self.downloads.gaps(),
        )
        return list(change_call(self.query, requests).plan) if requests else []
