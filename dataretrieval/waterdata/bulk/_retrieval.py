"""Bulk retrieval: the published Parquet files for history, the API for changes.

A caller turns a getter's request arguments into a :class:`Query` with
:func:`parse`, then answers it with :func:`read`. In short:

1. Send three calls side by side, as one fan-out: a search of the STAC catalog
   for each location's files; the downloads, from the URLs USGS gives the files,
   reading only the rows that match ``time`` and the query's filters on immutable
   columns; and the *change query*, an OGC query for the records changed in the
   last few days.
2. Keep the files the catalog lists, and download any it lists elsewhere.
3. Take each location's *cutoff*: the largest ``last_modified`` in its
   ``current`` file, or in its only file, which is the newest change the
   file contains, but no later than a day before the file was written. A record
   changed later has a larger ``last_modified``.
   This assumes USGS rewrites a ``historical`` file after one of its records
   changes: a revision that an older ``historical`` file lacks would be missed.
4. Add to the change query what its guess left out: the changes at a location
   whose cutoff is older, the gap between a location's two files, and the whole
   query at locations without a file.
5. Combine, keeping the API's version of any record in both, then apply the
   filters on mutable columns, which a record can change after it is written.

Where the caller selects locations by a filter such as ``state_code``, the catalog
search runs first, because the other requests name the locations it finds. The
downloads are then of the files it lists, not of guessed URLs.

Where one request cannot cover the query's ``time``, the change query is repeated
for each window of time that one can, and the first ``time`` of each location is
asked for before step 1.

The steps are in three modules: :mod:`._query` parses the call, :mod:`._files`
finds and reads the files, and :mod:`._changes` queries the API and merges. This
module runs them.

Limits: the result has no ``daily_id`` / ``continuous_id`` column, which the
files do not contain, and a record removed from the API since the files were
written is still returned.
"""

from __future__ import annotations

import importlib.util
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast

import httpx2
import pandas as pd

from dataretrieval.transport.fanout import JointFanOut
from dataretrieval.waterdata.bulk._changes import (
    ChangeQuery,
    call_metadata,
    merge,
)
from dataretrieval.waterdata.bulk._files import (
    Downloads,
    catalog_call,
    catalog_points,
)
from dataretrieval.waterdata.bulk._query import Query, accepts, parse
from dataretrieval.waterdata.catalog import found_items, location_of

if TYPE_CHECKING:
    from dataretrieval._response_metadata import BaseMetadata

__all__ = ["Query", "accepts", "parse", "read"]


#: The install command for pyarrow, which reads the files.
INSTALL_PYARROW = 'pip install "dataretrieval[pyarrow]"'


def has_pyarrow() -> bool:
    """Whether pyarrow, which reads the files, is installed."""
    return importlib.util.find_spec("pyarrow") is not None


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
        self.catalog = catalog_call(query)
        #: The catalog's items, when the search ran before the other calls.
        self.items: list[dict[str, Any]] | None = None

    @cached_property
    def files(self) -> Downloads:
        return Downloads(self.query, self.items)

    @cached_property
    def changes(self) -> ChangeQuery:
        return ChangeQuery(self.query)

    def run(self) -> tuple[pd.DataFrame, BaseMetadata]:
        if self.query.condition is None:
            return self.retrieve()
        return JointFanOut(
            [self.catalog], rows=self.catalog, finalize=self.select
        ).resume()

    def select(
        self, features: pd.DataFrame, _: httpx2.Response
    ) -> tuple[pd.DataFrame, BaseMetadata]:
        """The query for the locations the catalog found."""
        self.items = found_items(features)
        if not self.items:
            raise ValueError(
                f"No monitoring location with {self.query.collection} files matches "
                f"{self.query.condition}. The arguments that select locations match "
                "exactly. To recover: check their values, e.g., with "
                "waterdata.get_monitoring_locations(), or pass monitoring_location_id."
            )
        self.query = self.query.at([location_of(item) for item in self.items])
        return self.retrieve()

    def retrieve(self) -> tuple[pd.DataFrame, BaseMetadata]:
        """The rows and metadata, once the query names its locations."""
        first = self.changes.first_records
        if first is None:
            return self.side_by_side.resume()
        return JointFanOut(
            [self.catalog, first],
            rows=self.files,
            finalize=lambda *_: self.side_by_side.resume(),
        ).resume()

    @cached_property
    def side_by_side(self) -> JointFanOut:
        # The change query starts first: it usually takes the longest.
        return JointFanOut(
            [self.catalog, self.changes.call, self.files],
            rows=self.files,
            finalize=self.finish,
        )

    def finish(
        self, file_rows: pd.DataFrame, _: httpx2.Response
    ) -> tuple[pd.DataFrame, BaseMetadata]:
        """The rest of the query, once the three calls are done."""
        items = found_items(self.catalog.partial_frame)
        file_rows = self.files.use_listed(items, file_rows)
        api, md = self.changes.complete(self.files.cutoffs(), self.files.gaps())
        searched = cast("httpx2.Response", self.catalog.partial_response)
        return merge(file_rows, api, self.query, catalog_points(items)), call_metadata(
            md, searched, self.files.partial_response
        )
