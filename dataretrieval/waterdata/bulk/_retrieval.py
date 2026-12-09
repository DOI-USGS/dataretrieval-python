"""Bulk retrieval: the nightly Parquet files for history, the API for changes.

A caller turns a getter's request arguments into a :class:`Query` with
:func:`parse`, then answers it with :func:`read`. In short:

1. Search the STAC catalog for each location's files, as concurrent chunks.
2. Download every file, one fan-out chunk per file, reading only the rows that
   match ``time`` and the query's filters on immutable columns.
3. Take each location's *cutoff*: the largest ``last_modified`` in its
   ``current`` file, or in its only file, which is the newest change the
   snapshot contains. A record changed later has a larger ``last_modified``.
4. Send one OGC query, the *change query*: a CQL ``OR`` clause per cutoff
   day selecting the changes, one per gap between a location's two files,
   and one for the whole query at locations without a file. The OGC
   chunker splits it at ``OR`` and fans the chunks out. Where one request
   cannot cover the query's ``time``, the clauses are repeated for each window
   of time that one can.
5. Combine, keeping the API's version of any record in both, then apply the
   filters on mutable columns, which a record can change after it is written.

The steps are in three modules: :mod:`._query` parses the call, :mod:`._files`
does steps 1 to 3, and :mod:`._changes` steps 4 and 5. This module runs them.

Limits: the result has no ``daily_id`` / ``continuous_id`` column, which the
files do not contain, and a record removed from the API since the files were
written is still returned.
"""

from __future__ import annotations

import importlib.util
from typing import TYPE_CHECKING, Any

import httpx2
import pandas as pd

from dataretrieval.interruptions import FanOutInterrupted
from dataretrieval.transport.fanout import FanOut
from dataretrieval.transport.retry import RetryPolicy
from dataretrieval.waterdata.bulk._changes import (
    api_starts,
    call_metadata,
    merge,
    query_api,
)
from dataretrieval.waterdata.bulk._files import (
    Downloads,
    catalog_points,
    fetcher,
    plan_downloads,
    search_catalog,
)
from dataretrieval.waterdata.bulk._query import Query, accepts, files_query, parse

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
        "start date."
    )


def read(query: Query, *, refused_remedy: str) -> tuple[pd.DataFrame, BaseMetadata]:
    """Return ``(df, md)`` for ``query`` from the files plus the API.

    ``refused_remedy`` is appended to the error for a refused catalog search or
    file: the call that pages the API instead, which only the entry point the
    caller used can name.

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
    items, searched = search_catalog(query, refused_remedy)
    files = plan_downloads(items, skip_historical=not query.needs_historical)
    points = catalog_points(items)
    downloads = Downloads()
    # The change query's own call, once it has been interrupted.
    interrupted: FanOut[Any] | None = None

    def complete(
        file_rows: pd.DataFrame, downloaded: httpx2.Response | None
    ) -> tuple[pd.DataFrame, BaseMetadata]:
        """The rest of the query, once every file is read.

        It is the download call's ``finalize`` callback (ADR 0008), so
        ``exc.call.resume()`` after an interruption returns the whole
        result, not only the files.
        """
        nonlocal interrupted
        # A location whose only file failed has no cutoff; one with two files
        # and one failure has a cutoff but incomplete rows. Both get the whole
        # query.
        cutoffs = downloads.cutoffs()
        missing = (set(query.locations) - cutoffs.keys()) | downloads.failed
        starts: dict[str, pd.Timestamp] = {}
        if interrupted is None and query.needs_windows:
            # Outside the ``try``: an interruption here is not the change query's,
            # so a resume starts from this request again.
            starts = {**downloads.starts(), **api_starts(missing)}
        try:
            if interrupted is None:
                api, md = query_api(query, cutoffs, missing, downloads.gaps(), starts)
            else:
                # Sends only the requests that did not complete.
                api, md = interrupted.resume()
        except FanOutInterrupted as e:
            # Still the change query's call: ``FanOut`` rebinds it after this.
            interrupted = e.call
            raise
        return merge(file_rows, api, query, points), call_metadata(
            md, searched, downloaded
        )

    if not files:
        return complete(pd.DataFrame(), None)
    call = FanOut(
        files,
        fetcher(downloads, query, refused_remedy),
        RetryPolicy.from_configuration(adapter="waterdata"),
        finalize=complete,
        canonical_url=files[0].url,
        service=f"bulk {query.collection}",
        adapter="waterdata",
    )
    return call.resume()
