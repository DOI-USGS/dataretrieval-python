"""The published files: the catalog search, the downloads, and reading them.

Steps 1 to 3 of :mod:`~dataretrieval.waterdata.bulk._retrieval`.
"""

from __future__ import annotations

import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import anyio
import httpx2
import numpy as np
import pandas as pd

from dataretrieval.exceptions import HTTPError, TransientError
from dataretrieval.ogc import raise_for_non_200
from dataretrieval.transport.fanout import FanOut, active_client, empty_response
from dataretrieval.transport.http import default_headers
from dataretrieval.transport.retry import RetryPolicy
from dataretrieval.waterdata.bulk._query import IMMUTABLE_FILTERS, Query
from dataretrieval.waterdata.catalog import (
    MAX_PAGE_SIZE,
    data_assets,
    location_of,
    search_call,
)
from dataretrieval.waterdata.endpoints import published_files_url

__all__ = [
    "Downloads",
    "catalog_call",
    "catalog_points",
    "download_call",
    "plan_downloads",
]


#: A location's ``current`` file starts at the value after its ``historical``
#: file ends. A wider space between them means the two were written on
#: different nights, or the gage recorded nothing; the API is asked which.
_BOUNDARY_GAP = timedelta(hours=12)


@dataclass(frozen=True)
class _File:
    """One Parquet file to download: a plan item of the fan-out."""

    monitoring_location_id: str
    url: str
    #: The catalog's name for the file: ``current``, ``historical``, ``data``.
    asset: str


@dataclass(frozen=True)
class _FileMetadata:
    """The metadata of one whole file, whichever of its rows the query read."""

    #: The largest ``last_modified``: the newest change the file contains.
    cutoff: pd.Timestamp
    #: The smallest and largest ``time``.
    first: pd.Timestamp
    last: pd.Timestamp


@dataclass
class Downloads:
    """The metadata of the downloaded files, by location and asset."""

    files: dict[str, dict[str, _FileMetadata]] = field(default_factory=dict)
    #: The files that were not there.
    absent: set[_File] = field(default_factory=set)

    def discard(self, item: _File) -> None:
        """Forget a file the catalog does not list."""
        self.absent.discard(item)
        by_asset = self.files.get(item.monitoring_location_id, {})
        by_asset.pop(item.asset, None)
        if not by_asset:
            self.files.pop(item.monitoring_location_id, None)

    def cutoffs(self) -> dict[str, pd.Timestamp]:
        """Each location's cutoff: its ``current`` file's, else its only file's.

        ``current`` is rewritten every night and ``historical`` only after
        one of its records changes, so ``current`` says when the pair was
        last brought up to date.
        """
        return {
            location: (
                by_asset.get("current")
                or max(by_asset.values(), key=lambda metadata: metadata.cutoff)
            ).cutoff
            for location, by_asset in self.files.items()
        }

    def gaps(self) -> list[tuple[str, pd.Timestamp, pd.Timestamp]]:
        """``(location, after, before)`` where its two files leave a gap."""
        found: list[tuple[str, pd.Timestamp, pd.Timestamp]] = []
        for location, by_asset in sorted(self.files.items()):
            old, new = by_asset.get("historical"), by_asset.get("current")
            if old and new and new.first - old.last > _BOUNDARY_GAP:
                found.append((location, old.last, new.first))
        return found


def catalog_call(query: Query) -> FanOut[httpx2.Request]:
    """The call that finds the query's locations in the catalog."""
    call = search_call(
        query.collection,
        query.locations,
        limit=MAX_PAGE_SIZE,
        ssl_check=True,
        service=f"bulk {query.collection}",
        remedy="Pass fewer or shorter monitoring_location_id values.",
    )
    search = call.fetch

    async def fetch(request: httpx2.Request) -> tuple[pd.DataFrame, httpx2.Response]:
        try:
            return await search(request)
        except TransientError:
            raise
        except HTTPError as e:
            raise _refused(e, query.collection) from e

    call.fetch = fetch
    return call


def _refused(error: HTTPError, collection: str) -> HTTPError:
    """A rejected catalog or file request, with the call that pages the API.

    It names the setting because with ``auto_routing`` the same call could
    read the files again, whichever getter was called.
    """
    remedy = (
        f"To page the API instead, call waterdata.get_{collection}() inside `with "
        "dataretrieval.configure("
        "waterdata.WaterdataConfiguration(auto_routing=False)):`."
    )
    return HTTPError(f"{error} {remedy}", status_code=error.status_code or 0)


def guess_files(query: Query) -> list[_File]:
    """The files the query needs, by the URLs USGS gives them.

    So the downloads need not wait for the catalog, which then says which of
    them count: a file it no longer lists can remain at its URL.
    """
    root = f"{published_files_url()}/{query.collection}"
    names = {"data": ""}
    if query.layout.has_historical:
        names = {"current": "-hot"}
        if query.needs_historical:
            names["historical"] = ""
    return [
        _File(location, f"{root}/{location}/{location}{suffix}.parquet", asset)
        for location in dict.fromkeys(query.locations)
        for asset, suffix in names.items()
    ]


def download_call(query: Query, downloads: Downloads) -> FanOut[_File]:
    """The call that reads the query's files, one chunk per file."""
    files = guess_files(query)
    return FanOut(
        files,
        fetcher(downloads, query),
        RetryPolicy.from_configuration(adapter="waterdata"),
        canonical_url=files[0].url,
        service=f"bulk {query.collection}",
        adapter="waterdata",
    )


def plan_downloads(
    items: list[dict[str, Any]], *, skip_historical: bool
) -> list[_File]:
    """One plan item per file the query needs."""
    return [
        _File(location_of(item), href, name)
        for item, name, href in data_assets(items)
        if not (skip_historical and name == "historical")
    ]


def fetcher(
    downloads: Downloads, query: Query
) -> Callable[[_File], Awaitable[tuple[pd.DataFrame, httpx2.Response]]]:
    """The fan-out's per-file fetch: the file's matching rows.

    The run combines the rows of every file; the file's metadata goes to
    ``downloads``, since it describes the whole file rather than those rows.
    """
    filters, dated = _arrow_filters(query), query.layout.dated

    async def fetch(item: _File) -> tuple[pd.DataFrame, httpx2.Response]:
        client = active_client()
        if client is None:
            raise RuntimeError("fetch must run inside a FanOut run.")
        response = await client.get(item.url, headers=default_headers(item.url))
        # The run keeps every response; an empty one keeps it from
        # holding every file in memory.
        empty = empty_response(
            response.status_code, item.url, response.headers, response.elapsed
        )
        location = item.monitoring_location_id
        if not _file_exists(response, query.collection):
            downloads.absent.add(item)
            return pd.DataFrame(), empty
        content = response.content
        del response  # only ``empty`` is kept; the body is released with ``content``
        rows, metadata = await anyio.to_thread.run_sync(
            _read_file, content, filters, dated
        )
        if metadata is not None:
            downloads.files.setdefault(location, {})[item.asset] = metadata
        return rows, empty

    return fetch


def _file_exists(response: httpx2.Response, collection: str) -> bool:
    """Whether a download found its file; ``False`` for a 404.

    A location without a file the catalog lists is sent to the API. Any
    other failure (a rejected key, a firewall) is raised to the caller, and the
    fan-out retries a transient one.
    """
    try:
        raise_for_non_200(response)
    except TransientError:
        raise
    except HTTPError as e:
        if e.status_code == 404:
            return False
        raise _refused(e, collection) from e
    return True


def _arrow_filters(query: Query) -> list[tuple[str, str, Any]]:
    """pyarrow row filters for the query's ``time`` and immutable-column filters.

    Mutable columns are filtered after the merge instead: a file row that
    fails the filter now may have been revised to pass it.
    """
    filters: list[tuple[str, str, Any]] = [
        (column, "in", values)
        for column, values in query.filters(IMMUTABLE_FILTERS).items()
    ]
    for op, bound in ((">=", query.start), ("<=", query.end)):
        if bound is not None:
            value = bound.date() if query.layout.dated else bound.to_pydatetime()
            filters.append(("time", op, value))
    return filters


def _read_file(
    content: bytes, filters: list[tuple[str, str, Any]], dated: bool
) -> tuple[pd.DataFrame, _FileMetadata | None]:
    """The matching rows of one file, and the file's metadata.

    The filters are applied while reading, so row groups outside them are not
    decoded. The metadata describes the whole file, not those rows; an empty file
    has none. Runs in a worker thread, so the rows are shaped here.
    """
    # pyarrow is optional; ``read`` checked it is installed.
    import pyarrow as pa
    import pyarrow.parquet as pq

    # ``BufferReader`` reads the downloaded bytes in place, without a copy.
    table = pq.read_table(pa.BufferReader(content), filters=filters or None)
    source = pq.ParquetFile(pa.BufferReader(content))
    metadata = None
    if source.metadata.num_rows:
        first, last = _column_range(source, "time")
        metadata = _FileMetadata(
            cutoff=pd.Timestamp(_column_range(source, "last_modified")[1]).tz_convert(
                "UTC"
            ),
            first=pd.Timestamp(first),
            last=pd.Timestamp(last),
        )
    return _frame(table, dated), metadata


def _frame(table: Any, dated: bool) -> pd.DataFrame:
    """A file's rows in the getter's column types, converted while in Arrow."""
    import pyarrow as pa
    import pyarrow.compute as pc

    # The API returns ``qualifier`` as lists and ``value`` as floats.
    qualifier = _python_lists(table["qualifier"])
    # A value that is not a float fails the cast; ``to_numeric`` makes it NaN.
    with contextlib.suppress(pa.ArrowInvalid):
        value = pc.cast(table["value"], pa.float64())
        table = table.set_column(table.schema.get_field_index("value"), "value", value)
    df = table.drop_columns(["qualifier"]).to_pandas(date_as_object=False)
    df["value"] = pd.to_numeric(df["value"], errors="coerce").astype("float64")
    df["qualifier"] = qualifier
    if dated:
        df["time"] = df["time"].astype("datetime64[us]")
    return df


def _python_lists(column: Any) -> np.ndarray:
    """A list column as Python lists, converting only its non-null values."""
    import pyarrow.compute as pc

    lists = np.full(len(column), None, dtype=object)
    valid = pc.is_valid(column)
    # A Series is always 1-D, so equal-length lists are not read as a 2-D array.
    values = pd.Series(column.filter(valid).to_pylist(), dtype=object)
    lists[np.flatnonzero(valid.to_numpy())] = values.to_numpy()
    return lists


def _column_range(source: Any, column: str) -> tuple[Any, Any]:
    """The smallest and largest value of a column over a whole Parquet file.

    From the row-group statistics when every group has them, otherwise from
    the column alone.
    """
    meta = source.metadata
    index = source.schema_arrow.get_field_index(column)
    stats = [
        meta.row_group(i).column(index).statistics for i in range(meta.num_row_groups)
    ]
    if all(s is not None and s.has_min_max for s in stats):
        return min(s.min for s in stats), max(s.max for s in stats)
    import pyarrow.compute as pc

    span = pc.min_max(source.read(columns=[column])[column]).as_py()
    return span["min"], span["max"]


def catalog_points(items: list[dict[str, Any]]) -> dict[str, Any]:
    """Each location's GeoJSON point, from its catalog item.

    The catalog rounds coordinates to 9 decimal places, under a millimeter
    from the API's.
    """
    return {
        location_of(item): item["geometry"] for item in items if item.get("geometry")
    }
