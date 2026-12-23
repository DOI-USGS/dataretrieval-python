"""The published files: the catalog search, the downloads, and reading them.

Steps 1 to 3 of :mod:`~dataretrieval.waterdata.bulk._retrieval`.
"""

from __future__ import annotations

import contextlib
import threading
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import anyio
import httpx2
import numpy as np
import pandas as pd

from dataretrieval import configuration as _configuration
from dataretrieval import progress
from dataretrieval.combining import _combine_chunk_frames
from dataretrieval.exceptions import (
    HTTPError,
    ResultTooLarge,
    TransientError,
    _parse_http_date,
)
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
]


#: A location's ``current`` file starts at the value after its ``historical``
#: file ends. A wider space between them means the two were written on
#: different nights, or the gage recorded nothing; the API is used to fill the gap.
_BOUNDARY_GAP = timedelta(hours=12)


#: How long before a file was written it is sure to be complete. A record can be
#: stamped just before the file is written and stored just after. No file lacked
#: a record stamped before its newest one (118 files, 2026-12-22).
_WRITE_MARGIN = timedelta(days=1)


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

    #: The file has every change up to this time (:func:`_cutoff`).
    cutoff: pd.Timestamp
    #: The smallest and largest ``time``.
    first: pd.Timestamp
    last: pd.Timestamp


@dataclass(frozen=True)
class _Contents:
    """What was read of one file."""

    #: The rows that match the query.
    rows: pd.DataFrame
    #: ``None`` for a file without records.
    metadata: _FileMetadata | None


def catalog_call(query: Query) -> FanOut[httpx2.Request]:
    """The call that finds the query's locations in the catalog."""
    call = search_call(
        query.collection,
        query.locations or None,
        condition=query.condition,
        limit=MAX_PAGE_SIZE,
        ssl_check=True,
        service=f"bulk {query.collection}",
        remedy=(
            "Pass fewer values of the arguments that select locations, or split the "
            "call into several calls."
        ),
    )
    search = call.fetch

    async def fetch(request: httpx2.Request) -> tuple[pd.DataFrame, httpx2.Response]:
        try:
            return await search(request)
        except TransientError:
            raise
        except HTTPError as e:
            raise _refused(e, query) from e

    call.fetch = fetch
    return call


def _refused(error: HTTPError, query: Query) -> HTTPError:
    """A rejected catalog or file request, with the call that pages the API."""
    remedy = (
        f"To page the API instead, call waterdata.get_{query.collection}() with the "
        "same arguments"
    )
    # That getter has no ``state`` argument.
    remedy += ", but state_code instead of state." if query.condition else "."
    return HTTPError(f"{error} {remedy}", status_code=error.status_code or 0)


def _guess_files(query: Query) -> list[_File]:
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


def _listed_files(query: Query, items: list[dict[str, Any]]) -> list[_File]:
    """The files the query needs, by the catalog's items."""
    return [
        _File(location_of(item), href, name)
        for item, name, href in data_assets(items)
        if name != "historical" or query.needs_historical
    ]


class Downloads(FanOut[_File]):
    """The call that reads the query's files, one chunk per file.

    What was read is kept by file and never deleted; ``listed`` says which files
    count. So :meth:`use_listed` can run again after an interruption.
    """

    def __init__(self, query: Query, items: list[dict[str, Any]] | None = None) -> None:
        # Without the catalog's ``items``, or a file among them that the query
        # needs, guess: a location without a file then gets the whole query.
        files = (_listed_files(query, items) if items else []) or _guess_files(query)
        super().__init__(
            files,
            self._read,
            RetryPolicy.from_configuration(adapter="waterdata"),
            canonical_url=files[0].url,
            service=f"bulk {query.collection}",
            adapter="waterdata",
        )
        self.query = query
        self.listed = frozenset(files)
        #: ``None`` for a file that was not there.
        self.contents: dict[_File, _Contents | None] = {}
        self.max_result_size = _configuration.max_result_size(adapter="waterdata")
        #: The memory the rows in ``contents`` take, in bytes.
        self.size = 0
        #: Why the call must stop, once the rows are over ``max_result_size``.
        self.too_large: str | None = None
        #: Held while a file is decoded, so that its rows are counted before the
        #: next is. A file downloads far more slowly than it decodes.
        self._decoding = threading.Lock()

    def _check_size(self) -> None:
        """Raise once the rows are over the limit.

        Each chunk checks for itself, because one that fails does not stop the
        others.
        """
        if self.too_large is not None:
            raise ResultTooLarge(self.too_large)

    def _decode(
        self, item: _File, content: bytes, written: pd.Timestamp | None
    ) -> None:
        """Keep a file's rows, or drop every row if they are over the limit.

        Runs in a worker thread. Does not raise over the limit, because the
        traceback would keep ``content`` in memory; the caller checks.
        """
        with self._decoding:
            if self.too_large is not None:
                return
            contents = _read_file(
                content, _arrow_filters(self.query), self.query.layout.dated, written
            )
            self.contents[item] = contents
            self.size += _memory_size(contents.rows)
            if self.max_result_size is not None and self.size > self.max_result_size:
                self.too_large = self._explain_size(self.max_result_size)
                # The traceback of the exception refers to this call, and would
                # keep the rows in memory.
                self.contents.clear()

    def _explain_size(self, limit: int) -> str:
        """The message for rows over ``limit``, and a limit that may fit them all."""
        done, total = len(self.contents), len(self.plan)
        estimate = self.size * total / done
        # The smaller files arrive first, so the estimate is low: suggest well over it.
        size, over, every, enough = map(
            _configuration.format_size, (self.size, limit, estimate, 3 * estimate)
        )
        fewer = (
            "select fewer locations, e.g., one county_code at a time"
            if self.query.condition
            else "pass fewer monitoring_location_id values"
        )
        return (
            f"The rows read from {done} of {total} files take {size} of memory, over "
            f"the max_result_size of {over}. All {total} files may take {every} or "
            f"more. To recover: {fewer}, a shorter "
            "time, or a parameter_code; or, if the computer has several times that "
            "memory, repeat the call inside `with dataretrieval.configure("
            "dataretrieval.waterdata.WaterdataConfiguration("
            f"max_result_size='{enough}')):`."
        )

    async def _read(self, item: _File) -> tuple[pd.DataFrame, httpx2.Response]:
        client = active_client()
        if client is None:
            raise RuntimeError("fetch must run inside a FanOut run.")
        self._check_size()
        response = await client.get(item.url, headers=default_headers(item.url))
        # The run keeps every response; an empty one keeps it from
        # holding every file in memory.
        empty = empty_response(
            response.status_code, item.url, response.headers, response.elapsed
        )
        if not _file_exists(response, self.query):
            self.contents[item] = None
            return pd.DataFrame(), empty
        content = response.content
        del response  # only ``empty`` is kept; the body is released with ``content``
        await anyio.to_thread.run_sync(
            self._decode, item, content, _written(empty.headers)
        )
        del content  # else the traceback of an error raised below keeps the file
        self._check_size()
        # The rows are in ``contents``.
        read, reporter = self.contents.get(item), progress.current()
        if read is not None and reporter is not None:
            reporter.add_rows(len(read.rows))
        return pd.DataFrame(), empty

    def _combine_frames(self) -> pd.DataFrame:
        """The rows of the files that count."""
        return _combine_chunk_frames(
            [
                contents.rows
                for file in self.plan
                if file in self.listed
                and (contents := self.contents.get(file)) is not None
            ]
        )

    def use_listed(
        self, items: list[dict[str, Any]], rows: pd.DataFrame
    ) -> pd.DataFrame:
        """The rows of the files the catalog lists, reading any not guessed.

        ``rows`` is this call's frame so far. When the guess was right it is
        returned as it is, which saves a second copy of every row.
        """
        before = self.listed
        self.listed = frozenset(_listed_files(self.query, items))
        unread = self.listed.difference(self.plan)
        self.add(sorted(unread, key=lambda file: file.url))
        if self.completed_chunks < len(self.plan):
            return self.resume()[0]
        return rows if self.listed == before else self.partial_frame

    def _metadata(self) -> dict[str, dict[str, _FileMetadata]]:
        """The metadata of the files that count, by location and asset."""
        found: dict[str, dict[str, _FileMetadata]] = {}
        for file in self.listed:
            contents = self.contents[file]
            if contents is not None and contents.metadata is not None:
                by_asset = found.setdefault(file.monitoring_location_id, {})
                by_asset[file.asset] = contents.metadata
        return found

    def cutoffs(self) -> dict[str, pd.Timestamp]:
        """The cutoff of each location whose files can be used: its ``current``
        file's, else its only file's.

        ``current`` is rewritten every night and ``historical`` only after
        one of its records changes, so ``current`` says when the pair was
        last brought up to date. A location with a listed file that was not there
        has incomplete rows, so it has no cutoff.
        """
        absent = {
            file.monitoring_location_id
            for file in self.listed
            if self.contents[file] is None
        }
        return {
            location: (
                by_asset.get("current")
                or max(by_asset.values(), key=lambda metadata: metadata.cutoff)
            ).cutoff
            for location, by_asset in self._metadata().items()
            if location not in absent
        }

    def gaps(self) -> list[tuple[str, pd.Timestamp, pd.Timestamp]]:
        """``(location, after, before)`` where its two files leave a gap."""
        found: list[tuple[str, pd.Timestamp, pd.Timestamp]] = []
        for location, by_asset in sorted(self._metadata().items()):
            old, new = by_asset.get("historical"), by_asset.get("current")
            if old and new and new.first - old.last > _BOUNDARY_GAP:
                found.append((location, old.last, new.first))
        return found


def _file_exists(response: httpx2.Response, query: Query) -> bool:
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
        raise _refused(e, query) from e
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


def _written(headers: httpx2.Headers) -> pd.Timestamp | None:
    """When a file was written, or ``None`` when its response does not say."""
    date = _parse_http_date(headers.get("last-modified", ""))
    return None if date is None else pd.Timestamp(date)


def _cutoff(newest: pd.Timestamp, written: pd.Timestamp | None) -> pd.Timestamp:
    """The time up to which a file has every change.

    That is its ``newest`` change, unless the file was ``written`` too soon after
    it. The margin applies only then: USGS can reload a location's whole record
    in an hour, and a margin before that change would send most of it again.
    """
    return min(newest, (written or newest) - _WRITE_MARGIN)


def _read_file(
    content: bytes,
    filters: list[tuple[str, str, Any]],
    dated: bool,
    written: pd.Timestamp | None,
) -> _Contents:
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
        newest = pd.Timestamp(_column_range(source, "last_modified")[1])
        metadata = _FileMetadata(
            cutoff=_cutoff(newest.tz_convert("UTC"), written),
            first=pd.Timestamp(first),
            last=pd.Timestamp(last),
        )
    return _Contents(_frame(table, dated), metadata)


def _memory_size(rows: pd.DataFrame) -> int:
    """The memory ``rows`` takes, in bytes."""
    # Without ``deep``, a list counts as one pointer. Only the lists are measured with
    # it, because it visits every value of a column.
    lists = rows["qualifier"].dropna()
    return int(rows.memory_usage().sum() + lists.memory_usage(deep=True))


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
