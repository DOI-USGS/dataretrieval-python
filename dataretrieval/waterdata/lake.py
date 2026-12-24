"""Query the published daily values with SQL, and check and record what was read.

.. warning::

    An exploration (proposed ADR 0016). It can change or be removed without a
    deprecation.

USGS publishes daily values as one Parquet file per monitoring location.
:func:`dataretrieval.waterdata.bulk.get_daily` reads them into one table.
:func:`scan` downloads them to a temporary directory and returns a DuckDB query over
them that has not run, so a caller can filter or summarize the values of many
locations without loading every row into memory.

The files can be out of date. :meth:`Scan.check` reports problems in the rows, and
:meth:`Scan.record` saves the query and the version of each file, so :func:`repeat`
can read the same versions or name the files that have changed.

For example, the mean discharge of each year at Rhode Island streamgages:

.. code::

    >>> from dataretrieval import waterdata
    >>> from dataretrieval.waterdata import lake
    >>> series, md = waterdata.get_combined_metadata(
    ...     data_type="Daily values",
    ...     state_name="Rhode Island",
    ...     parameter_code="00060",
    ...     statistic_id="00003",
    ... )
    >>> flow = lake.scan("daily", series, allow_missing=True)
    >>> means = flow.relation.query(
    ...     "flow",
    ...     "SELECT monitoring_location_id, time_series_id, year(time) AS year, "
    ...     "avg(value) AS mean FROM flow GROUP BY ALL",
    ... ).df()
    >>> problems = flow.check()

It needs DuckDB: ``pip install "dataretrieval[lake]"``.
"""

from __future__ import annotations

import atexit
import functools
import shutil
import tempfile
from collections.abc import Callable, Collection, Iterable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import anyio
import httpx2
import pandas as pd

from dataretrieval._validation import require_argument, require_one_of
from dataretrieval.exceptions import DataRetrievalError
from dataretrieval.ogc import check_monitoring_location_id, raise_for_non_200
from dataretrieval.transport.fanout import FanOut, active_client, empty_response
from dataretrieval.transport.http import USER_AGENT, default_headers
from dataretrieval.transport.retry import RetryPolicy
from dataretrieval.waterdata.bulk._changes import changes_since
from dataretrieval.waterdata.bulk._files import cutoff
from dataretrieval.waterdata.bulk._query import Query, parse
from dataretrieval.waterdata.catalog import (
    MAX_PAGE_SIZE,
    data_assets,
    format_time,
    found_items,
    location_of,
    search_call,
)
from dataretrieval.waterdata.endpoints import published_files_url

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation

__all__ = ["Scan", "repeat", "scan"]


@dataclass(frozen=True)
class _File:
    """One version of a published file, and the copy of it a scan reads."""

    monitoring_location_id: str
    url: str
    etag: str
    #: When it was written, as an ISO 8601 time.
    written: str
    path: str


#: What :meth:`Scan.check` looks for, and what to do about each.
_REMEDIES = {
    "changed": (
        "The API has rows that are newer than the files. To include them, scan "
        "again with recent=True."
    ),
    "provisional": (
        "These rows are not approved and can change. To leave them out, filter "
        "on approval_status = 'Approved'."
    ),
    "not_numeric": (
        "The published value is text, so `value` is null. Read `value_text`."
    ),
    "several_series": (
        "The location has several time series for one parameter and statistic. "
        "Group by time_series_id, not only by monitoring_location_id."
    ),
    "absent_series": (
        "Requested time series have no rows in the scan. They can be of another "
        "collection, have no values in `time`, or be newer than the file: for "
        "those, scan again with recent=True."
    ),
    "deleted": (
        "The files can contain rows that USGS has deleted, and the API does not "
        "report deletions. To leave them out, call waterdata.get_daily()."
    ),
    "incomplete": (
        "USGS does not publish how many rows a time series has. To compare, "
        "call waterdata.get_daily()."
    ),
}


class Scan:
    """A query over the published files that has not run.

    :func:`scan` and :func:`repeat` create it.

    Attributes
    ----------
    relation : duckdb.DuckDBPyRelation
        The rows. ``relation.df()`` returns them as a table, and
        ``relation.query("name", sql)`` runs SQL on them. The columns are the
        files', except that ``value`` is a number, null where the published text is
        not one, and ``value_text`` has that text. The rows are the same each time,
        even if USGS rewrites a file.
    connection : duckdb.DuckDBPyConnection
        The connection the relation runs on. Pass it to another :func:`scan` to
        join the two.
    missing : list of str
        The requested locations that have no file. Their rows are left out, or with
        ``recent=True`` are the API's.
    """

    def __init__(
        self,
        query: Query,
        files: list[_File],
        connection: DuckDBPyConnection,
        *,
        recent: bool = False,
    ) -> None:
        located = {file.monitoring_location_id for file in files}
        self.connection = connection
        self.missing = [x for x in query.locations if x not in located]
        self._query = query
        self._files = files
        self._recent = recent
        self._retrieved = datetime.now(UTC)
        self._published = connection.read_parquet([file.path for file in files])
        self.relation = self._select(self._published)
        if recent:
            newer = self._newer()
            key = "time_series_id, time"
            kept = self.relation.join(newer.project(key), key, how="anti")
            self.relation = kept.union(newer)

    def check(self) -> pd.DataFrame:
        """Look for problems in the scan's rows.

        Queries the API for the rows changed since the files were written, unless
        the scan already has them.

        Returns
        -------
        pandas.DataFrame
            One row per problem and monitoring location, with columns
            ``finding``, ``status``, ``monitoring_location_id``, ``count``, and
            ``remedy``. ``status`` is ``"found"``, ``"none"``, or
            ``"not_checked"`` for a problem that no USGS service gives a way to
            detect. ``count`` is the number of rows with the problem, or for
            ``absent_series`` the number of time series, at no location.

        Raises
        ------
        FanOutInterrupted
            If the API query stopped at a rate limit or an outage. Call ``check``
            again: ``exc.call.resume()`` returns the API's rows, not this table.
        """
        rows: list[tuple[str, str, str | None, int | None, str | None]] = []
        counts = self._count_problems()
        for finding, remedy in _REMEDIES.items():
            if finding not in counts:
                rows.append((finding, "not_checked", None, None, remedy))
                continue
            found = counts[finding][counts[finding] > 0]
            if found.empty:
                rows.append((finding, "none", None, 0, None))
            rows += [(finding, "found", x, int(n), remedy) for x, n in found.items()]
        return pd.DataFrame(
            rows,
            columns=["finding", "status", "monitoring_location_id", "count", "remedy"],
        ).astype({"count": "Int64"})

    def record(self) -> dict[str, Any]:
        """What the scan reads, for :func:`repeat`.

        Returns
        -------
        dict
            Values that ``json.dump`` can save: the query, and the URL and version
            (ETag) of each file. It does not include SQL the caller ran on
            ``relation``.
        """
        return {
            "package": USER_AGENT,
            "retrieved": self._retrieved.isoformat(timespec="seconds"),
            "collection": self._query.collection,
            "query": self._query.args,
            "recent": self._recent,
            "missing": self.missing,
            "files": [
                {name: value for name, value in asdict(file).items() if name != "path"}
                for file in self._files
            ],
        }

    def _select(self, rows: DuckDBPyRelation) -> DuckDBPyRelation:
        """The rows the scan asks for, with ``value`` as a number."""
        from duckdb import ColumnExpression, ConstantExpression

        rows = rows.project(
            "* REPLACE (try_cast(value AS DOUBLE) AS value), value AS value_text"
        )
        time = ColumnExpression("time")
        if self._query.start is not None:
            rows = rows.filter(time >= ConstantExpression(self._query.start.date()))
        if self._query.end is not None:
            rows = rows.filter(time <= ConstantExpression(self._query.end.date()))
        if "time_series_id" in self._query.args:
            wanted = map(ConstantExpression, self._query.args["time_series_id"])
            rows = rows.filter(ColumnExpression("time_series_id").isin(*wanted))
        return rows

    def _newer(self) -> DuckDBPyRelation:
        """The API's rows that changed since the files were written.

        With ``recent``, also every row of a location without a file.
        """
        import pyarrow as pa

        written = {x.monitoring_location_id: x.written for x in self._files}
        newest = self._published.aggregate(
            "monitoring_location_id, max(last_modified)"
        ).fetchall()
        cutoffs = {
            location: cutoff(
                pd.Timestamp(time).tz_convert("UTC"), pd.Timestamp(written[location])
            )
            for location, time in newest
        }
        whole = set(self._query.locations) - cutoffs.keys()
        if not self._recent:
            whole -= set(self.missing)
        # Arrow, because DuckDB types a pandas column from a sample of its rows.
        api = pa.Table.from_pandas(changes_since(self._query, cutoffs, whole))
        published = zip(self._published.columns, self._published.types, strict=True)
        casts = [f"CAST({name} AS {type_}) AS {name}" for name, type_ in published]
        return self._select(self.connection.from_arrow(api).project(", ".join(casts)))

    def _count_problems(self) -> dict[str, pd.Series]:
        """The count of each problem, by location."""
        groups = self.relation.aggregate(
            "monitoring_location_id, parameter_code, statistic_id, count(*) AS total, "
            "count(DISTINCT time_series_id) AS series, "
            "count(*) FILTER (approval_status <> 'Approved') AS provisional, "
            "count(*) FILTER (value IS NULL AND value_text IS NOT NULL) AS not_numeric"
        ).df()
        groups["several_series"] = groups["total"].where(groups["series"] > 1, 0)
        groups["changed"] = 0
        problems = ["changed", "provisional", "not_numeric", "several_series"]
        by_location = groups.groupby("monitoring_location_id")[problems].sum()
        # A series has one location, parameter, and statistic, so is in one group.
        requested = set(self._query.args.get("time_series_id", []))
        absent = len(requested) - groups["series"].sum() if requested else 0
        return {
            **{problem: by_location[problem] for problem in problems},
            "absent_series": pd.Series({None: absent}),
            **({} if self._recent else {"changed": self._count_changed()}),
        }

    def _count_changed(self) -> pd.Series:
        """The number of the API's rows that the files lack or have otherwise."""
        key = "time_series_id, time"
        newer = self._newer()
        # Only the files' version of those rows, or DuckDB holds every row to compare.
        files = self.relation.join(newer.project(key), key, how="semi")
        # USGS can update ``last_modified`` and nothing else.
        # ``value`` is null for any text that is not a number, so compare that text.
        compared = (
            f"monitoring_location_id, {key}, value, approval_status, qualifier, "
            "CASE WHEN value IS NULL THEN value_text END AS not_numeric"
        )
        changed = newer.project(compared).except_(files.project(compared))
        counts = changed.aggregate("monitoring_location_id, count(*) AS n").df()
        return counts.set_index("monitoring_location_id")["n"]


def scan(
    collection: Literal["daily"],
    series: pd.DataFrame | str | Iterable[str],
    *,
    time: Any = None,
    recent: bool = False,
    allow_missing: bool = False,
    connection: DuckDBPyConnection | None = None,
) -> Scan:
    """Download the published files of ``series``, and prepare a query over them.

    Each file is one request, and counts against the hourly quota of ``stac_api_key``
    if it is set, else of ``api_key``. The copies are deleted when Python exits.

    Parameters
    ----------
    collection : {"daily"}
        The collection to read.
    series : pandas.DataFrame, string, or iterable of strings
        The table that :func:`~dataretrieval.waterdata.get_combined_metadata` or
        :func:`~dataretrieval.waterdata.get_time_series_metadata` returns, for the
        time series in it, or monitoring location ids, for every series there.
    time : string, date, datetime, or pandas.Timestamp, or a list of them, optional
        The dates to include, as in :func:`~dataretrieval.waterdata.get_daily`.
        If omitted, the full period of record.
    recent : bool, default False
        Also query the API for the rows changed since the files were written, and
        for every row of a location without a file. Such a scan cannot be repeated.
    allow_missing : bool, default False
        Leave out the locations that have no file, and list them in ``missing``.
        By default they are an error.
    connection : duckdb.DuckDBPyConnection, optional
        The connection to use. By default, a new one.

    Returns
    -------
    Scan

    Raises
    ------
    ValueError
        For a location without a file, or an empty ``series``.
    ImportError
        If DuckDB or pyarrow is not installed.
    FanOutInterrupted
        If a request stopped at a rate limit or an outage. ``_, scan =
        exc.call.resume()`` sends the rest.
    """
    require_one_of(
        collection,
        ("daily",),
        name="collection",
        remedy="For continuous values, call waterdata.bulk.get_continuous().",
    )
    connection = _connected(connection)
    time = format_time(time, service=f"lake {collection}")
    query = parse(collection, {**_selection(series), "time": time})
    check_monitoring_location_id(query.locations)
    allow_missing = allow_missing or recent

    def finish(files: list[_File]) -> Scan:
        # Again, because the catalog can list a file that is not there.
        located = {file.monitoring_location_id for file in files}
        _require_files(query, located, allow_missing=allow_missing)
        return Scan(query, files, connection, recent=recent)

    @functools.cache
    def downloads() -> FanOut[Any]:
        items = found_items(search.partial_frame)
        urls = {location_of(item): url for item, _, url in data_assets(items)}
        _require_files(query, urls, allow_missing=allow_missing)
        return _download(collection, urls, finish)

    search = search_call(
        collection,
        query.locations,
        limit=MAX_PAGE_SIZE,
        ssl_check=True,
        service=f"lake {collection}",
    )
    # The downloads finish the search, so resuming either returns the scan.
    search.finalize = lambda *_: downloads().resume()
    found: Scan = search.resume()[1]
    return found


def repeat(
    record: dict[str, Any], *, connection: DuckDBPyConnection | None = None
) -> Scan:
    """Prepare the scan that a record describes, over the same version of each file.

    Parameters
    ----------
    record : dict
        The result of :meth:`Scan.record`.
    connection : duckdb.DuckDBPyConnection, optional
        The connection to use. By default, a new one.

    Returns
    -------
    Scan

    Raises
    ------
    DataRetrievalError
        If USGS has rewritten or removed any of the files. It keeps no earlier
        version.
    ValueError
        If the scan had ``recent=True``, or names a file USGS does not publish.
    """
    if record["recent"]:
        raise ValueError(
            "The record is of a scan with recent=True, and the API's rows have no "
            "version to repeat. Save the rows of such a scan instead, with "
            "scan.relation.write_parquet('rows.parquet')."
        )
    connection = _connected(connection)
    root = f"{published_files_url()}/"
    urls = {file["monitoring_location_id"]: file["url"] for file in record["files"]}
    other = [url for url in urls.values() if not url.startswith(root)]
    if other:
        raise ValueError(
            f"The record names {other[0]}, which is not a published file. Use a "
            f"record whose files are all under {root}."
        )
    query = parse(record["collection"], record["query"])

    def finish(files: list[_File]) -> Scan:
        _require_versions(files, record["files"])
        return Scan(query, files, connection)

    repeated: Scan = _download(record["collection"], urls, finish).resume()[1]
    return repeated


def _connected(connection: DuckDBPyConnection | None) -> DuckDBPyConnection:
    """``connection``, or a new one."""
    try:
        import duckdb
        import pyarrow  # noqa: F401  # ``Scan._newer`` needs it, after the downloads
    except ImportError as e:
        raise ImportError(
            f"Scanning the published files needs {e.name}, which is not installed. "
            'Install it with pip install "dataretrieval[lake]".'
        ) from e
    return duckdb.connect() if connection is None else connection


def _selection(series: pd.DataFrame | str | Iterable[str]) -> dict[str, list[str]]:
    """The query arguments that select ``series``."""
    if isinstance(series, pd.DataFrame):
        selected = _table_selection(series)
    else:
        locations = [series] if isinstance(series, str) else list(series)
        selected = {"monitoring_location_id": locations}
    require_argument(
        "series",
        selected["monitoring_location_id"] or None,
        remedy=(
            "Pass monitoring location ids, or a table from "
            "waterdata.get_combined_metadata() with at least one daily series."
        ),
    )
    return selected


def _table_selection(series: pd.DataFrame) -> dict[str, list[str]]:
    """The query arguments that select the daily series of a metadata table."""
    if "data_type" in series:
        series = series[series["data_type"] == "Daily values"]
    for column in ("time_series_id", "combined_meta_id"):
        if column in series:
            return {
                "monitoring_location_id": series["monitoring_location_id"]
                .unique()
                .tolist(),
                "time_series_id": series[column].unique().tolist(),
            }
    raise ValueError(
        "The `series` table has no time_series_id or combined_meta_id column. Pass "
        "the table waterdata.get_combined_metadata() returns, or a list of "
        "monitoring location ids."
    )


def _require_files(
    query: Query, located: Collection[str], *, allow_missing: bool
) -> None:
    """Raise unless ``located``, the locations with a file, are enough for the scan."""
    missing = [x for x in query.locations if x not in located]
    if not located:
        raise ValueError(
            f"None of the {len(missing)} monitoring locations has a daily file. "
            "Call waterdata.get_daily() to query the API instead."
        )
    if missing and not allow_missing:
        raise ValueError(
            f"{len(missing)} monitoring locations have no daily file: "
            f"{', '.join(missing)}. Pass allow_missing=True to leave them out."
        )


def _require_versions(files: list[_File], recorded: list[dict[str, str]]) -> None:
    """Raise unless ``files`` are the versions in a record."""
    etags = {file.url: file.etag for file in files}
    changed = [
        file["monitoring_location_id"]
        for file in recorded
        if etags.get(file["url"]) != file["etag"]
    ]
    if changed:
        raise DataRetrievalError(
            f"USGS has rewritten or removed {len(changed)} of the record's files and "
            f"keeps no earlier version: {', '.join(changed)}. Scan again for the "
            "current rows."
        )


def _download(
    collection: str, urls: dict[str, str], finish: Callable[[list[_File]], Scan]
) -> FanOut[Any]:
    """The call for ``finish`` of a copy of each file in ``urls``, by location.

    A file that is not there is left out.
    """
    directory = Path(tempfile.mkdtemp(prefix="dataretrieval-"))
    # Not with the scan, because its relation can still be in use.
    atexit.register(shutil.rmtree, directory, ignore_errors=True)

    async def fetch(
        item: tuple[int, tuple[str, str]],
    ) -> tuple[pd.DataFrame, httpx2.Response]:
        client = active_client()
        if client is None:
            raise RuntimeError("fetch must run inside a FanOut run.")
        number, (location, url) = item
        response = await client.get(url, headers=default_headers(url))
        # The run keeps every response, and need not keep the files' contents.
        empty = empty_response(
            response.status_code, url, response.headers, response.elapsed
        )
        if response.status_code == 404:
            return pd.DataFrame(), empty
        raise_for_non_200(response)
        path = directory / f"{number}.parquet"
        await anyio.Path(path).write_bytes(response.content)
        file = _File(
            location,
            url,
            response.headers["etag"],
            pd.Timestamp(response.headers["last-modified"]).isoformat(),
            str(path),
        )
        return pd.DataFrame({"file": [file]}), empty

    return FanOut(
        list(enumerate(sorted(urls.items()))),
        fetch,
        RetryPolicy.from_configuration(adapter="waterdata"),
        lambda frame, _: (frame, finish(list(frame.get("file", [])))),
        service=f"lake {collection}",
        adapter="waterdata",
    )
