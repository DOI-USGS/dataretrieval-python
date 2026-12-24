"""Query the published daily values with SQL, and check and record what was read.

.. warning::

    An exploration (proposed ADR 0016). It can change or be removed without a
    deprecation.

USGS publishes daily values as one Parquet file per monitoring location.
:func:`dataretrieval.waterdata.bulk.get_daily` downloads them into one table.
:func:`scan` returns a DuckDB query over them that has not run, so a caller can
filter or summarize the files of many locations without loading every row.

The files can be out of date, and USGS rewrites them in place. So a :class:`Scan`
reads one version of each file or raises an error, :meth:`Scan.check` reports
problems in the rows, and :meth:`Scan.record` saves what :func:`repeat` needs to
read the same versions again.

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

from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

import httpx2
import pandas as pd

from dataretrieval import configuration, credentials
from dataretrieval._validation import require_one_of
from dataretrieval.exceptions import DataRetrievalError
from dataretrieval.ogc import check_monitoring_location_id, raise_for_non_200
from dataretrieval.transport.fanout import FanOut, active_client
from dataretrieval.transport.http import USER_AGENT, default_headers
from dataretrieval.transport.retry import RetryPolicy
from dataretrieval.waterdata.bulk._changes import change_requests
from dataretrieval.waterdata.bulk._files import _cutoff
from dataretrieval.waterdata.bulk._query import Query, parse
from dataretrieval.waterdata.catalog import (
    MAX_PAGE_SIZE,
    data_assets,
    format_time,
    location_of,
    search,
)
from dataretrieval.waterdata.endpoints import published_files_url
from dataretrieval.waterdata.utils import ogc_call

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation

__all__ = ["Scan", "repeat", "scan"]

#: The most files one scan reads. Each costs one request here and about two each time
#: the relation runs, and they count against the API's 1,000 an hour, unless
#: ``stac_api_key`` gives the files a count of their own (10,000).
_MAX_FILES = 300
_MAX_FILES_OWN_KEY = 1_000


@dataclass(frozen=True)
class _File:
    """One version of a published file."""

    monitoring_location_id: str
    url: str
    etag: str
    #: When it was written, as an ISO 8601 time.
    written: str
    bytes: int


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
        ``relation.query("name", sql)`` runs SQL on them. Each run reads the files
        again. If USGS has rewritten one since the scan, DuckDB raises an
        ``HTTPException`` with HTTP 412: call :func:`scan` again.

        The columns are the files', except that ``value`` is a number, null where
        the published text is not one, and ``value_text`` has that text.
    connection : duckdb.DuckDBPyConnection
        The connection the relation runs on. Pass it to another :func:`scan` to
        join the two.
    missing : list of str
        The requested locations that have no file and are not in the rows.
    """

    def __init__(
        self,
        query: Query,
        series: list[str] | None,
        files: list[_File],
        connection: DuckDBPyConnection,
        *,
        recent: bool = False,
    ) -> None:
        located = {file.monitoring_location_id for file in files}
        missing = [x for x in query.locations if x not in located]
        self.connection = connection
        self.missing = [] if recent else missing
        self._query = query
        self._series = series
        self._files = files
        self._recent = recent
        self._checks: dict[str, str] | None = None
        self._published = _open(connection, files)
        self.relation = self._select(self._published)
        if recent:
            newer = self._newer(missing)
            key = "time_series_id, time"
            kept = self.relation.join(newer.project(key), key, how="anti")
            self.relation = kept.union(newer)

    def check(self) -> pd.DataFrame:
        """Look for problems in the scan's rows.

        Reads the files, and queries the API for the rows changed since they were
        written.

        Returns
        -------
        pandas.DataFrame
            One row per problem and monitoring location, with columns
            ``finding``, ``status``, ``monitoring_location_id``, ``rows`` (how many
            have the problem), and ``remedy``. ``status`` is ``"found"``,
            ``"none"``, or ``"not_checked"`` for a problem that no USGS service
            gives a way to detect.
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
        checks = pd.DataFrame(
            rows,
            columns=["finding", "status", "monitoring_location_id", "rows", "remedy"],
        ).astype({"rows": "Int64"})
        self._checks = dict(zip(checks["finding"], checks["status"], strict=True))
        return checks

    def record(self) -> dict[str, Any]:
        """What the scan reads, for :func:`repeat`.

        Returns
        -------
        dict
            Values that ``json.dump`` can save: the query, the URL and version
            (ETag) of each file, and the result of each check, or ``None`` if
            :meth:`check` has not run. It has no API key. It does not include SQL
            the caller ran on ``relation``.
        """
        return {
            "package": USER_AGENT,
            "retrieved": datetime.now(UTC).isoformat(timespec="seconds"),
            "collection": self._query.collection,
            "monitoring_location_id": self._query.locations,
            "time_series_id": self._series,
            "time": self._query.args["time"],
            "missing": self.missing,
            "recent": self._recent,
            "files": [asdict(file) for file in self._files],
            "checks": self._checks,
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
        if self._series is not None:
            wanted = [ConstantExpression(x) for x in self._series]
            rows = rows.filter(ColumnExpression("time_series_id").isin(*wanted))
        return rows

    def _newer(self, missing: Iterable[str] = ()) -> DuckDBPyRelation:
        """The API's rows changed since the files, and all of the ``missing``'s."""
        import pyarrow as pa

        newest = self._published.aggregate(
            "monitoring_location_id, max(last_modified)"
        ).fetchall()
        written = {x.monitoring_location_id: x.written for x in self._files}
        cutoffs = {
            location: _cutoff(
                pd.Timestamp(time).tz_convert("UTC"), pd.Timestamp(written[location])
            )
            for location, time in newest
        }
        api, _ = ogc_call(
            # As text, so ``value_text`` keeps the digits USGS published.
            {"convert_type": False, "skip_geometry": True},
            self._query.collection,
            requests=change_requests(
                self._query, cutoffs, {}, missing=frozenset(missing)
            ),
        ).resume()
        # DuckDB would type a pandas column from a sample of its rows.
        rows = self.connection.from_arrow(pa.Table.from_pandas(api))
        published = zip(self._published.columns, self._published.types, strict=True)
        return self._select(
            rows.project(
                ", ".join(
                    f"CAST({name if name in rows.columns else 'NULL'} AS {type_}) "
                    f"AS {name}"
                    for name, type_ in published
                )
            )
        )

    def _count_problems(self) -> dict[str, pd.Series]:
        """The number of rows with each problem, by location."""
        groups = self.relation.aggregate(
            "monitoring_location_id, parameter_code, statistic_id, count(*) AS total, "
            "count(DISTINCT time_series_id) AS series, "
            "count(*) FILTER (approval_status <> 'Approved') AS provisional, "
            "count(*) FILTER (value IS NULL AND value_text IS NOT NULL) AS not_numeric"
        ).df()
        groups["several_series"] = groups["total"].where(groups["series"] > 1, 0)
        groups["changed"] = 0
        by_location = groups.groupby("monitoring_location_id")
        counts = {
            finding: by_location[finding].sum()
            for finding in ("changed", "provisional", "not_numeric", "several_series")
        }
        if not self._recent:
            # USGS can update ``last_modified`` and nothing else.
            compared = (
                "monitoring_location_id, time_series_id, time, value, "
                "approval_status, qualifier"
            )
            changed = self._newer().project(compared)
            changed = changed.except_(self.relation.project(compared))
            df = changed.aggregate("monitoring_location_id, count(*) AS n").df()
            counts["changed"] = df.set_index("monitoring_location_id")["n"]
        return counts


def scan(
    collection: Literal["daily"],
    series: pd.DataFrame | str | Iterable[str],
    *,
    time: Any = None,
    recent: bool = False,
    allow_missing: bool = False,
    connection: DuckDBPyConnection | None = None,
) -> Scan:
    """Prepare a query over the published files.

    Sends a catalog search and one request per file for its version. The rows are
    read when the result's ``relation`` runs.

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
        for every row of a location without a file. The API is queried once, when
        the scan is prepared. Such a scan cannot be repeated.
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
        For a location without a file, or for more files than the hourly request
        quota allows: 300, or 1,000 when ``stac_api_key`` is set.
    ImportError
        If DuckDB is not installed.
    """
    require_one_of(
        collection,
        ("daily",),
        name="collection",
        remedy="For continuous values, call waterdata.bulk.get_continuous().",
    )
    connection = _connected(connection)
    locations, series_ids = _selection(series)
    query = _query(collection, locations, time)
    items, _ = search(
        collection,
        query.locations,
        limit=MAX_PAGE_SIZE,
        ssl_check=True,
        service=f"lake {collection}",
    )
    urls = {location_of(item): href for item, _, href in data_assets(items)}
    _require_files(query, urls, allow_missing=allow_missing or recent)
    files = _versions(collection, urls)
    return Scan(query, series_ids, files, connection, recent=recent)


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
        If USGS has rewritten any of the files. It keeps no earlier version.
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
    files = [_File(**file) for file in record["files"]]
    root = published_files_url()
    for file in files:
        if not file.url.startswith(f"{root}/"):
            raise ValueError(
                f"The record names {file.url}, which is not a published file. Use a "
                f"record whose files are under {root}/."
            )
    urls = {file.monitoring_location_id: file.url for file in files}
    now = {file.url: file.etag for file in _versions(record["collection"], urls)}
    changed = [x.monitoring_location_id for x in files if now[x.url] != x.etag]
    if changed:
        raise DataRetrievalError(
            f"USGS has rewritten {len(changed)} of the record's files and keeps no "
            f"earlier version: {', '.join(changed)}. Scan again for the current rows."
        )
    query = _query(
        record["collection"], record["monitoring_location_id"], record["time"]
    )
    return Scan(query, record["time_series_id"], files, connection)


def _connected(connection: DuckDBPyConnection | None) -> DuckDBPyConnection:
    """``connection``, or a new one."""
    try:
        import duckdb
    except ImportError as e:
        raise ImportError(
            "Scanning the published files needs DuckDB, which is not installed. "
            'Install it with pip install "dataretrieval[lake]".'
        ) from e
    return duckdb.connect() if connection is None else connection


def _query(collection: str, locations: str | list[str] | None, time: Any) -> Query:
    text = format_time(time, service=f"lake {collection}")
    return parse(collection, {"monitoring_location_id": locations, "time": text})


def _selection(
    series: pd.DataFrame | str | Iterable[str],
) -> tuple[str | list[str] | None, list[str] | None]:
    """The locations ``series`` names, and its time series ids if it has them."""
    if not isinstance(series, pd.DataFrame):
        return check_monitoring_location_id(series), None
    if "data_type" in series:
        series = series[series["data_type"] == "Daily values"]
    for column in ("time_series_id", "combined_meta_id"):
        if column in series:
            locations = series["monitoring_location_id"].unique().tolist()
            return locations, series[column].unique().tolist()
    raise ValueError(
        "The `series` table has no time_series_id or combined_meta_id column. Pass "
        "the table waterdata.get_combined_metadata() returns, or a list of "
        "monitoring location ids."
    )


def _require_files(query: Query, urls: dict[str, str], *, allow_missing: bool) -> None:
    """Raise unless ``urls`` has the files the scan needs, and not too many."""
    missing = [x for x in query.locations if x not in urls]
    if not urls:
        raise ValueError(
            f"None of the {len(missing)} monitoring locations has a daily file. "
            "Call waterdata.get_daily() to query the API instead."
        )
    if missing and not allow_missing:
        raise ValueError(
            f"{len(missing)} monitoring locations have no daily file: "
            f"{', '.join(missing)}. Pass allow_missing=True to leave them out."
        )
    most = _MAX_FILES if configuration.stac_api_key() is None else _MAX_FILES_OWN_KEY
    if len(urls) > most:
        raise ValueError(
            f"The scan would read {len(urls):,} files, and the limit is {most:,}, to "
            "stay within the hourly request quota. Pass fewer monitoring locations, "
            f"or set stac_api_key, which raises the limit to {_MAX_FILES_OWN_KEY:,}."
        )


def _versions(collection: str, urls: dict[str, str]) -> list[_File]:
    """The version of each file now, by location, from its response headers."""

    async def fetch(
        item: tuple[str, str],
    ) -> tuple[pd.DataFrame, httpx2.Response]:
        client = active_client()
        if client is None:
            raise RuntimeError("fetch must run inside a FanOut run.")
        location, url = item
        response = await client.head(url, headers=default_headers(url))
        raise_for_non_200(response)
        file = _File(
            location,
            url,
            response.headers["etag"],
            pd.Timestamp(response.headers["last-modified"]).isoformat(),
            int(response.headers["content-length"]),
        )
        return pd.DataFrame({"file": [file]}), response

    call = FanOut(
        sorted(urls.items()),
        fetch,
        RetryPolicy.from_configuration(adapter="waterdata"),
        service=f"lake {collection}",
        adapter="waterdata",
    )
    return list(call.resume()[0]["file"])


def _open(connection: DuckDBPyConnection, files: list[_File]) -> DuckDBPyRelation:
    """The rows of these versions of the files. Nothing but a schema is read."""
    connection.install_extension("httpfs")
    connection.load_extension("httpfs")
    _pin(connection, files)
    return connection.read_parquet([file.url for file in files])


def _pin(connection: DuckDBPyConnection, files: list[_File]) -> None:
    """Make every request for a file name its version, with a DuckDB secret each.

    The service then answers HTTP 412 once the file is rewritten. Without this,
    a file rewritten at the same length gives other values and no error.
    """
    secrets = connection.execute("SELECT name FROM duckdb_secrets()").fetchall()
    pinned = {name for (name,) in secrets}
    urls = {name.partition(" ")[0] for name in pinned}
    for file in files:
        name = f"{file.url} {file.etag}"
        if name in pinned:
            continue
        if file.url in urls:
            # DuckDB would send one ETag for both, and the earlier scan would read
            # the newer file without an error.
            raise ValueError(
                f"Another scan on this connection reads an earlier version of "
                f"{file.url}. Use a new connection: omit `connection`."
            )
        quoted = name.replace('"', '""')
        connection.execute(
            f'CREATE SECRET "{quoted}" '
            "(TYPE http, SCOPE $scope, EXTRA_HTTP_HEADERS $headers)",
            {"scope": file.url, "headers": _headers(file)},
        )


def _headers(file: _File) -> dict[str, str]:
    """The headers of every request for ``file``: its version, and the API key."""
    key = credentials.api_key(file.url)
    return {"If-Match": file.etag, **({"X-Api-Key": key} if key else {})}
