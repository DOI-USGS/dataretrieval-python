"""Bulk retrieval of the Water Data ``daily`` and ``continuous`` collections.

USGS publishes both collections as Parquet files, one set per monitoring location,
indexed by the Water Data STAC catalog
(https://waterdata.usgs.gov/blog/api-faster-access/). :func:`get_daily` and
:func:`get_continuous` combine those files with the latest additions and revisions
from the OGC API, and return one table with the columns and types of
:func:`dataretrieval.waterdata.get_daily` and
:func:`dataretrieval.waterdata.get_continuous`, less the record id. Without ``time``,
they return the full period of record.

A location has one ``daily`` file. Its ``continuous`` data are in two:
``historical``, and ``current`` for about the last 150 days. :func:`get_continuous`
joins them into one time series.

:func:`get_urls` lists the files, for users who wish to download the Parquet files
using a different method.

For example, ``get_continuous("USGS-0208458892")`` returns every continuous
record of one gage.

Reading the files needs pyarrow: ``pip install "dataretrieval[pyarrow]"``.
"""

from __future__ import annotations

from dataretrieval.waterdata.bulk._getters import get_continuous, get_daily
from dataretrieval.waterdata.bulk._urls import get_urls

__all__ = ["get_continuous", "get_daily", "get_urls"]
