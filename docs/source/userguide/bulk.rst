.. _bulk-downloads:

==============
Bulk downloads
==============

USGS publishes the Water Data ``daily`` and ``continuous`` collections in two ways: an
OGC API, and Parquet files indexed by a STAC catalog, one set of files per monitoring
location. The API suits a query limited in time or space. The files suit full periods
of record and many monitoring locations.

====================================================  ==================================
To get                                                Use
====================================================  ==================================
A few locations over a short time                     ``waterdata.get_daily``,
                                                      ``waterdata.get_continuous``
Full periods of record, or many locations             ``waterdata.bulk.get_daily``,
                                                      ``waterdata.bulk.get_continuous``
The files, to read with another tool such as DuckDB   ``waterdata.bulk.get_urls``
====================================================  ==================================

Reading the files needs ``pyarrow`` (``pip install "dataretrieval[pyarrow]"``).

Get the data
------------

:func:`~dataretrieval.waterdata.bulk.get_daily` and
:func:`~dataretrieval.waterdata.bulk.get_continuous` read the historical period of
record from the files and use the API for the latest changes to the data. They return
one table with the columns and types of ``waterdata.get_daily`` and
``waterdata.get_continuous``, except the record id:

.. code-block:: python

   from dataretrieval.waterdata import bulk

   # The whole period of record: omit ``time``.
   df, md = bulk.get_continuous("USGS-0208458892")

   # Or a bounded time interval.
   df, md = bulk.get_daily(sites, parameter_code="00060", time="1990-01-01/..")

Two things differ from the API's result:

- The files contain no ``daily_id`` or ``continuous_id``. ``(time_series_id, time)``
  identifies a unique record.
- A record deleted from the API is still returned until its location's file is next
  written, which can take weeks.

Read the files yourself
-----------------------

:func:`~dataretrieval.waterdata.bulk.get_urls` searches the STAC catalog and returns one
row per file, with its URL. It downloads nothing:

.. code-block:: python

   files, md = bulk.get_urls(
       "daily", filter="state_code = '39' AND site_type_code = 'ST'"
   )

Its reference page has examples for DuckDB and Dask, and shows how to remove the records
that a location's two ``continuous`` files both contain.

Quota
-----

Every file downloaded counts against an API key's hourly quota. For a query of more than
about 1,000 files, set a second key: see :ref:`configuration-bulk`.
