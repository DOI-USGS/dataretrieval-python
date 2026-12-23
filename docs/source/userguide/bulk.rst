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

   # The monitoring locations to read, by id.
   sites = ["USGS-02037500", "USGS-0208458892"]

   # The whole period of record: omit ``time``.
   df, md = bulk.get_continuous("USGS-0208458892")

   # Or a bounded time interval.
   df, md = bulk.get_daily(sites, parameter_code="00060", time="1990-01-01/..")

Select monitoring locations by id, or by state, county, site type, agency, or hydrologic
unit code. The values match exactly, and a location must match every argument:

.. code-block:: python

   df, md = bulk.get_daily(
       state="Ohio", site_type_code="ST", parameter_code="00060"
   )

This selects from the locations that have files. One whose first file is not published
yet is returned only when it is named in ``monitoring_location_id``.

.. tip::

   A query over a large area or a long time can return far more data than expected.
   Before you download it, use
   :func:`~dataretrieval.waterdata.get_combined_metadata` to see how many time series
   match, and when each begins and ends:

   .. code-block:: python

      from dataretrieval.waterdata import bulk, get_combined_metadata

      # One row per time series: 12 gages in December 2026.
      series, md = get_combined_metadata(
          hydrologic_unit_code="10020007", parameter_code="00065", statistic_id="00011"
      )
      sites = series["monitoring_location_id"].unique().tolist()

      df, md = bulk.get_continuous(sites, parameter_code="00065")

Two things differ from the API's result:

- The files contain no ``daily_id`` or ``continuous_id``. ``(time_series_id, time)``
  identifies a unique record.
- A record deleted from the API is still returned until its location's file is next
  written. USGS updates the files nightly, but does not rewrite every file each night:
  one whose records have not changed can stay as it is for weeks.

Read the files yourself
-----------------------

:func:`~dataretrieval.waterdata.bulk.get_urls` searches the STAC catalog and returns one
row per file, with its URL. It does not download the data files themselves:

.. code-block:: python

   files, md = bulk.get_urls("daily", state="Ohio", site_type_code="ST")

Its reference page has examples for DuckDB and Dask, and shows how to remove the records
that a location's two ``continuous`` files both contain.

.. _bulk-result-size:

Result size
-----------

A bulk query can return more rows than fit in memory, and the number of rows is not
known until the files are read: the catalog lists the files, but not their sizes.
To see how many files a query reads before you run it, pass the same locations to
:func:`~dataretrieval.waterdata.bulk.get_urls`.

The getters add up the memory the rows take as each file
is read. Once the total is over ``max_result_size`` (1 GB by default, about 6 million
rows), they start no further downloads and raise
:class:`~dataretrieval.exceptions.ResultTooLarge`. They do not return the rows read so
far, because an incomplete table could be mistaken for the whole result. Pass fewer
monitoring locations (for a state, one county at a time) or a shorter ``time``, or set
a larger limit:

.. code-block:: python

   import dataretrieval
   from dataretrieval.waterdata import WaterdataConfiguration, bulk

   with dataretrieval.configure(WaterdataConfiguration(max_result_size="8 GB")):
       df, md = bulk.get_continuous(sites)

Or in the configuration file:

.. code-block:: toml

   [waterdata]
   max_result_size = "8 GB"

A call uses several times the memory of its rows while it reads and combines the
files, so set the limit well below what the computer has. Rows that come from the API
are not counted.

Quota
-----

Every file downloaded counts against an API key's hourly quota. For a query of more than
about 1,000 files, set a second key: see :ref:`configuration-bulk`.
