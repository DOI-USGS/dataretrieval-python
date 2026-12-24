0016. Offer a lazy query over the published files
=================================================

Status
------

Proposed. An exploration: the code exists to test the decision, and accepting it
depends on the trial described under Compliance.

Context
-------

USGS publishes daily values as 40,055 Parquet files, one per monitoring location,
about 3 GB in all (2026-12-23). ``waterdata.bulk`` downloads the files a query needs
into one table. That suits a caller who wants every row, and not one who wants a
summary of many locations.

More callers are now programs that can write SQL. They can read the files without
this package, but several failures return a plausible result and no error:

- A file can lack revisions. Of three files written on 2026-10-27, two still lacked
  qualifiers that USGS added on 2026-11-04 or later (2026-12-23).
- USGS rewrites a file at the same URL. A reader that kept the old file's layout got
  different values, without an error, when the new file had the same length.
- Some locations have no file: 17 of 300 in Idaho.
- Some locations have several series for one parameter and statistic, and an average
  over the location mixes them.

Decision
--------

**Add** ``waterdata.lake.scan``, **which returns a query that has not run.** The
result's ``relation`` is a DuckDB relation. The caller adds SQL to it and converts
the answer to pandas, Polars, or Arrow, so there is no new query interface to learn.

**Read one version of each file.** ``scan`` requests each file's ETag, and every
later request for the file sends it as ``If-Match``. The service answers HTTP 412
once the file is rewritten. ``record`` returns the query and the ETags as JSON, and
``repeat`` prepares the same query, or names the files that have changed.

**Report problems, and what was not checked.** ``check`` returns a table of the
problems found. A problem that no service gives a way to detect, such as a deleted
row, is reported as ``not_checked``.

**Share the change query with** ``waterdata.bulk``. ``recent=True`` adds the rows
changed since the files were written, with the same cutoffs and requests.

**Keep it in this package, with DuckDB optional.** It uses the package's catalog
search, change query, API keys, and retries. ``get_combined_metadata`` already finds
time series, so ``scan`` accepts its table and there is no function of its own for that.

Consequences
------------

- A summary of many locations does not load every row into memory.
- A scan is limited to 300 files, or 1,000 with ``stac_api_key``, because each file
  takes about three requests and the files share the API's hourly quota.
- Each run of a relation reads the files again.
- DuckDB sends the file requests, so this package's retries, progress, and
  concurrency setting do not apply to them.
- DuckDB downloads its ``httpfs`` extension on first use.
- ``check`` cannot find a missing revision that is older than the newest change in
  the file, or a deleted row.

Rejected alternatives:

- **Route** ``get_daily`` **to the files** (#476). It makes existing calls faster and
  does not change what they return. It can be added independently of this.
- **Return a DataFrame.** ``waterdata.bulk`` does.
- **A separate package.** It would repeat the parts listed above, or import this
  package's private modules.

If USGS published each collection as one table with versions, such as an Apache
Iceberg table whose files never change, then the file limit, the ETags, and
``allow_missing`` would not be needed, and a record would name a version of the
table. ``scan`` could then cover the country without a change to its interface.

Compliance
----------

``tests/waterdata_lake_test.py`` covers each behavior above. Its tests of ``If-Match``
read from a local web server.

Accept this decision only if it helps. Give an agent about 20 hydrology questions
with known answers, once with ``waterdata.lake`` and once without it, and compare
correct answers, errors it did not notice, tokens, and time. If ``waterdata.lake``
does not have the fewest unnoticed errors, reject this ADR and remove the module.

Notes
-----

``continuous`` is not covered. A location has two files for it that can both contain
a row, and a national scan would read about 89 GB.
