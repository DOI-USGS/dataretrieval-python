0016. Offer a lazy query over the published files
=================================================

Status
------

Proposed. An exploration: the code exists to test the decision, and accepting it
depends on the trial described under Compliance.

Context
-------

USGS publishes daily values as 40,055 Parquet files, one per monitoring location,
about 3 GB in all (2026-12-23). ``waterdata.bulk`` reads the files a query needs into
one table. That suits a caller who wants every row, and not one who wants a summary
of many locations.

More callers are now programs that can write SQL. They can read the files without
this package, but several failures return a plausible result and no error:

- A file can lack revisions. Of three files written on 2026-10-27, two still lacked
  qualifiers that USGS added on 2026-11-04 or later (2026-12-23).
- USGS rewrites a file at the same URL, so the same code can give another answer a
  day later.
- Some locations have no file: 17 of 300 in Idaho.
- Some locations have several series for one parameter and statistic, and an average
  over the location mixes them.

Decision
--------

**Add** ``waterdata.lake.scan``, **which returns a query that has not run.** The
result's ``relation`` is a DuckDB relation. The caller adds SQL to it and converts
the answer to pandas, Polars, or Arrow, so there is no new query interface to learn.

**Download each file once, and let DuckDB read the copies.** The published files are
small, about 75 KB on average, and DuckDB fetches a file of that size whole. Reading
them in place would cost three requests a file: one for its version, and two when
DuckDB opens and reads it. Each request counts against the hourly quota.

**Record what was read.** ``record`` returns the query and each file's ETag as JSON.
``repeat`` downloads the files again and prepares the same query, or names the files
that have changed.

**Report problems, and what was not checked.** ``check`` returns a table of the
problems found. A problem that no service gives a way to detect, such as a deleted
row, is reported as ``not_checked``.

**Share the change query with** ``waterdata.bulk``. ``recent=True`` adds the rows
changed since the files were written, with the same cutoffs and requests.

**Keep it in this package, with DuckDB optional.** It uses the package's catalog
search, change query, API keys, retries, and resumable downloads.
``get_combined_metadata`` already finds time series, so ``scan`` accepts its table.

Consequences
------------

- A summary of many locations does not load every row into memory.
- The files stay on disk until Python exits.
- ``repeat`` succeeds only until USGS rewrites one of the files, which is the next
  night for an active location. A caller who needs the rows later must save them.
- ``check`` cannot find a missing revision that is older than the newest change in
  the file, or a deleted row.

Rejected alternatives:

- **Read the files in place.** Besides the requests, DuckDB would need the API key,
  its ``httpfs`` extension, and an ``If-Match`` header for each file, because a file
  rewritten at the same length gives other values and no error. It may suit the
  ``continuous`` files, which are larger.
- **Route** ``get_daily`` **to the files** (#476). It makes existing calls faster and
  does not change what they return. It can be added independently of this.
- **Return a DataFrame.** ``waterdata.bulk`` does.
- **A separate package.** It would repeat the parts listed above, or import this
  package's private modules.

If USGS published each collection as one table with versions, such as an Apache
Iceberg table whose files never change, DuckDB could read the table in place, and a
record would name a version that can still be read. ``scan`` could then cover the
country without a change to its interface.

Compliance
----------

``tests/waterdata_lake_test.py`` covers each behavior above.

Accept this decision only if it helps. Give an agent about 20 hydrology questions
with known answers, once with ``waterdata.lake`` and once without it, and compare
correct answers, errors it did not notice, tokens, and time. If ``waterdata.lake``
does not have the fewest unnoticed errors, reject this ADR and remove the module.

Notes
-----

``continuous`` is not covered. A location has two files for it that can both contain
a row, and all of them take about 89 GB.
