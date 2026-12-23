ADR 0014: Read history from the nightly files and changes from the API
=======================================================================

Status
------

Proposed

Context
-------

Since October 2026, USGS publishes the ``daily`` and ``continuous`` OGC
collections a second way: as Parquet files, one set per monitoring location,
written by a nightly job and indexed by the Water Data STAC catalog
(https://waterdata.usgs.gov/blog/api-faster-access/). ``continuous`` has two
files per location, ``historical`` and ``current``. ``historical`` ends 150
days before the night it was last written, and ``current`` starts at the
next value, so ``current`` contains 150 days or more. On 2026-11-23, every
``current`` file sampled had been written that night, and ``historical``
files had been written on dates from 2026-10-26 to that night.

The two sources trade speed for freshness. Paging the OGC API for the full
daily discharge record of 40 Ohio gages took 39.8 s; downloading their files
took a few seconds. But a file is a snapshot. It is usually a day behind the
API, and WDFN says it can be a week behind, so a caller reading only files
misses the newest values and every revision since the snapshot.

The files contain what is needed to close that gap. Every record has the same
``last_modified`` as in the API, and the overlapping records were identical in
value and approval status when compared. A record changed after the file was
written therefore has a larger ``last_modified`` than any record in the file,
and an OGC query can select exactly those changes.

Two facts constrain the result's shape. ``daily_id`` and ``continuous_id`` are
random version-4 UUIDs (checked against hashes of ``time_series_id`` and
``time``). They are stable, and each resolves as the record's item in the OGC
API, but they contain no data and the files omit them, so a row read from a file
cannot contain one. And a ``last_modified`` query returns changes but not deletions:
a deleted record has no row to select. Nothing else in the API reports one
(checked 2026-12-21): a response has no ``numberMatched``, ``resultType=hits``
is rejected, and no collection lists deleted records.

Decision
--------

**Add bulk getters that always read the files.** A public package,
``waterdata.bulk``, has ``get_daily`` and ``get_continuous``. Each serves every
query from the files plus the API's changes, and its signature lists only the
arguments the files can answer: ``monitoring_location_id``, required because
the files are published per location; ``time``; the filters below; and
``skip_geometry``. Any other argument is a ``TypeError`` at the call. The
result has the columns and types of ``waterdata.get_daily`` and
``waterdata.get_continuous``, less the record id (below). ``bulk.get_urls``
lists the files for a Parquet reader of the caller's own. The bulk getters
change no existing call.

**Let the existing getters choose the path with a setting.** The Water Data
adapter gains a boolean ``auto_routing`` setting (ADR 0011), set with
``WaterdataConfiguration(auto_routing=...)`` or in the ``[waterdata]`` table of the
configuration file. When it is ``True``, a router sends a large query the files
can answer to the bulk getters' files route, and every other query to the
API. ``get_daily`` and ``get_continuous`` keep their signatures. The default
is ``False``, which keeps the API path and the record id, so no existing call
changes. With ``auto_routing``, a query large enough to be read from the files can
return a record the API has deleted, and adding a location can be what makes it
large enough. A caller accepts that by setting it, not by default.

The choice is a setting because it changes how a query runs, not what it
requests, like ``parallel_chunks`` and ``api_version``. A keyword would add
a parameter to two signatures and a decision to every call. A caller who wants the files
for every query calls the bulk getters, so the setting has no mode for that.
Like ``api_version``, it has no environment variable (ADR 0011 rejects one
for adapter-only settings).

**The files route is private to** ``waterdata.bulk``. ``bulk/_retrieval.py`` is its one entry point. The bulk getters build
their arguments as the API getters do and hand them to ``parse``
(``bulk/_query.py``), which
makes a ``Query``, and then to ``read``, which returns its result by running
``bulk/_files.py`` (the catalog search and the downloads) and
``bulk/_changes.py`` (the change query and the merge). The router,
``waterdata/_routing.py``, calls ``read`` too, but makes its ``Query`` with
``files_query``, which returns ``None`` for a query the files cannot answer,
so the router does not repeat the list of arguments the files take. The error
for a refused catalog search or file names the API getter with ``auto_routing=False``,
from either entry point, since with ``auto_routing`` that getter could read the files
again. An import contract keeps
``waterdata.bulk`` from importing the router or the API getters, so the
package can be released without them. Nothing in ``bulk``'s private modules is
public, so its plan, merge, and file handling can change without a
deprecation. What differs between ``daily`` and ``continuous`` (the accepted
filters, a date or a timestamp ``time``, the ``historical`` file, the API's
limit on ``time``) is one table in ``bulk/_query.py``, and the terms of the row
estimate are one table in the router. Both collections return each
location's point, which the file rows take from its catalog item.

**The files route returns no record id, and with** ``auto_routing`` **neither
does the API.** ``daily_id`` / ``continuous_id`` is not in the files, so a
bulk getter's result has none. With ``auto_routing`` it is left out whether the
files or the API answered, unless ``properties`` names it (as ``id`` or by
its column name). A column filled only for the rows changed since last night
is of no use to a caller, and the columns would otherwise depend on how many
locations the query named, or on an argument such as ``max_rows`` that only
the API accepts. ``(time_series_id, time)`` identifies a record in both.
Without the setting, nothing changes.

**The metadata sums the requests that answered the query.** The API path
already reports a query it splits that way: ``md.query_time`` is the sum of
every request's time, and ``md.header`` the headers reporting the lowest
remaining quota. The files path does the same over the catalog search, the
downloads, and the change query. Its ``md.url`` is the catalog search's, the
first request the call sends, so with ``auto_routing`` ``md.url`` shows which path
answered. ``md.header`` counts only the requests sent the change query's key,
so with ``stac_api_key`` it reports the ``api_key`` quota.

**A snapshot plus its changes.** For the requested monitoring locations:

1. Search the catalog for their files. ``waterdata.catalog.search`` splits
   the identifiers across searches that each fit the edge firewall's URL
   limit, and runs them as chunks of one fan-out.
2. Download every file as one fan-out chunk (ADR 0008), and read only the rows
   matching the query's stable filters and ``time``. ``historical`` is skipped
   when ``time`` starts within the last 120 days.
3. Take each location's snapshot time ``T`` as the largest ``last_modified``
   in its files, but no later than a day before the file was written (its
   ``Last-Modified`` header). Read it from the row-group statistics. For
   ``continuous``, take the ``current`` file's. The day is a margin for a record
   stamped just before the file was written and stored just after. It counts from
   the write, not from ``T``, because USGS can reload a location's whole record
   within an hour: for 18 Ohio gages reloaded in September 2025, an hour before
   ``T`` was 48% of the rows, and the start of its day 51%. No file at 118
   locations lacked a record stamped up to its newest change (2026-12-22).
   Because ``T`` comes from the file, the path does not assume how far the
   files are behind. ``historical`` contains only old records, so its newest
   change can be months older than the night it was written, and a
   ``current`` file older than its ``historical`` (a cached copy) lacks the
   changes since its own snapshot. This rule depends on ``historical``
   being rewritten the night after one of its records changes: on
   2026-11-23, no record in the range of five older ``historical`` files had
   changed in the API since the file was written.
4. Send one OGC query, the *change query*, divided into requests. Some select
   the records with ``last_modified > T`` at a group of locations. One, where a
   location's ``current`` file starts more than 12 hours after its
   ``historical`` file ends, requests every record between them. Two files
   written on different nights leave that span in neither, and its records have
   not changed, so no change request returns them. A gage that recorded
   nothing there costs an empty answer. The rest ask for the whole query at
   locations without a usable file.
   ``ogc_call`` takes the list (``requests``) and splits one further only to fit
   the byte limit, so the caller's ``parallel_chunks`` does not apply to it. The
   API's time to answer a
   change request grows with the locations it names (cold, 2026-11-24: 100
   gages took 12.1 s as one request and 1.2 s as ten), so the change requests
   are sized for up to 8, then 10 locations each, but no more
   requests than the concurrency cap, since the rest would wait their turn
   and add only quota. A request names at most 100 locations, or 25 when their
   ``T`` differ, because its filter then has a clause for each.
5. Concatenate, and keep the API's version of every ``(time_series_id,
   time)`` present in both.

**The steps overlap.** Steps 1 and 2 and most of step 4 run side by side, as one
fan-out (``JointFanOut``, ADR 0008). The file URLs follow from the location ids,
so the downloads do not wait for the catalog, and an active location's file is at
most two days old, so the change query first asks for two days of changes at
every location. Once the files are read, the catalog decides which of them count:
a file it no longer lists can remain at its URL, and is left out. The change
query then gains the requests the guess could not make: the changes at a location
whose ``T`` is older, the gaps, and the locations without a file. A file can miss
revisions for weeks (three Idaho ``daily`` files written on 2026-10-27 still
lacked revisions of 2026-11-04 on 2026-12-21), so an old file is never taken to
mean that nothing changed. The cost is requests: one for each guessed file that
does not exist, and a second set of change requests where files are old.

The ``continuous`` collection rejects a ``time`` with an open start or a span
over 1,100 days (HTTP 400), as the argument or, since some day after
2026-11-23, in a filter. Without a ``time`` it searches only the last year, even
with a filter. So when one request cannot cover the query's ``time``, step 4
repeats its requests for each window of at most 1,100 days, newest first. A window
names only the locations whose records reach it: back to the first record
``time-series-metadata`` has for them, which is asked for beside the catalog
search, before the other steps. A request names at most 10 locations, because
over an old window the API took 3 s for 1 location, 16 s for 20, and over 58 s
for 100 (cold, 2026-12-21). The cost is requests: a 20-year record needs 7
windows for each group of up to 10 locations.

A ``daily`` change request sends no ``time`` at all, and only the request for
locations without a file does. With the query's window, the API
took up to 9 s cold to answer a change query that returned few rows; without
it, 2 to 6 s. The rows outside the window are dropped before step 5, which
would otherwise keep them. Measured cold on 2026-11-24, each run on
never-queried sites with its own window, the daily files path was faster
without the window in 5 of 7 query shapes (for 25 gages over 5 years, 4.6 s
instead of 10.3 s), the same in 1, and 2 s slower in 1 (30 gages over 10
years). ``continuous`` keeps its window: without one, its change query took
11 to 14 s or timed out, against 2 to 7 s with it.

What remains after the shared fan-out is its ``finalize`` hook, so resuming an
interruption (``exc.call.resume()``) returns the whole result. Whichever step
was interrupted, ``exc.partial_frame``
contains the rows of the files read so far, raw as on the API path: the
snapshot's values, before the merge and the ``approval_status`` and
``method_category`` filters. A file that
returns 404 is treated as missing and its location gets the whole query; any
other error on a file is raised.

.. figure:: 0014-cloud-optimized-architecture.png
   :alt: At left, a get_continuous call for 50 monitoring locations since
      2025-07-01. It leads to a catalog request and, through Parquet URLs
      built from the location ids, to the chunk plan, with one row per
      monitoring location and columns for the historical file, the current
      file, and the records new since T, above a time axis. Then, left to
      right: the fan-out; a dashed line between dataretrieval-python and
      api.waterdata.usgs.gov; the load balancer; and the OGC API, Parquet
      files, and STAC catalog endpoints. Chunks 1 to 100, two per location, go
      to the files, chunks 101 to 108, up to seven locations each after T, go
      to the OGC API, and the catalog request goes to the STAC catalog. A
      dashed arrow marked "if needed" returns from the fan-out to the column
      of new records.
   :width: 100%

   One ``get_continuous`` call for 50 monitoring locations, read from the files
   (``bulk.get_continuous``, or ``auto_routing`` for a query this large). The
   Parquet URLs follow from the location ids, so the catalog request and all
   108 chunks start together, in one fan-out. Chunks 1 to 100 read the files up
   to ``T``, and chunks 101 to 108 ask the OGC API for the records changed in the
   last two days, up to 7 locations each: step 4 splits the change query into at
   most 8 requests. The catalog then says which of the files read count. The
   dashed arrow is a second round, sent only where the first left something out:
   a file older than two days, a gap between two files, a missing file, or a file
   the catalog lists elsewhere. Every request goes
   to the same load balancer, which routes it by path. The plan shows
   locations 1 to 4, 49, and 50, and its column widths follow the time axis;
   the new column covers a few days, so it is drawn as wide as its label. The
   figure's source is ``0014-cloud-optimized-architecture.tex`` in this
   directory.

**Filters are classified by whether a record can change them.**
``parameter_code``, ``statistic_id``, ``time_series_id``, and
``unit_of_measure`` are fixed when a record is written, so they are applied
while reading the files and sent with the change query.
``approval_status`` and ``method_category`` can change after a record is
written, so the change query does not send them, and the merge applies them.
Otherwise a file row that was Provisional at the snapshot and is Approved now
would be returned for ``approval_status="Provisional"``. The change query
would never fetch the Approved version, so nothing would replace it.

**A bulk getter rejects what the files cannot answer before any request.**
Its signature lists only the arguments the files route accepts, and a test
pins the two together. An empty ``monitoring_location_id`` or a duration in
``time`` raises ``ValueError``.

**The router chooses per query, without a request.** A query the bulk
getters could not take goes to the API: one without
``monitoring_location_id``, or with ``filter``, ``properties``, ``max_rows``,
``convert_type=False``, a duration in ``time``, or ``method_category`` for
``daily``. A ``continuous`` query whose ``time`` the API rejects goes to the
files, whatever its size. One without ``time`` goes to the API, which returns
only the most recent year, where the files would return the whole record.
Otherwise the router estimates the rows
the API would page through, as locations x series x values per day x days,
and reads the files when that exceeds a base (3,000 rows for ``daily``,
4,000 for ``continuous``) plus a per-location
download cost: 100 rows' worth for a daily or ``current`` file, 10,000 for a
``historical`` one. The series count comes from ``parameter_code`` and
``statistic_id`` (2 for daily and 3 for continuous when neither is given),
and an open-ended ``time`` counts as a typical record (40 years daily, 20
continuous). The estimate can be wrong: it is too high for a location whose
record is short, and too low for one with many series. The rule is tuned so
that a wrong choice costs at most a second or so, while the right one saves
minutes on large pulls. The estimate does not count the change query's rows,
which grow with the files' age.

The bases come from a benchmark run on 2026-12-22 against the live services,
after the steps were overlapped, with fresh monitoring locations for every run,
so that no run was served from a cache warmed by another. Paging cost
0.5 to 0.7 s plus 1 s per 5,000 to 8,000 rows; the files cost about 0.9 s for one
small file. Over the 32 query sizes used to choose them, the new bases lost
1.2 s in all to wrong choices, the worst 0.6 s, where the first ones (5,000 and
10,000, from when the files cost about 2 s) lost 5.7 s, the worst 1.0 s. On 14
other sizes, at locations not used before, the new bases picked the faster path
in 13 and lost 0.3 s; the first ones picked it in 7 and lost 7.2 s. The
remaining misses are mostly ``daily`` queries at locations with short records.
Medians of 1 to 3 runs:

=============================================  ========  =======
Query                                          API       Files
=============================================  ========  =======
1 location, 7 days continuous                  0.6 s     0.9 s
1 location, 100 days continuous                1.9 s     0.9 s
3 locations, 300 days continuous               31.1 s    6.9 s
10 locations, 1 year daily                     1.0 s     1.1 s
5 locations, 5 years daily                     2.4 s     1.1 s
100 locations, whole daily record [1]_         304.5 s   9.7 s
=============================================  ========  =======

.. [1] Measured on 2026-11-22, before the steps were overlapped.

With ``auto_routing`` the router
asks the OGC engine for a result without the record id (``include_id=False``).
The engine applies it where it shapes every result, so a resumed call has the
same columns.

**pyarrow is an optional extra,** ``dataretrieval[pyarrow]``, imported only on
the files route. Without it, a bulk getter raises ``ImportError`` naming the
install command, before any request. A query the setting sends to the files
pages the API instead and emits a ``UserWarning`` that names the install
command. A setting can come from a shared configuration file, and a missing
optional dependency should not turn a working call into a failure. The exception is a
``continuous`` ``time`` the API rejects (over 1,100 days, or an open start):
only the files can answer it, so it raises ``ValueError`` naming the install
command and the shorter ``time`` before any request.

Consequences
------------

- For the 40-gage pull above, the files route returned the same 421,785 rows,
  values, columns, and types in 10.6 s instead of 39.8 s. One site's
  continuous discharge since 2025 took 3.1 s instead of 5.9 s. A short query
  for one location gains nothing, which is why the router sends it to the
  API.
- A bulk getter's result has no ``daily_id`` / ``continuous_id`` column.
  With ``auto_routing``, neither has any ``get_daily`` or ``get_continuous``
  result, including the small ones the router sends to the API, unless
  ``properties`` names it.
- The bulk getters and the setting change no existing call, so each can be
  released in a minor release. Making it the default would need a
  major one, because it removes the record id.
- A point read from the files comes from the catalog, which rounds
  coordinates to 9 decimal places: under a millimeter from the API's, but
  not equal to it.
- A record deleted from the API since its file was written is still returned,
  until that file is next written. A ``daily`` or ``current`` file is written
  every night. A ``historical`` file is not, and whether a deletion causes it to
  be written is not known, so a record deleted from it could be returned for
  weeks or longer. The cases examined for this record were the trailing edge of
  a rolling window: Provisional daily values drop out after three years, and
  some series keep only 120 days. A WDFN reviewer later saw a bulk result with
  50 rows more than the API's, not yet examined. On 2026-12-21, results for 20
  large gages and 230 randomly chosen locations (the latter over windows of 30
  to 200 days), about 2.8 million rows, contained no such row.
- The path depends on behavior USGS has not documented as a contract: the
  file URL layout, the ``current`` / ``historical`` split and its 150-day
  boundary, ``last_modified`` in the files matching the API,
  ``historical`` being rewritten the night after one of its records changes,
  and the API accepting a ``continuous`` query with no ``time``.
- Each file and each catalog page counts as one request against the API
  key's hourly count. The OGC API, the catalog, and the files share one
  count, with different ceilings: 1,000, 4,000, and 10,000 requests an hour
  on 2026-11-23. The last change requests run after every download, so a pull of
  about 1,000 files under one key leaves them no OGC requests for the rest of
  the hour. WDFN recommends a separate key for the files, so the package
  gains a second credential, ``stac_api_key`` (``STAC_USGS_PAT``, the
  variable R ``dataRetrieval`` reads). The ``credentials`` leaf sends it in
  place of ``api_key`` on requests under ``/stac-files/`` and ``/stac/``, and
  falls back to ``api_key`` when it is unset. Catalog searches use the STAC
  key, as WDFN suggested, so the only request this path sends under
  ``api_key`` is the change query. The cost: once the STAC key has made 4,000
  requests in an hour, the catalog's ceiling, the next query's search is
  rejected, before any download. Like ``api_key``, it is package-wide and no
  adapter setting (ADR 0010).
- ``get_ratings``, ``bulk.get_urls``, and the files route share one catalog
  search, ``waterdata.catalog.search``, which alone enforces the edge's URL
  limit. It is a module of ``waterdata`` beside ``bulk``, because
  ``get_ratings`` searches the catalog too.

Alternatives considered:

- **The bulk getters alone, without the setting.** A caller would have to
  judge each query's size to use the faster path only where it is faster. The
  setting makes that choice per query, and can be set once for a script.
- **The router on by default,** as first drafted. Every large query would be
  faster with no change to a script, but it could return deleted records with no
  signal to the caller, and it removed the record id from existing results. It can
  be reconsidered once USGS reports deletions.
- **The setting alone, with an** ``"always"`` **mode** that read the files for
  every query and raised ``ValueError`` for one they could not answer, as
  first implemented. Its getters' signatures listed every API argument, most
  of which it rejected, and it put a mode into the configuration file that
  turns a working call into a failure.
- **Getters named** ``get_bulk_daily`` **and** ``get_bulk_continuous`` **in**
  ``waterdata``. A package lets the bulk getters keep the API getters' names,
  and gives them and ``get_urls`` one namespace.
- **A keyword on both getters** (``bulk: bool | "auto"``), as first
  drafted. It puts a choice most callers should leave to the router into
  both signatures, and it makes a script opt in call by call instead of
  once in the configuration file.
  It would also be a third way to make one choice: a caller who wants the files
  for a call already has the bulk getter. The argument for it is that the setting
  changes the result (no record id, possibly a deleted record), so a
  configuration file can change a script's output with nothing in the script to
  show it. ``api_version`` does that too, and ``md.url`` shows which path answered.
- **A setting named** ``bulk``, ``"off"`` **or** ``"auto"``, as first drafted.
  ``"off"`` read as turning off ``waterdata.bulk``, which no setting affects, and
  TOML rejects a ``bulk`` key beside the ``[waterdata.bulk]`` profile that the
  configuration guide used as its example from v1.3.0. With two modes, a boolean
  is enough.
- **A ``source=`` keyword.** *Source* is a core term (ADR 0013), naming where
  a setting's value came from, and its one name applies to identifiers too.
- **An Iceberg or DuckLake catalog over the files, built outside USGS.** The
  files are rewritten in place each night, so a catalog's per-file statistics
  go stale. In a test, a filtered Iceberg scan of a rewritten file returned
  no rows instead of 300. Such a catalog is correct only if the job that
  writes the files commits it.
- **Trimming file rows to each series' ``begin`` from
  ``get_time_series_metadata``.** The metadata lagged the API by a day too,
  and it cannot express a Provisional span that drops out in the middle of a
  series.

Follow-up work, not part of this decision:

- Ask WDFN for a way to detect deletions, such as a list of deleted records or
  a row count per time series, and whether a deletion causes the
  ``historical`` file to be written again.
- Ask WDFN to confirm the retention rules (which records expire, when, and
  whether the files and the API cut over at the same moment). With those
  rules, a short full query around each window edge would remove the extra
  rows.
- Ask WDFN to confirm the URL layout and the file-generation behavior as a
  stable contract.

Compliance
----------

- ``tests/waterdata_bulk_test.py`` (offline) calls the bulk getters and pins
  the merge rule (the API wins), the classification of filters, the
  change query and its division into requests, the whole-query request
  for locations without a file, the cutoff from the ``current`` file and the time it was written, the
  request for a gap between the two files, a ``time`` over the API's limit
  left out of the change query, the daily change query without ``time`` and
  the rows outside it dropped, the ``historical`` skip, column types when no
  record changed, chunked catalog searches, a file the catalog does not list or
  lists elsewhere, the 404-only
  fallback, resume returning the whole result, every rejection, the
  ``ImportError`` without pyarrow, and each getter's signature against the
  arguments the files route accepts.
- ``tests/waterdata_routing_test.py`` (offline) pins the routing rule's
  eligibility and size decisions, the record id with and without
  ``auto_routing``, including after a resume, and the pyarrow fallback and its warning.
- The ``waterdata-bulk`` contract in ``.importlinter`` keeps
  ``waterdata.bulk`` from importing the router or the API getters.
- ``test_live_bulk_matches_the_api`` (``live`` marker, scheduled run) compares
  each bulk getter with its API getter under the default setting. It checks rows,
  values, columns, and types, less the id column. A failure there means one
  of the undocumented behaviors above has changed.
- ``test_live_file_layout_is_unchanged`` (``live``) reads the footers of
  three files with range requests and checks the layout a range-request
  reader would rely on: rows sorted by ``time`` in row groups of 50,000, and
  UTC ``last_modified``. Nothing in the current read path depends on it.
- ``tests/configuration_test.py`` pins the setting: ``False`` when unset,
  read from code and the ``[waterdata]`` table, validated, and rejected from
  the environment. It also pins
  ``stac_api_key``: sent only under ``/stac-files/`` and ``/stac/``, never to
  another host, and ``api_key`` when unset.

Notes
-----

- #479 implements the bulk getters, ``waterdata.bulk.get_urls``, the shared
  catalog search, and ``stac_api_key``. #476 adds the ``auto_routing`` setting and
  its router.
