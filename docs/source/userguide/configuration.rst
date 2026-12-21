.. _configuration:

=============
Configuration
=============

``dataretrieval`` retrieves from several services, and most of what you would
want to adjust (a concurrency cap, a retry budget, where requests go) applies
to only *one* of them. So a **configuration profile** is a named set of
settings for one adapter, written in code or stored in your configuration file,
and a ``configure`` block puts one profile per adapter into effect for the
calls inside it. The Water Data API key is the one exception: it authenticates
to a gateway that two adapters share, so it stays package-wide.

.. contents::
   :local:
   :depth: 1


.. _configuration-one-block:

One block, several services
---------------------------

This example shows the main use of a ``configure`` block. Suppose the file
contains what you would write once and keep (the key, a retry budget, and Water
Data's usual concurrency) plus two named profiles for the settings you only
sometimes want:

.. code-block:: toml

   api_key = "your_api_key_here"   # package-wide: every adapter that reads it
   retries = 6

   [waterdata]
   concurrency = 16                # waterdata's default profile: always active

   [waterdata.large]               # a named profile: only when selected
   concurrency = "unbounded"
   parallel_chunks = 8

   [ngwmn.gentle]
   concurrency = 2

Then one block configures three services, taking two of them from the file by
name and building the third in code:

.. code-block:: python

   import dataretrieval
   from dataretrieval import ngwmn, waterdata, wqp
   from dataretrieval.ngwmn import NgwmnConfiguration
   from dataretrieval.waterdata import WaterdataConfiguration
   from dataretrieval.wqp import WqpConfiguration

   with dataretrieval.configure(
       WaterdataConfiguration.load("large"),      # from the file, by name
       NgwmnConfiguration.load("gentle"),         # from the file, by name
       WqpConfiguration(retries=2),               # built here
   ):
       flow, _ = waterdata.get_daily(monitoring_location_id=sites, time="P30D")
       levels, _ = ngwmn.get_water_level(monitoring_location_id=wells)
       samples, _ = wqp.get_results(siteid=sites)

Inside the block Water Data runs unbounded and requests eight chunks from the
planner, NGWMN runs two requests at a time, and WQP retries twice. Everything a
configuration does *not* name still comes from the lower-precedence sources,
per setting: Water Data and NGWMN both retry six times and both send the
``api_key``, written once at the top of the file, because a configuration
contributes what it names and inherits the rest. Only WQP named ``retries``, so
only WQP differs from the file's six.

Outside the block nothing has changed, and putting those two profiles in the
file changed nothing on its own. A named profile has no effect until a caller
selects it, so one is safe to add to a file that other people's jobs also read.

Two rules keep a block like that unambiguous. A configuration records which
adapter it targets (a property of its class), so you never restate it,
and ``Configuration`` targets none of them, which makes it
package-wide. And there is at most one configuration per adapter: naming two
raises, because there would be no defined order between them. Combine them
into one.


Settings
--------

.. list-table::
   :header-rows: 1
   :widths: 18 12 26 44

   * - Setting
     - Default
     - Environment variable
     - What it does
   * - ``api_key``
     - none
     - ``API_USGS_PAT``
     - Water Data API key. Raises your hourly request quota substantially;
       `register for one <https://api.waterdata.usgs.gov/signup/>`_.
   * - ``stac_api_key``
     - none
     - ``STAC_USGS_PAT``
     - The STAC key: a second Water Data API key, sent only with requests for
       the published files and their catalog. R ``dataRetrieval`` reads the
       same ``STAC_USGS_PAT`` variable. See :ref:`configuration-bulk`.
   * - ``concurrency``
     - ``32``
     - ``API_USGS_CONCURRENT``
     - Maximum number of chunks in flight for a chunked query. A positive
       integer, ``1`` to run them one at a time, or ``"unbounded"`` to remove
       the cap. Limits how many requests run concurrently and leaves the
       number of requests unchanged.
   * - ``retries``
     - ``4``
     - ``API_USGS_RETRIES``
     - Retries after a transient failure (429, 5xx, timeout). ``0`` disables.
   * - ``progress``
     - auto
     - ``API_USGS_PROGRESS``
     - Whether to draw the status line. Auto means on for a terminal or
       Jupyter kernel, off for redirected output and CI.
   * - ``parallel_chunks``
     - ``1``
     - *(none; see below)*
     - Default fan-out for multi-value queries. ``1`` means split only as far
       as the URL byte limit forces.
   * - ``stall_timeout``
     - ``60``
     - ``API_USGS_STALL_TIMEOUT``
     - Seconds a call may go without receiving *any* data before retrying
       stops and the call raises the failure. Bounds the wall-clock cost of a
       dead connection, which ``retries`` alone does not, because it counts
       attempts. Progress resets the timer; ``0`` disables the bound.
   * - ``base_url``
     - the service's own
     - *(none; code only)*
     - Where to send one service's requests. Per adapter, and settable only in
       a ``configure`` block: a file that redirected the library to
       another host would be a supply-chain hazard. See
       :ref:`configuration-redirect`.
   * - ``api_version``
     - the version the release targets
     - *(none; code or file)*
     - Which version of one service's API to request, as the segment of its
       path (``"v1"``). Per adapter; Water Data reads it for its OGC
       collections. See :ref:`configuration-api-version`.
   * - ``auto_routing``
     - ``False``
     - *(none; code or file)*
     - Whether Water Data's ``get_daily`` and ``get_continuous`` may read a
       large query's history from the nightly Parquet files. See
       :ref:`configuration-bulk`.


Where settings come from
------------------------

Highest precedence first:

1. A configuration passed to an active ``dataretrieval.configure(...)`` block.
2. A named profile you selected in that block, such as
   ``WaterdataConfiguration.load("large")``.
3. The environment variable for that setting.
4. The adapter's default profile in the configuration file: the
   ``[<adapter>]`` table.
5. The package-wide keys at the top of the configuration file
   (``~/.dataretrieval/config.toml``, or the path in ``DATARETRIEVAL_CONFIG``).
6. The adapter's own built-in default, where it has one. NWDC defaults to
   a ``concurrency`` of 4, because that is as far as the service is
   stress-tested. It is a default, not a cap, and anything you set above
   outranks it.
7. The package built-in default, which for ``concurrency`` is 32.

The top two levels both name a single adapter, and naming two configurations
for one adapter raises, so they cannot disagree inside one block. Between
nested blocks the innermost takes precedence, as it does for everything else.

Precedence applies **per setting**. An environment that sets only
``API_USGS_PAT`` leaves a file-provided ``concurrency`` in effect. Sources are
merged, not replaced.

A variable that is *set but empty* (``export API_USGS_PAT=``, or a CI secret
that resolves to nothing) does not count as configured, so an empty variable
your tooling happened to create cannot discard the key in your config
file. The one exception is ``API_USGS_PROGRESS``, where blank has always meant
"off" and so counts as a set value.

.. note::

   The environment ranks above the file, matching common deployment tools and
   preserving the existing ``API_USGS_*`` variables as authoritative runtime
   overrides. The reasoning is in :doc:`ADR 0009
   </architecture/decisions/0009-layered-configuration>`.

   The only exception puts level 2, a profile you name in code, above level 3.
   Naming one is a more deliberate act than a variable inherited from whatever
   started your process, and having that variable override it would look like
   a bug.
   The inversion covers what the profile names and nothing else: every setting
   you did *not* name still follows the environment-above-file rule, in the
   same block. See :doc:`ADR 0011
   </architecture/decisions/0011-configuration-profiles>`.


An environment variable
-----------------------

Still supported, and the simplest option for a single key on one
machine:

.. code-block:: bash

   export API_USGS_PAT="your_api_key_here"

This is also the mechanism the `R dataRetrieval package
<https://github.com/DOI-USGS/dataRetrieval>`_ uses, under the same variable
name, so one export serves both.


A configuration file
--------------------

Better when you would rather not have a credential in your shell environment,
where every process you start inherits it. Create
``~/.dataretrieval/config.toml``:

.. code-block:: toml

   api_key = "your_api_key_here"

Restrict it so other users on the machine cannot read it. ``dataretrieval``
warns once if a file containing a key is group- or world-readable:

.. code-block:: bash

   chmod 600 ~/.dataretrieval/config.toml

Any setting can go in the file:

.. code-block:: toml

   api_key = "your_api_key_here"
   concurrency = 16
   retries = 8

Set ``DATARETRIEVAL_CONFIG`` to a different path to override the location,
which is useful for a container or a job scheduler that mounts secrets
elsewhere.


Per-adapter settings
~~~~~~~~~~~~~~~~~~~~

To tune one service and leave the rest unchanged, name the adapter, using the
name you import:

.. code-block:: toml

   concurrency = 16          # every adapter

   [ngwmn]
   concurrency = 4           # NGWMN only

   [wqp]
   retries = 2

.. code-block:: python

   from dataretrieval.ngwmn import NgwmnConfiguration
   from dataretrieval.wqp import WqpConfiguration

   with dataretrieval.configure(
       NgwmnConfiguration(concurrency=4), WqpConfiguration(retries=2)
   ):
       ...

An adapter table *overrides* the top-level one per setting, so ``[ngwmn]``
above still inherits ``retries`` and the ``api_key``. Precedence is unchanged
otherwise: an adapter-scoped value outranks a package-wide one only within the
same source, so ``API_USGS_CONCURRENT`` exported for one run still outranks a
``[ngwmn] concurrency`` in the file.

Between ``configure`` blocks that ordering applies per block: an adapter
configuration outranks a package-wide value set by the *same* block, while
anything set by a block nested inside it overrides both. So a
``configure(Configuration(concurrency=1))`` can still throttle a call an
enclosing block had scoped to one adapter, and the innermost block takes
precedence.

Each adapter accepts only the settings it reads, and they are the fields of its
configuration class. ``concurrency`` and ``parallel_chunks`` are meaningless to
an adapter that issues a single request, so ``StreamstatsConfiguration`` has no
such field and ``[streamstats] parallel_chunks = 8`` is an error rather than a
line that does nothing:

====================================  ======================================  ========================================
Adapter                               Configuration                           Accepts
====================================  ======================================  ========================================
``waterdata``                         ``waterdata.WaterdataConfiguration``    ``concurrency``, ``parallel_chunks``,
                                                                              ``retries``, ``stall_timeout``,
                                                                              ``base_url``, ``api_version``
``ngwmn``                             ``ngwmn.NgwmnConfiguration``            the same, without ``api_version``
``nwdc``                              ``nwdc.NwdcConfiguration``              ``concurrency``, ``retries``,
                                                                              ``stall_timeout``, ``base_url``
``wqp``, ``nldi``, ``streamstats``    ``wqp.WqpConfiguration`` and so on      ``retries``, ``stall_timeout``,
                                                                              ``base_url``
====================================  ======================================  ========================================

Each class is defined in the module whose code reads those settings, so a
setting's definition is next to its use.

``api_key`` is package-wide. It authenticates to the *gateway*
for a host, and the same host serves Water Data and NGWMN
(one key, one hourly quota shared between them), so a per-adapter key would
imply a distinction the service does not make. ``progress`` is likewise
package-wide: there is one progress line per call.


Named profiles
~~~~~~~~~~~~~~

An adapter can have more than one profile at a time. The ``[<adapter>]`` table
is that adapter's **default profile**, always in effect as above, while a
``[<adapter>.<name>]`` table is a **named profile**, unused until you select it:

.. code-block:: toml

   [waterdata]
   concurrency = 16          # the default profile: always in effect

   [waterdata.large]
   concurrency = "unbounded" # only when selected
   parallel_chunks = 8

So one file can contain a profile for large queries beside a low-rate daytime one,
and define as many profiles as an adapter needs.

A named profile contains only the settings that differ: everything it does not
name still comes from the adapter's default profile, the package-wide keys, and
the levels below, per setting.

``load`` reads the table and returns a configuration object, so a name the
file does not define raises immediately, listing the names it does define.
A profile you just typed is more likely a typo than a request to fall through
to settings you did not ask for. What comes back has no effect until you pass it to
``configure``; that is what puts a selected profile above the environment,
since selecting one is something your code did.

A profile contains only settings, so ``[waterdata.large.ngwmn]`` is not a
Water Data profile containing NGWMN detail, and selecting it raises. Two
adapters means two profiles, selected in the same block, as in
:ref:`the example above <configuration-one-block>`.


A ``configure`` block
---------------------

The highest-precedence source, and the one to use when a setting must apply to
*this* call and no other:

.. code-block:: python

   import dataretrieval
   from dataretrieval import Configuration, waterdata

   with dataretrieval.configure(Configuration(api_key=secrets["usgs"])):
       df, md = waterdata.get_daily(
           monitoring_location_id="USGS-05114000",
           parameter_code="00060",
           time="P7D",
       )

``configure`` takes configuration objects positionally, and nothing else. The
adapter a configuration targets is a property of its class, so you never
restate it, and ``Configuration`` targets none of them in particular, which
makes it package-wide.

.. note::

   Settings are not keywords on ``configure``. ``configure(api_key=...)`` and
   the per-adapter mappings ``configure(ngwmn={"concurrency": 4})`` were an
   earlier form that ``configure`` no longer accepts; write
   ``Configuration(api_key=...)`` and ``NgwmnConfiguration(concurrency=4)``
   instead. Passing anything that is not a configuration raises and names
   the replacement, so an old script fails with a message that states what
   to write.

Because ``configure`` stores the value in a :class:`~contextvars.ContextVar`,
the value applies to the current thread and to asyncio tasks started inside
the block, and cannot leak into another thread or task. That makes it usable
from a web service or a notebook working with more than one account:

.. code-block:: python

   # each thread keeps its own key; no os.environ mutation, no race
   def fetch_for(user):
       with dataretrieval.configure(Configuration(api_key=vault.read(user.key_path))):
           return waterdata.get_daily(monitoring_location_id=user.sites)

Blocks nest and merge per setting, so an inner block that tunes one thing
keeps the rest:

.. code-block:: python

   with dataretrieval.configure(Configuration(api_key=key, concurrency=8)):
       ...
       # api_key still applies
       with dataretrieval.configure(Configuration(concurrency=1)):
           ...

A configuration validates its values when it is *constructed*, so a typo
raises on the line you wrote it on.

Omitted settings inherit from an outer block or a lower-precedence source.
Passing ``None`` explicitly suppresses those sources and restores built-in
behavior for that block. ``Configuration(api_key=None)``, for example, makes an
anonymous call even if ``API_USGS_PAT`` is set.

.. tip::

   Prefer reading the key from a secret store, environment, or config file
   over writing a literal into a script, where it is likely to be committed
   or pasted into a shared notebook.


Checking what is in effect
--------------------------

``show_configuration()`` reports each setting's effective value and where it came
from. It never prints the key itself. The report below is what a file
containing a key, a package-wide ``concurrency``, an ``[ngwmn]`` table and a
``[waterdata.large]`` profile produces, with ``API_USGS_RETRIES`` exported and
the ``large`` profile selected for the block:

.. code-block:: python

   >>> with dataretrieval.configure(WaterdataConfiguration.load("large")):
   ...     dataretrieval.show_configuration()
   config file  /home/u/.dataretrieval/config.toml (found)
   api_key          <set>      /home/u/.dataretrieval/config.toml
   stac_api_key     <not set>  built-in default
   concurrency      16         /home/u/.dataretrieval/config.toml
   retries          8          $API_USGS_RETRIES
   progress         auto       built-in default
   parallel_chunks  1          built-in default
   stall_timeout    60s        built-in default

   A built-in default is package-wide. An adapter may use its own default for
   its own calls; a value from any source above overrides both.

   adapter overrides
     waterdata  parallel_chunks  8  configure() block [waterdata.large]
     ngwmn      concurrency      4  /home/u/.dataretrieval/config.toml [ngwmn]

   profiles in the file: [waterdata.large]
     A profile applies only where a row above names it; select one in
     code with <Adapter>Configuration.load("<name>").

   not reported: nldi (not imported, so the settings each accepts are unknown here)

Each line names the exact origin, including which table inside the file, which
is usually enough to find why a call is still using an old key. A value that
came from a profile names the profile (``configure() block
[waterdata.large]``), so a report taken from inside a
``with`` block says which selection produced it. Only settings
overridden for an adapter get a row in the second section; the adapter
inherits everything else from the rows above it.

The profile section lists what the *file* defines, whether or not this run
selected any of it. A named profile does nothing until a caller selects it, so
seeing ``[waterdata.large]`` there while no row above mentions it explains
why adding a profile changed nothing.

The last line results from validating an adapter's settings lazily:
``dataretrieval`` cannot say what ``nldi`` accepts until something imports it,
so it reports that. It names the service because an omitted service would
imply that nothing is configured for it, which is a different claim.

It never raises. It reports a malformed file or a value that fails its grammar
in place (on the ``config file`` line for a whole-file problem, or in that
setting's own row), because the report is most useful when the
configuration is broken.


Why ``parallel_chunks`` has no environment variable
---------------------------------------------------

Every other setting can be set from the environment. ``parallel_chunks``
cannot, on purpose.

Raising it splits a query into more chunks, and *each chunk uses rate-limit
quota*. Whether that is worthwhile depends on the size of the
query, which the library cannot know in advance. The setting therefore has no
environment variable, because an exported variable would apply to every
subprocess.

Set it per call, which is almost always what you want:

.. code-block:: python

   with waterdata.parallel_chunks(8):
       df, md = waterdata.get_daily(monitoring_location_id=many_sites)

or as a baseline in the config file, where ``show_configuration()`` reports
it. Put it in a ``[<adapter>.<name>]`` table rather than
at the top level: a named profile applies only to runs that select it, while a
top-level value applies to every query in every process that reads the file.
``dataretrieval`` warns if it finds one at the top level.

The value limits optional refinement only. URL-byte safety can require more
chunks than the configured value, and an input with nothing to split
stays a single request.

``parallel_chunks(n)`` is shorthand for
``configure(Configuration(parallel_chunks=n))``: one scoping mechanism, so the
innermost block takes precedence whichever form set it, and
``show_configuration()`` always reports the value the chunker will use.


.. _configuration-redirect:

Redirecting an adapter to another host
--------------------------------------

``base_url`` sends one adapter's requests somewhere else (a staging instance,
a mirror, or a recording proxy) for the duration of a block:

.. code-block:: python

   import dataretrieval
   from dataretrieval import waterdata
   from dataretrieval.waterdata import WaterdataConfiguration

   with dataretrieval.configure(
       WaterdataConfiguration(base_url="https://staging.example/waterdata")
   ):
       df, md = waterdata.get_daily(monitoring_location_id="USGS-05114000")

It names one adapter, so nothing else changes: the same host serves NGWMN
and Water Data, and a ``WaterdataConfiguration`` does not affect NGWMN. The
value replaces that adapter's own base, and the package appends its
usual paths to it. For Water Data that is the root shared by all four of its
APIs, so one value redirects the OGC collections, the Samples database, the
statistics service and the STAC catalog together.

**Code only.** The configuration file and the environment both reject it. A
``base_url`` key anywhere in the file, and an exported ``API_USGS_BASE_URL``,
each raise a ``ConfigurationError`` saying the setting *may only be set in
code, in a configure() block* and naming the configuration to pass it on
instead.

A file or a shell export that redirected a data-retrieval library to
another host would be a supply-chain hazard: nothing at the call site would
show it, and a script that reads correctly would be sending requests to
someone else's service. A ``with`` block keeps the redirect where a reader of
the script sees it. The rejection is an error because an ignored variable would
leave you believing you had redirected something.

**The package does not send the API key to the new host.** The key is scoped to
the only host that accepts it (:ref:`below <configuration-secret-store>`), so a
redirected call goes out without it. The host you redirected to is not the host
you gave a credential to. If the mirror needs its own credential, it needs its
own mechanism.


.. _configuration-api-version:

Pinning the Water Data API version
----------------------------------

The Water Data OGC getters request v1 of the Water Data APIs and shape
responses for it. ``api_version`` sends an adapter's requests to another
version, either within a ``configure`` block or, from the file, for every
script that reads it:

.. code-block:: python

   with dataretrieval.configure(WaterdataConfiguration(api_version="v0")):
       df, md = waterdata.get_time_series_metadata(
           monitoring_location_id="USGS-05114000"
       )

.. code-block:: toml

   [waterdata]
   api_version = "v0"

The value is the version segment of the service's path, ``"v1"`` or ``"v0"``,
and it replaces only that segment. The Samples database, the statistics service
and the STAC catalog are versioned separately and have no v1, so a pin leaves
them unchanged. v0 stays online until June 2027, after which the service
redirects every v0 request to v1.

Under a pinned version, getters return that version's columns as the service
sends them.
v0 of ``time-series-metadata`` still has ``begin_utc``, ``end_utc``,
``state_name`` and ``hydrologic_unit_code``, which v1 removed, and v0 of
``field-measurements`` returns ``time`` as a datetime, where v1 returns a date
(parsed to a tz-naive midnight timestamp).
When a call to ``get_time_series_metadata`` names one of those four filters,
the getter sends that one call to v0 and emits a ``DeprecationWarning``.
It does not change your configuration,
so every other getter still uses the version you set.

Unlike ``base_url``, ``api_version`` may be set in the file,
because a version cannot send a request to another host.
It has no environment variable.


.. _configuration-bulk:

Reading Water Data history from the nightly files
-------------------------------------------------

USGS also publishes the ``daily`` and ``continuous`` collections as Parquet
files, one set per monitoring location, written by a nightly job.
:func:`~dataretrieval.waterdata.bulk.get_daily` and
:func:`~dataretrieval.waterdata.bulk.get_continuous` read a query's history
from those files, and only the records changed since from the API. They return
one frame with the columns and types of ``waterdata.get_daily`` and
``waterdata.get_continuous``, except the record id:

.. code-block:: python

   from dataretrieval.waterdata import bulk

   # The whole period of record: omit ``time``.
   df, md = bulk.get_continuous("USGS-0208458892")

   # Or a bounded time interval.
   df, md = bulk.get_daily(sites, parameter_code="00060", time="1990-01-01/..")

The files contain no ``daily_id`` / ``continuous_id``, and
``(time_series_id, time)`` identifies a record. A record deleted from the API
since its file was written is still returned until that file is next written.
For ``daily`` and recent ``continuous`` values that is usually the next night,
though USGS says it can take up to a week. The file of ``continuous`` values
older than about 150 days may not be written again for weeks. Reading
the files needs ``pyarrow`` (``pip install "dataretrieval[pyarrow]"``).
:func:`~dataretrieval.waterdata.bulk.get_urls` lists the files, for a Parquet
reader of your own.

``waterdata.get_daily`` and ``waterdata.get_continuous`` page the API by
default. With the ``auto_routing`` setting, they answer a large query from
the files the same way, with the same limit on deleted records. A smaller
query, and any query the bulk getters cannot take, still pages the API, and so
does a ``get_continuous`` query without ``time``, for the most recent year. The
choice is made per query, without a request:

.. code-block:: python

   with dataretrieval.configure(WaterdataConfiguration(auto_routing=True)):
       df, md = waterdata.get_daily(
           monitoring_location_id=sites, parameter_code="00060"
       )

.. code-block:: toml

   [waterdata]
   auto_routing = true

With ``auto_routing``, the result has no ``daily_id`` / ``continuous_id`` column,
whether the files or the API answered the query, unless ``properties`` names
it. Without ``pyarrow``, a query the setting sends to the
files pages the API and warns. Like ``api_version``, ``auto_routing`` has no
environment variable. The setting does not apply to the
:mod:`dataretrieval.waterdata.bulk` getters, which read the files for every
query.

The service counts requests per key, with a different hourly rate limit for
each endpoint: 1,000 for the API and 10,000 for the files in November 2026.
A query that downloads more than about 1,000 files under one key therefore
leaves the API no requests for the rest of the hour, and the call fails on its
last step, the query for changed records. For a query that large, USGS
recommends a second key, the STAC key. Register for one and set it as ``stac_api_key``;
it is sent with every file download and catalog search (``/stac-files/``
and ``/stac/``), and ``api_key`` with everything else:

.. code-block:: bash

   export STAC_USGS_PAT="your_second_key_here"

.. code-block:: toml

   stac_api_key = "your_second_key_here"

Without it, both use ``api_key``. R ``dataRetrieval`` reads the same
``STAC_USGS_PAT`` variable, so one export serves both.


.. _configuration-secret-store:

Keeping a key out of your environment entirely
----------------------------------------------

If a secret manager stores your credentials, nothing needs to modify
``os.environ``:

.. code-block:: python

   import dataretrieval
   import boto3
   from dataretrieval import Configuration, waterdata

   secrets = boto3.client("secretsmanager")
   key = secrets.get_secret_value(SecretId="usgs-pat")["SecretString"]

   with dataretrieval.configure(Configuration(api_key=key)):
       df, md = waterdata.get_continuous(monitoring_location_id="USGS-05114000")

Wherever the key comes from, the package sends it only to
``api.waterdata.usgs.gov`` and strips it from any cross-host redirect, so it
cannot leak to another host.


Behind a TLS-intercepting proxy
-------------------------------

On a corporate network that re-signs HTTPS traffic, requests fail with a
certificate-verification error. Set the standard OpenSSL variables to your
organization's CA bundle:

.. code-block:: bash

   export SSL_CERT_FILE=/path/to/corporate-ca.pem
   # or, for a directory of hashed certificates:
   export SSL_CERT_DIR=/etc/ssl/certs

``httpx2`` reads these natively, so they apply to **every** getter in the
package, including the OGC collection getters (``get_daily``,
``get_continuous``, and the rest), which have no ``ssl_check`` parameter.

Prefer this to ``ssl_check=False``. That argument exists on some of the older
getters and switches certificate verification *off*, so it accepts any
certificate a network path presents, and the OGC getters do not have it. A CA
bundle keeps verification on and works with every getter.

.. note::

   ``dataretrieval`` does not read ``SSL_CERT_FILE`` (OpenSSL does), so it
   does not appear in :func:`~dataretrieval.show_configuration`.
