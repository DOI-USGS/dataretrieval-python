# Context

The shared vocabulary for `dataretrieval`: its *ubiquitous language*, in the
Domain-Driven Design sense. This glossary defines what words mean so that
code, docstrings, ADRs, and conversation use them the same way.
Architectural decisions are recorded in `docs/source/architecture/decisions/`.

Two kinds of term are defined here, and they impose different obligations
(ADR 0013). A third kind, standard terms, is described after them.

**Core terms** belong to this package. It invented them and no service defines
them: *chunk*, *page*, *fan-out*, *source*, *dialect*, *leaf*. Each has one
name everywhere it appears: prose, identifiers, tests. Where a core term
conflicts with a name in the code the term is authoritative and the name is
legacy, listed at the end. A second name for the same thing is a defect.

**Domain terms** belong to the services, which name the same thing differently
and will not be reconciled. Each service is a *bounded context* in the
Domain-Driven Design sense, and its adapter keeps that context's vocabulary. For these the glossary fixes one word for *prose*,
so that documents about the package read consistently. It does not fix the
names used in requests or an adapter's public surface: each adapter uses its
service's parameter names. Such an entry lists the per-service
names itself; those are not legacy names.

A word with a package-wide meaning has an entry here, and one entry may
name another; no entry may rely on a word this document leaves undefined.
Naming a word only to say what an ADR calls it is a cross-reference, which this
rule permits.

**Standard terms** belong to computer science, software architecture, or
concurrent computing, and keep the meaning those fields give them (sources:
Wikipedia's *Glossary of computer science* and *Software architecture*, the
Harvard FAS Informatics *Computing glossary*, and the iSAQB *Glossary of
Software Architecture Terminology*). An entry records one where prose
had used a paraphrase in its place. Prose uses the standard term; an identifier
that predates the entry is listed under *Known legacy names*.

## Retrieval

**Getter**: A public function that retrieves data and returns
`(DataFrame, metadata)`. The package's unit of public API. `waterdata.get_daily`
and `wqp.get_results` are getters; the helpers they call are not.

**Query**: One logical request a caller makes by calling a getter. A query may
reach the service as several requests; it is still one query.

**Chunk**: One of the requests a query was split into. Following Dask, where
chunks describe how an array is split into sub-arrays, a chunk is a piece of the
whole, named for *being a piece*.

A query needing no split has exactly one chunk.

**Chunking**: How a query is split into chunks. A query may be chunked because
the service forces it (a URL over the byte limit, or an API accepting one
location per request) or because the caller asked for it. Both produce chunks;
the reason is not part of the term.

**Plan**: An enumeration of a query's chunks: how many there are, and what each
one is. A plan describes how a query divides; it does not execute. Computing a plan
is protocol-specific (a byte budget, a per-location rule) while executing one
is not, which is why the two are kept in separate modules.

**Axis** — One argument a plan divides. A list axis is a multi-value argument,
divided between its values. The filter axis is a CQL-text filter, divided
between its top-level `OR` clauses. A range axis is one closed range, such as a
time interval, divided into pieces; dividing it does not shorten a request, so
the plan divides it only to fan out.

*Core term.* The planner divides axes without knowing what they measure. What a
range measures and where it may be cut belong to the range axis the engine
builds from the dialect, so the planner names no dimension; `.importlinter` and
a fitness function check that it imports no date handling.

**Fan-out** — Executing a query's chunks concurrently. Chunking is how the work
divides; fan-out is how it is distributed. The two are independent, and only
chunking depends on the service's protocol.

**Page**: One response in a cursor-followed sequence from a single chunk. A
page is *not* a chunk: chunks divide a query, pages divide a chunk's response.
A chunk of a large query commonly spans many pages.

**Pagination**: Requesting a chunk's pages in order by following each
response's next-page cursor until a response has none. *Standard term.* Prose
says *pagination* or *pagination loop*, not "page walk".

**Concurrency**: How many chunks are in flight at the same time, capped by the
`concurrency` setting. *Standard term.* Prose says *concurrently*, not "at
once" or "simultaneously". Distinct from `parallel_chunks`, which sets how
many chunks a query is split into, not how many run at a time. Chunks run
concurrently on one event loop, not in parallel on several processors, so
prose says *concurrently* even where the setting's name says `parallel`.

**Semaphore**: The `asyncio.Semaphore` that enforces the concurrency cap. A
chunk acquires it for each attempt and releases it while it waits to retry.
*Standard term.* Prose says *semaphore*, not "gate".

**Sync-over-async**: Calling the async internals from a synchronous getter by
running them to completion in a worker thread (an `anyio` blocking portal).
*Standard term.* Prose says *sync-over-async*, not "sync bridge".

## Failure and resumption

**Transient failure**: A failure that might not recur on a later attempt: a
rate limit, a service error, a timeout. Distinguished from a **permanent
failure**, which would fail identically every time: an unresolvable hostname,
an unsupported scheme, a malformed request. Only transient failures are
retried, and only transient failures produce a resumable interruption. Both
answers follow from one classification of each failure, and must be
consistent.

**Stall timeout**: How long a call may receive nothing at all before retrying
stops, measured from when data last arrived rather than from the call's start.
ADR 0006 sets the policy and calls it the *no-progress budget*. The standard
term for the same concept is *idle timeout*; the package keeps *stall timeout*
because it names the public `stall_timeout` setting and `API_USGS_STALL_TIMEOUT`.

**Interruption**: A transient failure that stopped a fan-out partway, raised
with the completed chunks preserved. The caller may wait for the condition to
clear and resume.

**Resume**: Continuing an interrupted query by re-issuing only the chunks that
did not complete. Completed chunks are never re-fetched. A chunk that failed
partway through its pages is not complete, so resuming fetches all of its pages
again.

## Services

Each is an external system this package retrieves from. They are separate
services with separate conventions.

**Water Data**: The modern USGS API at `api.waterdata.usgs.gov`, covering
monitoring locations, time series, field measurements, samples, ratings, and
statistics. The package's primary target.

**NGWMN**: The National Ground-Water Monitoring Network, a distinct OGC API
covering sites, water levels, lithology, well construction, and providers.

**NWDC**: The National Water Availability Assessment Data Companion. Serves
ten modeled national-scale datasets, of which the water-use models are five;
the rest are hydrologic, atmospheric-forcing, and assessment outputs. The
package accesses it through the `nwdc` adapter, named for the service like every
other adapter. Legacy: that module was `wateruse`, which named one subset of
what the service offers.

**WQP**: The Water Quality Portal, a multi-agency water-quality clearinghouse.

**NLDI**: The Network Linked Data Index, which navigates the hydrologic network
from an origin to connected features, flowlines, or basins.

**NWIS**: The legacy USGS waterservices interface. Retired: the
`dataretrieval.nwis` adapter has been removed (ADR 0005), so
`import dataretrieval.nwis` raises `ImportError` naming the replacements
and the last release that includes it (1.4.0). The term is kept
because "NWIS" remains in use as a data-provider name and data value in other services
(WQP `providers=NWIS`, the USGS NWIS time-zone code list) and in this history.

**StreamStats**: Basin characteristics and delineation for a point on a stream.

## Data

**Collection**: One named set of records a service offers, such as `daily`,
`monitoring-locations`, or `time-series-metadata`. The unit a getter targets.

A collection is not a service. Water Data is a service; `daily` is one of its
collections. The distinction matters because the OGC code is shared: the
same code path retrieves a Water Data collection and an NGWMN one, and only the
service differs.

*Domain term.* Water Data and NGWMN say `collection`; WQP names its collections
as profiles (`Result`, `Station`, `Activity`). Those parameters are frozen
public surface and keep their names. Prose says *collection*, including prose
about the adapters that name it otherwise.

**Collection family**: A group of collections sharing a shape and therefore a
getter signature. Their getters deliberately resemble one another; the
resemblance is the public contract, not duplication to be removed.

**Monitoring location**: A place where measurements are recorded.

*Domain term.* The services differ, and each adapter uses its service's
parameter names: WQP `Station` and `siteid`, Water Data
`monitoring_location_id`, NGWMN's `sites` collection. Where
a service names a thing `site-types` or `site_type_code`, that is its vocabulary
and is reproduced unchanged. Prose that is not about one particular
adapter says *monitoring location*.

**Metadata**: The second half of every getter's return: the request URL, the
elapsed time, and the response headers. Describes the *retrieval*, not the data.

## Configuration

**Configuration profile**: A named set of settings for one adapter, stored in
the configuration file or built in code. A profile is an *input* to resolution,
never its result. In prose, **configuration** shortens this; in code,
`Configuration` is the package-wide settings class, and an adapter's profile is
its own `*Configuration` subclass. The two differ only by case, so prefer the
full term wherever a reader could take it either way.

**Default profile**: The profile an adapter uses when no other is selected:
the `[<adapter>]` table's own keys. Always in effect. A **named profile**
(`[<adapter>.bulk]`) is in effect only when a caller selects it, so adding one
to a file never changes an existing script.

**Effective configuration**: The resolved set of settings a call will use:
what the chain produces after every profile, variable and default has been
applied. Distinct from a configuration profile, which is one contribution to
it. **Configure** is the verb for applying one.

**Setting**: One named tunable the caller may adjust: the API key, the
concurrency cap, the retry count, the progress line, the fan-out baseline. A
setting means the same thing wherever it applies, but it does not apply
everywhere: `concurrency` is meaningless to an adapter that issues one request
at a time, and `parallel_chunks` applies only to the adapters whose chunking the
planner can refine. Which settings an adapter accepts is part of that adapter's
vocabulary.

A public keyword is not automatically a setting. `ssl_check` is a getter
argument on four adapters and resolves through no chain at all; the settings are
the list the configuration system recognizes.

**Scope**: How much of the package a setting's value applies to: the whole
package, or one adapter. Orthogonal to source: the scope states which part of
the package a value is for, the source states where it came from, and precedence
orders sources first, scopes within them. ADR 0010's word for a scope level is
*tier*: the top-level tier that remains, the host or gateway tier it defers.

**Package-wide setting**: A setting that applies to every adapter: the retry
count, the progress line, the stall timeout. Set once, applied everywhere.

**Adapter-scoped setting**: A setting named under one adapter, applying to
that adapter and no other. It overrides the package-wide value for that adapter
alone, leaving that value in effect for every other adapter. An adapter
rejects a setting it has no use for.

The scope is the *adapter*, not the service and not the host, because the
adapter is what defines the conventions being tuned. The API key is the
exception: the gateway for a host checks it, so Water Data and
NGWMN (two adapters, one host) necessarily share one key and one quota pool.
Credentials are host-scoped; tunables are adapter-scoped.

**Source**: Where a setting's value came from, as one of the ordered
categories: a `configure()` block, the environment, the file, the built-in
default. The order is resolved per setting rather than per source, so a value
supplied for one setting does not displace another setting's value from a lower
source.

*Core term.* The accepted records already use it: ADR 0009 resolves settings
by source, and ADR 0010 keeps precedence *source-major*. ADR 0010's *tier*
names something else — the scope — and ADR 0011's *rungs* are positions of its
merged precedence ladder, where sources and scopes interleave. Neither is a second
spelling of this term, and the records keep their own wording.

An external system is a *service*, never a source. NLDI's `data_source`
parameters are that service's own vocabulary, reproduced like `site-types`.

**Origin label**: The exact thing a value came from, at finer grain than its
source: `$API_USGS_RETRIES`, a path to the config file, the profile a caller
selected. What `show_configuration()` prints beside each value, and what a
parser names when it rejects one. A source is the category; an origin label is
the instance within it.

*Core terms.* The configuration chain is shared code, so one name applies
to its identifiers as well as its prose. The code uses both names: `_resolve`
returns `(raw, label, source)`, and the parsers take the `label` as the subject
of any error message they raise.

**Precedence order**: The single linear order resolution follows, highest
first: sources in their order and, within each source, scopes. Each position
is a **precedence level**; ADR 0011 lists seven. A level is finer than a source
(one source can span several levels), so prose that means a whole category says
*source*, reserving *level* for when the position itself matters. *Standard
term*, replacing the earlier "ladder" and "rung".

**Selection**: Naming which profile an adapter should use. Done in code; a
profile is never selected by the environment or implied by the file, so the
set of profiles in a file has no effect until something selects one.

**Built-in default**: The value a setting takes when no source supplies one.
Package-wide.

**Adapter default**: The value a *particular adapter* uses when no source
supplies one, because that adapter needs a different value: NWDC defaults
to 4 concurrent requests where the OGC getters default to 32. Supplied by the
adapter in code. It replaces the built-in default for calls
through that adapter and nothing else. A value from any source outranks it:
otherwise an adapter could discard a value the caller set explicitly.

Distinct from an **adapter-scoped setting**, which is the *user* naming a value
for one adapter. Both narrow to a single adapter; only one of them is something
the caller wrote.

All three are called "the default" in casual use, and they are not the same
value. Where the distinction matters, as when reporting what a call will use,
say which one is meant.

## Boundaries

**Adapter**: A module that defines one service's conventions: its URLs,
parameters, error formats, and response formats. Adapters may use shared code;
shared code may not reference adapters. The name is the *adapter* of the Ports
and Adapters pattern: it translates between the shared code and one external
service.

**Dialect**: The per-API differences the shared OGC code needs to
serve two services from one code path: which collections must be POSTed as
CQL2, which render dates date-only, which columns to coerce and sort by, which
argument holds the time interval, and the shortest time chunk for each
collection whose interval divides. An adapter supplies one and the shared code
reads it, which is how protocol code stays free of service names.

**Single-shot adapter**: An adapter whose query is always exactly one request:
WQP, NLDI, and StreamStats. Nothing divides and nothing
distributes, so `concurrency` and `parallel_chunks` are not part of its
vocabulary. NWDC is not one: its query fans out per location even though it
never chunks by bytes.

**Fitness function**: An executable check that an architectural rule still
holds, defined in `tests/architecture_test.py`. ADR 0003 divides the work
between these and `.importlinter`.

**Architecture erosion**: The growing gap between the intended architecture
and the implemented one, such as an import that crosses a layer boundary.
*Standard term.* Fitness functions and `.importlinter` exist to detect it.

**Traversal**: Visiting each element of a linked structure in turn: the links
of an exception chain (`__cause__` and `__context__`) or the nodes of a syntax
tree. *Standard term.* Prose says *traverse*, not "walk".

**Facade**: A module that re-exports a subsystem's public surface and contains
no logic of its own, so callers depend on a stable name and the internal
layout can change behind it (information hiding). The name is the structural
design pattern's, not a coinage.

**Leaf**: A module with no dependencies inside the package beyond other leaves,
containing one general mechanism so that anything may use it without importing
the rest of the package. Before writing a small helper, check whether a leaf
already generalizes it.

**Transport**: The service-neutral code for issuing requests: timeouts,
retry, pagination, fan-out, aggregation. It names no service and no protocol,
and is not public API.

## Known legacy names

Core-term names recorded so they are not mistaken for drift, and not
reopened: frozen misnamings, permanent aliases, and names that agree with
this glossary by more than coincidence. A domain term at an adapter's surface
is not a legacy name and is not listed here; it belongs with that term's own
entry (ADR 0013).

- `completed_chunks` / `total_chunks` on interruptions, and `set_chunks()` /
  `start_chunk()` on the progress reporter, count chunks as defined above and
  are consistent with this glossary, which they predate.
- `ChunkInterrupted` is a permanent alias of `FanOutInterrupted`: the same
  class object under the name it was first published as. Both names are
  correct; neither is scheduled for removal.
- *No-progress budget* is ADR 0006's name for the **stall timeout**. The
  record keeps its wording; prose outside it says *stall timeout*, and the
  setting is `stall_timeout`.
- `ChunkedCall` is a permanent alias of `FanOut`, published on the OGC
  compatibility path. Like `ChunkInterrupted`, both names are correct.
- `_walk_pages` (OGC engine) and the `gate` parameter of `retry_async` predate
  the *pagination* and *semaphore* entries. Both are private; prose uses the
  standard terms.
- `utils.query` is one *request*, not a query as defined above. It is a frozen
  public path (`dataretrieval.utils.query`) and predates this glossary.
- `service` named a collection throughout the OGC code. Resolved: the
  OGC internals, the Water Data wrappers, and all eleven typed getters now use
  `collection`; `waterdata.get_cql` takes `collection`; and the type alias is
  `WATERDATA_COLLECTIONS`. `service=` on `get_cql` and the `WATERDATA_SERVICES`
  alias remain, as a deprecated keyword and a permanent alias respectively. One
  `OgcDialect` field also still uses the name `service`: `date_only_services`
  is keyed by collection.

  `service` still means the external system in `transport` and `progress`,
  where it labels a progress line. That usage is correct.
- `waterdata.get_samples(service=)` names a *resource*, not a service. The
  Samples OpenAPI document declares `results`, `locations`, `activities`,
  `projects` and `organizations` as tags and titles itself the "Resource
  Center"; it never calls them services. They are also not collections.
  They share 22 of 23 query parameters, so they are five projections of one
  query rather than five sets of data, and the OGC definition of *collection*
  is scoped to "access mechanisms defined by OGC API standard(s)", which
  Samples does not implement. Kept as-is by decision: renaming a public
  keyword requires a deprecation cycle, and no better-evidenced replacement is
  available.
- `waterdata.get_codes(code_service=)` is correct and stays. The Samples
  documentation calls it a "code service" in prose and serves it from
  `/codeservice/`, so this reproduces the service's own vocabulary, like
  `site-types`.
