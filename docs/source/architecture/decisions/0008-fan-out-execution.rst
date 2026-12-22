ADR 0008: Separate fan-out execution from chunk planning
========================================================

Status
------

Accepted. Supersedes the clause of :doc:`0006-service-neutral-transport`
assigning "resumable ``ChunkedCall`` state" to OGC's protocol concerns; the rest
of ADR 0006 remains in effect.

Amended after acceptance under :doc:`0000-documenting-decisions`; the
``Notes`` section records every clause added or corrected.

Context
-------

Two services turn one logical query into several requests, for unrelated
reasons. A Water Data or NGWMN query whose URL exceeds the server's byte limit
is split along its multi-value axes. A Water Use query naming several locations
is split because the NWDC accepts one ``location=`` per request. Its URLs are
about 63 bytes against an 8000-byte budget, so the byte limit has nothing to do
with it.

Chunking is how you divide the data; fan-out is how you distribute the work.
The two are independent, and only the first is protocol knowledge: dividing a
query needs the byte budget, the CQL2 grammar, and which parameters are
list-valued, while distributing the pieces needs none of it.

The package had not made that distinction. ``ChunkPlan`` (division) and
``ChunkedCall`` (distribution) were both defined in ``dataretrieval.ogc`` as
siblings, and ADR 0006 grouped them together deliberately. That grouping was
correct while a byte plan was the only thing anyone fanned out over. It stopped
being correct once Water Use fanned out too: unable to import an OGC-internal
executor, ``wateruse._fan_out`` re-implemented the semaphore, the
``asyncio.gather``, and the cancellation-before-HTTP-error failure precedence,
with a comment naming ``ChunkedCall._run`` as the original. One rule existed in
two copies, kept in agreement only by that comment.

The duplicate was also defective. It lacked resume, so a rate limit
partway through discarded every location that had already succeeded, against
an hourly quota, on fan-outs of hundreds of locations. It reported no
progress. And it read its own module-global concurrency cap, so a user setting
``API_USGS_CONCURRENT`` to lower the request rate found that one adapter did not
apply it.

Decision
--------

``dataretrieval.transport.fanout`` implements fan-out execution for every service:
bounded concurrency, per-attempt retry, deterministic precedence among failures, sparse
completion tracking, and resume. It names no protocol concept. An adapter
supplies a ``FanOutPlan``, an ``async def fetch(item) -> (df, response)``, and
optionally a ``finalize`` hook applied to the combined frame.

**``finalize`` is part of the contract.** Post-processing is
injected into the executor rather than applied at the call site because a resume
re-enters the *executor*, never the getter that started the call. Shaping done
after the getter returns would run on the first attempt and be skipped on the
resumed one, so the same query would return different results depending on
whether it was interrupted. Anything that must be true of the returned frame
belongs in ``finalize``.

**The concurrency bound is an ``asyncio.Semaphore``, not the connection pool.**
The pool is sized to match the semaphore, because a
pool smaller than the fan-out would queue chunks inside ``httpx2`` and appear as
``PoolTimeout``, which the taxonomy classifies as a transient failure and
reports as a resumable interruption. Such an interruption would be spurious,
since the package's own settings would cause it.

**A CQL2-JSON filter is passed through, never divided.** The planner does not
chunk a ``cql-json`` filter and does not size-check its body; an over-budget
body is for the server to accept or reject. Splitting a filter expression means
understanding its semantics well enough to guarantee the union of the parts
equals the whole, which is a different undertaking from splitting a list of
identifiers along a comma.

``FanOutPlan`` is a ``Protocol`` of ``__len__`` and ``__iter__``, generic in the
item type: a sized, iterable collection of chunk descriptions. The executor
passes each item to the adapter's own ``fetch`` without inspecting it, so the
item type is the adapter's concern: the OGC getters yield kwargs dicts, Water
Use yields ready ``httpx2.Request`` objects.

The standard protocols, rather than custom members, are a deliberate choice.
A plan declaring ``total`` and ``iter_chunk_args()`` would be defining ``len``
twice under a private name: the two could then report different counts, and a
test would have to assert they agree. Every adapter whose chunks are
already a list would also need a wrapper class whose only purpose is renaming
``len``.

With the standard names a plain ``list`` is a plan, which is what Water
Use passes. ``ChunkPlan`` keeps ``total`` and ``iter_chunk_args`` as its own
vocabulary and defines the dunders to delegate to them, so the two cannot
disagree.

The protocol is structural rather than nominal (satisfied by having the
members) for the original reason: ``ChunkPlan`` derives
chunks from a byte budget over multi-value axes, a list of requests derives
nothing, and so there is no shared implementation an abstract base could
provide.

The identity of the query as a whole is *not* part of the plan. ``canonical_url``
is a value set on the combined response, not a property of how the work
divides, so it is an argument to ``FanOut``. ``ChunkPlan`` computes one while
planning and the OGC call site passes it through; Water Use passes its first
location's URL, since the service has no request expressing "all of these".

**Calls that do not depend on each other can share one fan-out.** ``JointFanOut``
runs the pending chunks of several ``FanOut`` calls under one semaphore. Each
chunk is fetched by the call it belongs to, which keeps the result, so a resume
sends only what did not complete in any of them. The bulk getters use it for the
catalog search, the file downloads and the change query, which otherwise ran one
after another. Running each call in a thread of its own would multiply the
concurrency cap by the number of calls and leave no single call to resume. A
call can also gain chunks after it has run (``FanOut.add``), for the requests
that depend on the files.

``dataretrieval.ogc`` keeps chunk planning: the byte budget, the axis
partitioning, the CQL2 filter split, the ``parallel_chunks`` setting. Those are
division, and division is protocol-specific.

The interruption taxonomy moves to ``dataretrieval.interruptions``, a top-level
leaf, for the reason ADR 0006 gives for ``combining``, ``progress``, and
``credentials``: adapters need it whether or not they went through transport,
and an exception taxonomy is not HTTP execution policy. Its base class is
renamed ``FanOutInterrupted`` because the failure interrupts a query's
*execution* rather than its division. Both Water Data and Water Use chunk,
for different reasons, but what fails is the fan-out. ``ChunkInterrupted`` is
retained as a permanent alias of the same class object because it is the name
published in the user guide and caught in user code. The subclasses
(``QuotaExhausted``, ``ServiceInterrupted``) were already neutral and are
unchanged.

Concurrency is one general setting with per-adapter defaults.
``API_USGS_CONCURRENT`` applies to every fanned-out call; an adapter may declare
a different default for when it is unset. The precedence is deliberate: an
explicitly set environment variable outranks an adapter default. An adapter
that could override the general setting would make ``API_USGS_CONCURRENT=1``
untrue.

Consequences
------------

- Water Use gains resume, progress reporting, and the shared concurrency
  setting, and removes roughly 75 lines of duplicated orchestration.
- One implementation of failure precedence, so cancellation-before-error and
  deterministic ordering of failures cannot drift between services.
- **Breaking:** a Water Use fan-out interrupted by a 5xx, 429, or recoverable
  connection failure now raises ``ServiceInterrupted`` / ``QuotaExhausted``
  rather than ``ServiceUnavailable`` / ``RateLimited`` / ``NetworkError``. All
  remain ``DataRetrievalError``, so broad handlers are unaffected, but a narrow
  handler around a Water Use call must widen. The OGC getters have always
  raised these types, and raising them is what makes the failure resumable.
  Permanent connection failures remain ``NetworkError``.
- **Breaking:** ``wateruse.MAX_CONCURRENT_REQUESTS`` is removed in favor of
  ``API_USGS_CONCURRENT`` and ``wateruse.DEFAULT_CONCURRENT_REQUESTS``.
- Resume repeats a failed location's entire pagination, so pages fetched before
  the failure are fetched again. This already applied to OGC (partial pagination
  is never recorded in the completion map) and is a cost, not a correctness
  problem.
- Water Use frames have ``huc12_id`` and no ``id``, so ``_combine_chunk_frames``
  concatenates them without deduplicating. Correct, because locations partition
  by construction, but the executor's deduplication does not apply there.
- ``transport`` is no longer a pure leaf: ``fanout`` is a composite that
  runs the retry loop, provides the client that pagination uses, and calls
  ``combining``. It remains HTTP execution policy, which is the test the
  package applies.

Compliance
----------

``tests/architecture_test.py`` asserts three things. That ``nwdc``
(named ``wateruse`` when this decision was taken) contains no
``asyncio.gather``, ``Semaphore``, or ``TaskGroup``, so the
duplication cannot return. That both plan types have a length and yield the same chunks in the same order
every time they are iterated. Resume records completed chunks by their position
in the plan, so a plan that changed between passes, such as a generator that is
empty on its second pass, would re-issue the wrong chunks. And that an
interruption taxonomy does not reappear inside ``transport``.

Adapter tests cover Water Use resume re-issuing only unfinished locations,
progress ticks, and the concurrency precedence rule.

Conformance itself is left to the type checker rather than asserted at runtime:
with the protocol reduced to ``__len__`` and ``__iter__``, a missing member is a
``mypy`` error at the call site.

Resume equivalence tests cover the ``finalize`` rule: a resumed call must return
what an uninterrupted one would.

Notes
-----

The ``finalize``, semaphore, and CQL2-JSON clauses were added after the original
decision, consolidating under ADR 0000 rules the code documented in prose. The
shared fan-out clause was added with the bulk getters.
The semaphore rule was stated four times in ``transport/fanout.py`` alone, and
that file now states it once and cites this record.

The sentence naming the executor contract was extended in place to include
``finalize``; it previously listed only the plan and the fetch callback. The
hook already existed, so this records what the executor always required and
adds no requirement.
