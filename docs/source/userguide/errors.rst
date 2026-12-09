.. _handling-errors:

===============
Handling errors
===============

Every failed request raises a subclass of
:class:`~dataretrieval.exceptions.DataRetrievalError`, so a single ``except``
clause handles any failure regardless of which service you called:

.. code-block:: python

    import dataretrieval

    try:
        df, md = dataretrieval.waterdata.get_daily(
            monitoring_location_id="USGS-05427718"
        )
    except dataretrieval.DataRetrievalError:
        ...  # any request failure: error status, connection loss, too-large, ...

Connection-level failures (timeouts, DNS, refused connections) remain inside
the package taxonomy, so the clause above covers them. You never have to catch
an ``httpx`` exception. A permanent connection failure is a
:class:`~dataretrieval.exceptions.NetworkError`; a recoverable one that exhausts
inline retries during fan-out is a resumable ``ServiceInterrupted``. A *no-data*
result is **not** an error: the modern getters return an empty ``DataFrame`` when
nothing matches, so check ``df.empty``.

Certificate verification failures
=================================

A ``NetworkError`` whose message contains ``CERTIFICATE_VERIFY_FAILED`` means
Python does not trust the certificate the server presented. The usual cause is a
network that intercepts HTTPS (common on agency and corporate networks) and
re-signs it with a root certificate that your operating system trusts but
Python's default bundle (``certifi``) does not contain. Retrying fails the same
way, so the error is raised immediately rather than retried.

Either verify against the operating system's certificates with
`truststore <https://truststore.readthedocs.io/>`_ (``pip install truststore``),
called once at the start of your script or notebook:

.. code-block:: python

    import truststore

    truststore.inject_into_ssl()

or point ``SSL_CERT_FILE`` at a PEM bundle that contains your organization's
root certificate, before the first request:

.. code-block:: bash

    export SSL_CERT_FILE=/path/to/org-ca-bundle.pem

Branch without knowing the concrete type
=========================================

Every :class:`~dataretrieval.exceptions.DataRetrievalError` exposes three
attributes, so you rarely need to import the specific subclasses:

* ``.status_code`` -- the HTTP status, or ``None`` when the failure included no
  response (a connection error, an over-long URL, ...).
* ``.retry_after`` -- seconds the server specified to wait (its ``Retry-After``
  header), or ``None``.
* ``.retryable`` -- ``True`` when re-issuing the same request might succeed (a
  429 / 5xx, or a connection failure); ``False`` otherwise.

.. code-block:: python

    except dataretrieval.DataRetrievalError as e:
        if e.status_code == 404:
            ...            # not found
        elif e.retryable:
            ...            # transient -- see the retry example below
        else:
            raise

Retry transient failures with backoff
=====================================

``.retryable`` and ``.retry_after`` make a backoff loop type-agnostic: one loop
covers rate limits (429), server errors (5xx), and connection failures alike,
and uses the server's ``Retry-After`` value when present:

.. code-block:: python

    import time
    import dataretrieval

    for attempt in range(5):
        try:
            df, md = dataretrieval.waterdata.get_continuous(
                monitoring_location_id=sites
            )
            break
        except dataretrieval.DataRetrievalError as e:
            if not e.retryable or attempt == 4:
                raise
            time.sleep(e.retry_after or 2 ** attempt)

Resume an interrupted request
=============================

Some requests become several: the Water Data and NGWMN getters split an
over-large request into chunks, and a Water Use call with several locations
becomes one request per location. When a transient failure interrupts one
partway, the package preserves the completed work. Catch
``FanOutInterrupted`` and call ``exc.call.resume()`` once the condition clears;
``resume()`` re-issues only the unfinished chunks.

(``ChunkInterrupted`` is the same class under its original name; either works.)

.. code-block:: python

    import time
    from dataretrieval import FanOutInterrupted
    from dataretrieval.waterdata import get_daily

    try:
        df, md = get_daily(monitoring_location_id=long_list_of_sites)
    except FanOutInterrupted as exc:
        while True:
            time.sleep(exc.retry_after or 5 * 60)
            try:
                df, md = exc.call.resume()
                break
            except FanOutInterrupted as again:
                exc = again

The same loop works for ``nwdc.get_wateruse`` with a list of states,
counties, or HUCs.

Chunk a large request more finely
=================================

By default the getters split an over-large request into the fewest chunks the
server's ~8 KB URL limit allows. Because each
chunk paginates, splitting a large result further costs little or no
extra quota *as long as each chunk still spans many pages*: a request for ten
states takes nearly as many pages as ten requests for one state each. A split
that leaves each chunk only a page or two adds a partial final page per chunk.
For a query known to be large, request a finer split with
``parallel_chunks(n)``: the result is roughly the same pages in more, smaller
chunks. With smaller chunks, the progress line advances in smaller steps, the
work is distributed more evenly across the concurrent requests, and a retry or
resume repeats less. ``parallel_chunks`` is a scoped ``with`` block, so
a high setting can't leak into unrelated calls and accidentally spend
quota:

.. code-block:: python

    from dataretrieval import waterdata

    with waterdata.parallel_chunks(32):
        df, md = waterdata.get_daily(
            monitoring_location_id=many_sites, parameter_code="00060"
        )

``n`` is a positive integer (e.g. ``2``, ``8``, ``32``), the number of
chunks to fan the call out into; a non-integer or non-positive value
raises ``ValueError`` at the ``with``. ``n`` caps the *total* chunk count
across every multi-value argument combined, bounded below by
what the byte limit already forces and above by how many values there are to
split. Several multi-value arguments therefore can't multiply past it, and
``n=1`` requests no extra fan-out. Each chunk counts as one request against
your hourly rate limit. ``API_USGS_CONCURRENT`` (default 32) separately caps
how many run concurrently, so an ``n`` beyond that uses more quota without adding
concurrency. The useful range is roughly ``2`` up to ``API_USGS_CONCURRENT``.
There is no "off" level: don't enter the block unless you already expect a
large, multi-page result. On a query that would have fit in a single page,
extra chunks only use quota.

The full taxonomy
=================

See :doc:`/reference/exceptions` for the complete class tree and per-type
details.
