ADR 0015: Rename parallel_chunks to target_chunks
=================================================

Status
------

Proposed

Context
-------

``parallel_chunks`` asks the OGC planner to split a query into ``n`` chunks. ADR 0009 kept the name because the context manager was already public,
and ADR 0011 left a rename open, naming ``chunk_count`` and ``target_chunks`` as
names that would not conflate planning with ``concurrency``.

The name is wrong in two ways:

- Nothing runs in parallel. Chunks run concurrently on one event loop, capped by
  the ``concurrency`` setting. *Parallel* names a different concept, and the
  glossary (``CONTEXT.md``) records *concurrency* as the term prose uses.
- ``n`` is not a count the planner guarantees. The split stops below ``n`` when
  no further split fits, stops at one chunk per value, and can exceed ``n`` when
  the byte limit alone forces more chunks.

The top-level ``dataretrieval.parallel_chunks`` has a second problem: only the
Water Data and NGWMN getters read the setting, so the top-level name implies a
package-wide effect that a ``wqp``, ``nwdc``, ``nldi``, or ``streamstats`` call
ignores (ADR 0010).

Decision
--------

The setting is named ``target_chunks`` everywhere it appears:

- the context managers ``dataretrieval.waterdata.target_chunks(n)`` and
  ``dataretrieval.ngwmn.target_chunks(n)``;
- the field of ``Configuration``, ``WaterdataConfiguration``, and
  ``NgwmnConfiguration``;
- the key in the configuration file, at the top level, in an adapter's table,
  and in a named profile;
- the row in ``show_configuration()``.

``target`` states what ``n`` is: the chunk count the planner aims for, which it
may stop short of and which the byte limit may exceed. ``chunk_count`` was
rejected because it reads as exact. ``max_chunks`` was rejected because the byte
limit can exceed it.

Each context manager applies to its own adapter's calls: it enters a
``WaterdataConfiguration`` or ``NgwmnConfiguration`` block, so
``waterdata.target_chunks(n)`` does not change an NGWMN call in the same block.
A name in an adapter's module that changed another adapter's calls would have
the problem this record removes from the top-level name, in reverse.

The top-level name is not renamed. ``dataretrieval.parallel_chunks`` is
deprecated in favor of ``waterdata.target_chunks`` and ``ngwmn.target_chunks``,
and no ``dataretrieval.target_chunks`` is added. The deprecated context
managers keep their package-wide effect until removal, so a block written for
both OGC adapters keeps reaching both.

Every old name keeps working until the horizon in ``REMOVALS["parallel_chunks"]``
and emits a ``DeprecationWarning`` through ``dataretrieval._deprecation``
(ADR 0012):

- ``dataretrieval.parallel_chunks`` and ``waterdata.parallel_chunks(n)``;
- ``parallel_chunks=`` to a configuration class, accepted as an ``InitVar``
  so it is not a field and never appears in ``settings()`` or
  ``show_configuration()``;
- ``parallel_chunks`` as a configuration-file key.

Passing both names to one configuration raises ``TypeError``, as Python does
for an argument given twice and as ``_accept_legacy_kwargs`` does for a getter's
renamed parameter. Writing both keys in one file table raises
``ConfigurationError``, the class for a bad configuration file. Either way the
two name one setting, and neither could take precedence without a rule the
caller would have to learn.

Consequences
------------

- Callers migrate once. The top-level deprecation and the rename are released
  together, so the top-level warning names the final replacement.
- ``RENAMED_SETTINGS`` in ``_configuration_core`` maps the old name to the new
  one. The configuration classes and the file reader read it, so code below
  them receives only ``target_chunks``.
- ``_configuration_core`` imports the ``_deprecation`` leaf. Both are
  dependency-free, so the configuration subsystem stays a standard-library-only
  leaf.
- A deprecated key in the configuration file warns with a
  ``DeprecationWarning`` attributed to this package, which Python hides by
  default outside ``__main__``. The warning reaches callers who run with
  ``-W default`` or a test runner; other callers see the setting keep working.
  This is kept for consistency with ADR 0012: after the horizon, an unknown file
  key gets a visible ``UserWarning`` that lists ``target_chunks``, and ignoring
  the old key changes only how finely queries split, not what they return.
- The context managers are defined in the adapters that read the setting,
  ``waterdata.configuration`` and ``ngwmn``, beside each adapter's configuration
  class, and share ``configuration._target_chunks_block``. ``ogc.chunking``
  keeps only the code that reads the setting, so the OGC layer names no
  adapter.
- The private names change with the public ones: ``configuration.target_chunks()``,
  ``DEFAULT_TARGET_CHUNKS``, and ``_parse_target_chunks``. None is in an
  ``__all__``.

Compliance
----------

``tests/configuration_test.py`` and ``tests/waterdata_chunking_test.py`` test the
new name, and the deprecation tests check that each old name warns, names
``target_chunks``, and resolves to the same value.
``tests/contracts/public_api_test.py`` pins ``target_chunks`` and the
deprecated ``parallel_chunks`` in ``waterdata.__all__``. The scope is tested in
``tests/configuration_test.py``, which checks that each adapter's block leaves
the other adapter on its baseline and that the deprecated names reach both, and
in ``tests/ngwmn_test.py``, which counts the requests an NGWMN query sends inside
each adapter's block.

Notes
-----

Supersedes the open rename question in ADR 0011. Numbered 0015 because two open
pull requests (#448 and #476) each propose a record numbered 0014; renumber at
merge if needed.
