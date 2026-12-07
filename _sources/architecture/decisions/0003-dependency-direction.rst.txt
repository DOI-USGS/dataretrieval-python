ADR 0003: Direct dependencies toward stable policy
==================================================

Status
------

Accepted

Amended after acceptance under :doc:`0000-documenting-decisions`; the
``Notes`` section records every clause added or corrected.

Context
-------

Service modules change when upstream APIs change. Error policy, generic data
structures, and transport contracts should be more stable. If shared
infrastructure imports service details, unrelated upstream changes propagate
inward and reuse becomes unsafe. Several current private imports also act as
unintended cross-package contracts.

Decision
--------

Dependencies point from public facades to service/protocol adapters, then to
service-neutral transport and stable policy, and finally to third-party
infrastructure. This applies the Stable Dependencies Principle: a module
depends only on modules that change less often than it does. The import graph
also follows the Acyclic Dependencies Principle: it contains no cycles. In
particular:

- ``dataretrieval.exceptions`` is a leaf with no runtime third-party dependencies.
- ``dataretrieval.ogc`` must not import Water Data, NGWMN, Water Use, or NWIS.
- ``dataretrieval.ogc`` must not depend on the mixed legacy ``utils`` module;
  shared scoped state is kept in a dependency-free leaf instead.
- Modern modules must not import deprecated NWIS.
- Service-neutral transport must not import OGC modules or service adapters.
- Non-OGC services must obtain generic execution behavior from transport, not
  private OGC implementation symbols.

Underscore-prefixed symbols remain implementation details even when existing
internal modules currently use them.

Consequences
------------

- Stable policy can be reused without pulling in service schemas.
- Static import checks can detect architecture erosion early.
- Moving existing private seams requires compatibility-aware sequencing.
- Some duplication is preferable to a premature abstraction that couples
  unlike upstream protocols.

Compliance
----------

``.importlinter`` is the single authority for dependency direction. It declares
the layer stack, the allowlist of OGC consumers, the facade-only seam, OGC's
independence from legacy utilities, and collection-family
independence; ``lint-imports`` checks all of it against the transitive import
graph in pre-commit and CI. A boundary that legitimately moves is one edit, in
that file, alongside the ADR it cites.

These rules were previously asserted a second time in
``tests/architecture_test.py``, by hand-parsing the AST. That duplication is
gone. The tests now cover only what the configured contracts cannot express:
which symbols cross a seam, what a module's declared exports are, the AST shape
of a facade, boundaries that have to be asserted positively, and full-graph
cycle detection. Import Linter's
``acyclic_siblings`` contract does not detect a cycle between a package facade
and one of its descendants. A new rule that is purely about module-to-module
direction belongs in ``.importlinter``.

Named contracts verify the current boundaries: the only OGC dependency of
NGWMN and ``waterdata.cql`` is the facade, ``ogc.shaping`` does not depend on
``ogc.engine``, Water Use and the other non-OGC adapters cannot import the OGC
subsystem at all. The fitness functions verify that the runtime graph is
acyclic package-wide rather than only within ``ogc`` and ``transport``.
``waterdata.utils`` not bulk re-exporting private OGC helpers stays there too,
because that claim is about the module's ``__all__``.

The OGC consumer list is an allowlist, so a new service module fails the contract until
someone places it deliberately. It should shrink as private seams move. Any
growth requires explicit architecture review, and a change to the dependency
policy requires this ADR to be superseded.

Notes
-----

The first Compliance paragraph was corrected after acceptance to drop the NWIS
quarantine contract, which was deleted with ``dataretrieval.nwis``
(:doc:`0005-legacy-nwis`). The Decision's two rules naming NWIS are kept as
accepted; with the module removed, they constrain nothing.
