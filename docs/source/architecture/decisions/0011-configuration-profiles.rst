ADR 0011: Configuration profiles, scoped to one adapter
========================================================

Status
------

Accepted. Supersedes two clauses of :doc:`0010-adapter-scoped-settings`,
decision 5 (adapter schemas defined centrally as ``TypedDict``) and decision 8
(each adapter a named keyword on ``configure``), and three of
:doc:`0009-layered-configuration`: the global ``[profiles.<name>]`` table; the
environment-above-file rule, inverted for a profile selected in code; and the
rejection of a configuration object, which ADR 0010 had already narrowed to a
preference about the payload's shape. The chain, the ``ContextVar`` delivery,
host-scoped credentials and the leaf constraint remain in effect.

Amended after acceptance under :doc:`0000-documenting-decisions`; the
``Notes`` section records every clause added or corrected.

Context
-------

ADR 0010 gave each adapter its own table in the chain, so ``[ngwmn]`` narrows a
setting to NGWMN. That covers tuning one service but not the case a
multi-service caller has:

- **Several named configurations per adapter.** A caller with an overnight bulk
  configuration profile and a lower-rate daytime one for Water Data cannot
  store both. The only named construct is ``[profiles.<name>]``, which switches
  *every* service at once.
- **Composing them.** The two mechanisms do not compose:
  ``[profiles.bulk.ngwmn]`` raises, so a profile cannot contain per-service
  detail. That rejection was recorded in ADR 0010 on the grounds that layering
  them needed a fourth precedence rule nobody had asked for. Someone has now
  asked for it, and it is the primary use case.

Two further problems ADR 0010 left open bear on the same decision. The
adapter roster is listed in four places, only one of which is derived.
Adding an adapter needs coordinated edits, and forgetting one leaves a schema
no call site can use, which happened to three adapters and shipped
undetected until a fitness test was written. And a setting's definition is
in ``config`` rather than in the module that reads it, so adding a Water Data
setting edits a file unrelated to Water Data.

Decision
--------

**A configuration profile is a named set of settings for one adapter.** The
file gains named profiles beside each adapter's default profile::

    concurrency = 16              # package-wide defaults

    [waterdata]                   # waterdata's DEFAULT profile: always active
    concurrency = 32

    [waterdata.bulk]              # a NAMED profile: only when selected
    parallel_chunks = 8

    [ngwmn.gentle]
    concurrency = 4

A named profile is never part of the chain unless a caller selects it. The
global ``[profiles.<name>]`` table and ``DATARETRIEVAL_PROFILE`` are retired;
nothing has shipped, so nothing is deprecated.

**``configure()`` takes configuration objects.** Positionally, one per
adapter, and nothing else::

    with dataretrieval.configure(
            Configuration(api_key=vault.read("usgs/pat")),
            WaterdataConfiguration.load("bulk"),
            NgwmnConfiguration(concurrency=4),
    ):
        ...

The adapter an instance targets is a property of its class, so the caller
never restates it, which removes the roster duplication. Naming two
configurations for one adapter raises: they would be the one pairing the
precedence rules do not order.

Keyword settings are removed, so ``configure(api_key=...)`` no longer works.
This is the most-typed line the feature exists to enable, and making it wordier
is a cost, accepted deliberately so that every setting is passed the same
way.

**Schemas are defined in their adapter; names are defined centrally.**
``configuration`` is a standard-library-only leaf every adapter may import, so
it cannot import adapters. It defines the tuple of adapter *names*, which is
what parsing a file needs (whether ``[ngwmn]`` is a table or a typo). Each
adapter package defines its subclass, which keeps a setting's definition local
to the service that reads it.

Registration at import alone would not suffice: ``dataretrieval`` imports six of
seven adapters eagerly, but NLDI is deliberately on demand for the geopandas
extra, so a registry built from imports would reject a valid ``[nldi]`` table
until something imported it, and the report would vary by what a caller had
imported.

**Precedence**, highest first:

1. A configuration instance passed to ``configure()``
2. A profile selected in code, ``WaterdataConfiguration.load("bulk")``
3. The setting's environment variable (package-wide settings only)
4. The adapter's default profile in the file
5. Package-wide defaults in the file
6. The adapter's built-in preference in code
7. The package built-in default

Each level overrides the one below **per key**, so a named profile still
inherits its adapter's default profile and the package-wide keys. Positions 1
and 2 are both code and both target one adapter, so the same-adapter rule
means they cannot conflict.

Position 2 above 3 inverts ADR 0009's environment-above-file rule for this one
case. A profile named in code is a more deliberate act than a variable
inherited from a shell, which would otherwise override a selection the caller
made explicitly. Everything the caller did *not* name in code still follows the
original rule.

**Validation is lazy.** A file's structure is checked when it is parsed; a
table's keys are checked when that adapter first resolves a setting. This
keeps the isolation rule ADR 0010 established (a malformed ``[nldi]``
table must not fail a Water Data call), and it allows the schema to
be defined in a module the parser cannot import.

**Base URLs may be configured, from code only.** An adapter's configuration
may include its base URL, settable in a ``configure()`` block and rejected from
the file and the environment. A file that redirects a data-retrieval
library to another host is a supply-chain hazard; an in-code block keeps the
redirect where a reader sees it.

**The module is renamed** ``dataretrieval.config`` to
``dataretrieval.configuration``,
and ADR 0009's rule reserving ``config`` as an abbreviation for the module and
the file is withdrawn. The path has never been released, so no alias is
needed.

**Credentials are unchanged, and measurement shows why.** The API key stays
one package-wide setting scoped to the single host that accepts it. Probing
the live services:

.. list-table::
   :header-rows: 1

   * - Host
     - No key
     - With key
     - Invalid key
   * - ``api.waterdata.usgs.gov`` (waterdata, ngwmn)
     - no limit header
     - ``x-ratelimit-limit: 4000``
     - 403
   * - ``api.water.usgs.gov`` (nwdc)
     - ``1000``
     - ``1000``
     - 403
   * - ``api.water.usgs.gov`` (nldi)
     - ``3600``
     - ``3600``
     - 403

NWDC and NLDI meter by address and report the *same* limit with or without a
key; the gateway validates one only if present. Sending the key there would
gain nothing and would turn a stale key into 403s on calls that work
anonymously today. The three hosts also keep independent counters, so ADR
0010's "one key, one quota pool" is true of waterdata and ngwmn only.

**An adapter composes shared setting groups; it does not redeclare their
fields.** Which settings an adapter reads is the adapter's own concern, but
what each setting *means* is shared, so the fields come from frozen mixin
groups declared once beside their grammar. An adapter's configuration class
names the groups it composes and adds only what is its own. Declaring
``retries: int | None = _UNSET`` directly in an adapter module satisfies this
record literally while losing what it protects: the annotation would enforce
nothing, could drift from the shared parser, and ``mypy --strict`` would not
detect it, because it checks the annotation, not whether the field still matches
the shared group.

Consequences
------------

- **The multi-service case can be expressed.** One block, several adapters, at
  most one configuration each, any of them from the file or from code.
- **The roster stops being duplicated.** An adapter declares itself once. The
  failure mode where a schema exists that nothing passes becomes impossible by
  construction.
- **A setting's definition moves next to the code that reads it.** Adding a
  Water Data setting no longer edits a service-neutral module.
- **``configure(api_key=...)`` breaks.** The README, the configuration guide,
  the PR description and ADR 0009's examples all use it and all must change in
  the same commit.
- **``show_configuration()`` can only resolve the settings an adapter accepts
  once that adapter has been imported.** It names the adapters it could not
  check, which is the cost of lazy
  validation. The *profile list* is not import-limited: what a profile is
  called is a fact about the file, so every ``[<adapter>.<name>]`` table it
  defines is listed, imported or not; withholding one would make the
  section's contents depend on which optional extras happened to be installed.
- **Two names differ only by case**: the ``configuration`` module and the
  ``Configuration`` class. The module stays out of the package's public
  exports, so ``from dataretrieval import configuration, Configuration`` cannot
  arise.
- **Separate quota pools are still not modeled.** Three exist. Nothing in the
  library depends on them yet.
- **``ssl_check`` is unaffected** and remains a per-call argument, for the
  reasons in ADR 0010.

Compliance
----------

Satisfied. In ``tests/configuration_test.py``:

- ``test_several_named_profiles_are_selected_independently`` -- one block,
  a different profile per adapter.
- ``test_a_named_profile_layers_per_key_over_the_rungs_below`` (named
  ``..._the_tiers_below`` when this decision was taken) -- a profile
  inherits its adapter's default profile and the package-wide keys per key.
- ``test_adding_a_named_profile_changes_nothing_until_it_is_selected`` -- a
  named profile has no effect until something selects it.
- ``test_two_configurations_for_one_adapter_raise``.
- ``test_a_code_selected_profile_outranks_the_environment``, plus a case per
  level of the seven-level precedence order above, each written against one file that
  populates every level with a distinct value.
- ``test_inner_block_can_lower_a_setting_an_outer_block_scoped`` -- the
  innermost block takes precedence, including over an adapter-scoped outer one.
- ``test_a_table_for_an_unimported_adapter_stays_valid`` and
  ``test_a_malformed_table_does_not_fail_another_adapters_call`` -- the
  isolation rule under lazy validation.
- ``test_base_url_applies_from_code_and_is_refused_from_the_file``, with
  ``test_base_url_is_refused_from_the_environment`` for the other source, and
  ``test_base_url_changes_every_endpoint_family_and_api_version_only_ogc`` -- one
  public-getter contract covering OGC, Samples, Statistics, and Ratings. The
  endpoint module exposes functions that build each URL at request time rather
  than ready-made endpoint constants, so a family module gets the root in effect
  for the call without wrapping every use site.
- ``test_adapter_roster_names_real_modules_that_register_themselves`` and
  ``test_every_adapter_is_actually_wired_to_a_read_site`` -- the roster
  resolves, and no configuration exists that nothing reads. An adapter name
  not in the roster now raises out of ``_resolve`` rather than
  falling through to the package-wide value, so the grep is a secondary check.

``tests/architecture_test.py::test_config_is_a_standard_library_only_leaf``
asserts the module imports no adapter (``dataretrieval.exceptions`` is its
only first-party import), and ``lint-imports`` keeps ``configuration`` below
``credentials``.

Notes
-----

- Live measurements taken 2026-08-11 against ``api.waterdata.usgs.gov`` and
  ``api.water.usgs.gov``.
- Open, not decided here: whether ``parallel_chunks`` is renamed. ``fan_out``
  was suggested and conflicts with the glossary, where fan-out is *executing*
  chunks concurrently (which ``concurrency`` already controls), while
  ``parallel_chunks`` instructs the planner to *divide* more finely. ADR 0009
  rejected ``parallelism`` and ``chunk_parallelism`` for the same conflation.
  ``chunk_count`` or ``target_chunks`` would not conflate the two.
- The setting-group clause was added after the original decision, consolidating
  under ADR 0000 a rule the configuration core documented in prose. It does
  not change behavior.
- ``api_version`` was added on 2026-09-22 as a second adapter-only setting,
  when the Water Data OGC collections moved to v1. Unlike ``base_url``, it may
  be set in the file: the code-only rule above exists because a base URL can
  redirect requests to another host, and a version cannot. Which settings raise
  ``ConfigurationError`` when written in the file is therefore keyed on a
  separate ``BLOCK_ONLY_SETTINGS`` list, while an environment variable for any
  adapter-only setting still raises, because a variable is package-wide.
- ``max_result_size`` was added on 2026-12-22 as an adapter-only setting,
  because only the Water Data bulk getters read whole files. It is a setting and not an argument of the bulk getters because the right value depends on
  the computer, not the query, and because a getter that comes to read the files
  itself needs the same limit without another argument.
