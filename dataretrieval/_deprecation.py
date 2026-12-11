"""One advisory mechanism, and one place to read the removal horizons.

Every deprecation is announced through this module, with a horizon in
:data:`REMOVALS` (ADR 0012). A ``DeprecationWarning`` states that a *name in
this package* is being removed, while an advisory that an upstream *dataset* has
stopped being updated belongs under
:class:`~dataretrieval.exceptions.DataCurrencyWarning` (ADR 0004).
"""

from __future__ import annotations

import functools
import warnings
from collections.abc import Callable, Mapping
from typing import Any, TypeVar

#: Published removal horizons, by the surface each covers. A date here is a
#: commitment already made in a released warning message; read it rather than
#: writing a date at the call site, so extending one is a single edit.
REMOVALS: dict[str, str] = {
    "waterdata.get_cql(service=)": "2027-08-09",
    "wateruse": "2027-08-11",
    "ogc.interruptions": "2027-08-25",
    # Every public name of the setting renamed to target_chunks (ADR 0015): the
    # two context managers, the configuration keyword, and the file key.
    "parallel_chunks": "2027-12-11",
    # The service sets this date. v0 of the collection serves these
    # filters until June 2027, and the shim stops working when that endpoint is
    # retired (https://waterdata.usgs.gov/blog/api-v1-release/).
    "waterdata.get_time_series_metadata(v0 filters)": "2027-06-01",
    "streamstats.download_workspace": "2027-12-11",
    "streamstats.get_watershed(retired parameters)": "2027-12-11",
    "streamstats.get_watershed(renamed parameters)": "2027-12-11",
}


def warn_deprecated(
    subject: str,
    *,
    replacement: str,
    removal: str | None = None,
    detail: str = "",
    stacklevel: int = 2,
) -> None:
    """Emit this package's one deprecation advisory.

    Parameters
    ----------
    subject
        What is being removed, as the caller wrote it
        (``"waterdata.get_cql(service=)"``, the keyword ``"stateFips"``).
    replacement
        What to use instead. Named in every message because a deprecation without a
        replacement gives the caller nothing to do.
    removal
        Date from :data:`REMOVALS`, or ``None`` when no horizon has been
        published, which reads as "a future release".
    detail
        Optional sentence appended after the advisory, for a rename whose reason should
        be stated. Appending keeps a multi-sentence detail from corrupting the
        wording.
    stacklevel
        Frames to skip so the warning is attributed to the caller's own line.
    """
    horizon = f"on or after {removal}" if removal else "in a future release"
    message = (
        f"{subject} is deprecated and will be removed from `dataretrieval` "
        f"{horizon}; use {replacement} instead."
    )
    warnings.warn(
        f"{message} {detail}" if detail else message,
        DeprecationWarning,
        stacklevel=stacklevel + 1,
    )


_R = TypeVar("_R")


def _accept_legacy_kwargs(
    mapping: Mapping[str, str],
    *,
    detail: str = "",
    removal: str | None = None,
) -> Callable[[Callable[..., _R]], Callable[..., _R]]:
    """Accept deprecated keyword-argument names on the decorated function.

    Translates them to their modern equivalents and emits a
    :class:`DeprecationWarning`.

    ``mapping`` maps each deprecated keyword name to the new keyword name the
    wrapped function expects (e.g. ``{"stateFips": "state_code"}``). When a
    caller passes a deprecated name, it is renamed to the new name before the
    wrapped function is invoked and a ``DeprecationWarning`` naming the
    replacement is emitted. Callers that already use the new names are
    unaffected (no warning, no overhead beyond the wrapper call).

    The wrapped function's return type is preserved; its parameter list is
    intentionally relaxed (the wrapper accepts the extra deprecated names),
    so static checkers won't flag legacy call sites.

    ``removal`` is the published horizon (from
    :data:`~dataretrieval._deprecation.REMOVALS`); ``None`` is rendered as "a future
    release". ``detail`` appends a sentence to the warning. The default message states
    only that the name changed; a rename with a reason to state (a spec that names the
    value differently, a removal date) passes it here.

    Raises
    ------
    TypeError
        If both a deprecated name and its modern equivalent are supplied for the same
        argument (ambiguous), matching Python's "got multiple values for argument"
        error.
    """

    def decorator(func: Callable[..., _R]) -> Callable[..., _R]:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> _R:
            for old_name, new_name in mapping.items():
                if old_name not in kwargs:
                    continue
                if new_name in kwargs:
                    raise TypeError(
                        f"{func.__qualname__}() received both {old_name!r} "
                        f"(deprecated) and {new_name!r}; pass only {new_name!r}."
                    )
                warn_deprecated(
                    f"The {old_name!r} argument",
                    replacement=repr(new_name),
                    removal=removal,
                    detail=detail,
                    stacklevel=2,
                )
                kwargs[new_name] = kwargs.pop(old_name)
            return func(*args, **kwargs)

        return wrapper

    return decorator
