"""Unit tests for functions in utils.py"""

import warnings
from unittest import mock

import numpy
import pandas as pd
import pytest

import dataretrieval
from dataretrieval import _querying, _wqx, exceptions, utils
from dataretrieval._deprecation import REMOVALS


class Test_Ambient:
    def test_implementation_keeps_documented_public_identity(self):
        from dataretrieval._ambient import Ambient

        assert utils.Ambient is Ambient
        assert Ambient.__module__ == "dataretrieval.utils"

    def test_scope_restores_previous_value(self):
        value = utils.Ambient("test_ambient", "default")

        with value("outer"):
            with value("inner"):
                assert value.get() == "inner"
            assert value.get() == "outer"
        assert value.get() == "default"


class Test_query:
    """Tests of the query function (mocked; no live calls)."""

    def test_header(self, httpx_mock):
        """query() sends the package User-Agent and returns the response."""
        httpx_mock.add_response(method="GET")
        response = utils.query("https://example.invalid/x", {"a": "1"})
        assert response.status_code == 200  # GET was successful
        # httpx2 sends its own User-Agent when the package's is missing.
        assert response.request.headers["user-agent"] == utils.USER_AGENT

    def test_numeric_and_boolean_values_are_sent(self, httpx_mock):
        """A numeric or boolean value is sent and is not dropped."""
        httpx_mock.add_response(method="GET")
        utils.query(
            "https://example.invalid/x",
            {"lat": 44.2, "within": 5, "flag": True, "ids": [1, 2], "n": None},
        )
        params = httpx_mock.get_requests()[0].url.params
        assert params["lat"] == "44.2"
        assert params["within"] == "5"
        assert params["flag"] == "true"
        assert params["ids"] == "1,2"
        assert "n" not in params

    def test_query_does_not_opt_into_retry(self, httpx_mock, monkeypatch):
        """The public ``utils.query`` still raises the first transient failure."""
        url = "https://example.invalid/x"
        request_url = f"{url}?a=1"
        httpx_mock.add_response(method="GET", url=request_url, status_code=503)
        httpx_mock.add_response(method="GET", url=request_url, text="unexpected retry")
        monkeypatch.setenv("API_USGS_RETRIES", "1")

        with pytest.raises(exceptions.ServiceUnavailable):
            utils.query(url, {"a": "1"})

        assert len(httpx_mock.get_requests()) == 1

    def test_opt_in_retry_recovers_from_transient(self, httpx_mock, monkeypatch):
        """Active adapters can opt into bounded retry without changing the
        single-shot query path."""
        import dataretrieval.transport.retry as retry

        url = "https://example.invalid/x"
        request_url = f"{url}?a=1"
        httpx_mock.add_response(method="GET", url=request_url, status_code=503)
        httpx_mock.add_response(method="GET", url=request_url, text="ok")
        monkeypatch.setenv("API_USGS_RETRIES", "1")
        monkeypatch.setattr(retry, "_RETRY_BASE_BACKOFF", 0.0)
        monkeypatch.setattr(retry, "_RETRY_MAX_BACKOFF", 0.0)

        response = _querying._query_with_retry(url, {"a": "1"})

        assert response.text == "ok"
        assert len(httpx_mock.get_requests()) == 2


class Test_error_taxonomy:
    """The unified request-error hierarchy.

    Every module's request failure is catchable as ``DataRetrievalError``.
    A status error is an ``HTTPError`` with ``.status_code`` (the retryable
    429 / 5xx subset is ``TransientError``); a connection failure is a
    ``NetworkError``. The sole base is ``DataRetrievalError``, with no builtin
    (``ValueError`` / ``RuntimeError``) mixins.
    """

    @pytest.mark.parametrize(
        "status, exc_name",
        [
            (400, "HTTPError"),
            (403, "HTTPError"),
            (429, "RateLimited"),
            (503, "ServiceUnavailable"),
        ],
    )
    def test_query_maps_status_to_typed_error(self, httpx_mock, status, exc_name):
        """``query`` maps each HTTP status to the right typed ``DataRetrievalError``:
        a generic ``HTTPError`` (with ``.status_code``) for a fatal 4xx, and
        the transient ``RateLimited`` / ``ServiceUnavailable`` for 429 / 5xx. The
        too-long-URL statuses (413 / 414) are covered separately because their
        message is the actionable remediation."""
        exc_cls = getattr(exceptions, exc_name)
        url = "https://example.invalid/x"
        httpx_mock.add_response(method="GET", url=f"{url}?a=1", status_code=status)
        with pytest.raises(exc_cls, match=str(status)) as excinfo:
            utils.query(url, {"a": "1"})
        assert isinstance(excinfo.value, exceptions.DataRetrievalError)
        if isinstance(excinfo.value, exceptions.HTTPError):
            assert excinfo.value.status_code == status

    @pytest.mark.parametrize("status", [413, 414])
    def test_query_too_long_url_gives_actionable_message(self, httpx_mock, status):
        """A server 413 / 414 is raised as ``URLTooLong`` with the actionable
        "Modify your query" remediation (the same message as the client-side
        over-long-URL path)."""
        url = "https://example.invalid/x"
        httpx_mock.add_response(method="GET", url=f"{url}?a=1", status_code=status)
        with pytest.raises(exceptions.URLTooLong, match="Modify your query") as excinfo:
            utils.query(url, {"a": "1"})
        assert isinstance(excinfo.value, exceptions.RequestTooLarge)

    def test_transport_error_wrapped_as_network_error(self, httpx_mock):
        """A connection-level failure (no HTTP response) is raised as the typed
        ``NetworkError``, catchable via ``except DataRetrievalError`` like the
        response-based errors, with the original ``httpx2`` exception on
        ``__cause__``."""
        import httpx2

        httpx_mock.add_exception(httpx2.ConnectError("name resolution failed"))
        with pytest.raises(exceptions.NetworkError) as excinfo:
            utils.query("https://example.invalid/x", {"a": "1"})
        assert isinstance(excinfo.value, exceptions.DataRetrievalError)
        assert not isinstance(excinfo.value, exceptions.HTTPError)  # no status
        assert isinstance(excinfo.value.__cause__, httpx2.ConnectError)

    def test_uniform_retry_attributes_readable_on_every_error(self):
        """Every error exposes ``.status_code`` / ``.retry_after`` / ``.retryable``
        so a base ``except DataRetrievalError as e`` can branch and retry without
        an ``AttributeError`` on the types that lack a status (URLTooLong,
        NetworkError, ...). ``.retryable`` marks the 429/5xx and
        connection failures."""
        # (error, status_code, retry_after, retryable)
        cases = [
            (exceptions.error_for_status(404, "x"), 404, None, False),
            (exceptions.error_for_status(429, "x", retry_after=5.0), 429, 5.0, True),
            (exceptions.error_for_status(503, "x"), 503, None, True),
            (exceptions.error_for_status(414, "x"), None, None, False),  # URLTooLong
            (exceptions.NetworkError("x"), None, None, True),
            (exceptions.Unchunkable("x"), None, None, False),
        ]
        for err, status, retry_after, retryable in cases:
            assert err.status_code == status, err
            assert err.retry_after == retry_after, err
            assert err.retryable is retryable, err

    def test_typed_errors_survive_pickle_and_deepcopy(self):
        """Typed errors must round-trip through pickle/deepcopy, because they get
        pickled back from multiprocessing / lithops workers, and their constructor
        fields (status_code, retry_after) must be preserved."""
        import copy
        import pickle

        samples = [
            exceptions.error_for_status(404, "not found"),  # bare HTTPError
            exceptions.error_for_status(429, "slow down", retry_after=5.0),
            exceptions.error_for_status(503, "down"),
            exceptions.TransientError("boom", status_code=502, retry_after=1.5),
            exceptions.NetworkError("could not reach the service"),
        ]
        for err in samples:
            for revived in (pickle.loads(pickle.dumps(err)), copy.deepcopy(err)):
                assert type(revived) is type(err)
                assert str(revived) == str(err)
                if isinstance(err, exceptions.HTTPError):
                    assert revived.status_code == err.status_code
                if isinstance(err, exceptions.TransientError):
                    assert revived.retry_after == err.retry_after

    def test_typed_exceptions_subclass_the_shared_bases(self):
        """The typed exceptions are subclasses of the shared base classes
        (``HTTPError`` / ``TransientError`` / ``RequestTooLarge``)."""
        from dataretrieval.exceptions import (
            RateLimited,
            ServiceUnavailable,
            Unchunkable,
        )

        # Transient 429/5xx: an HTTPError-with-status, under TransientError.
        assert issubclass(RateLimited, exceptions.TransientError)
        assert issubclass(ServiceUnavailable, exceptions.TransientError)
        assert issubclass(ServiceUnavailable, exceptions.HTTPError)
        # "Too large" failures are subclasses of RequestTooLarge.
        assert issubclass(Unchunkable, exceptions.RequestTooLarge)

    def test_chunk_interruptions_exported_at_top_level(self):
        """The resumable chunk-interruption exceptions are reachable from the
        top level (``from dataretrieval import ChunkInterrupted``) as well as
        the internal ``dataretrieval.interruptions`` leaf, and resolve to
        the same classes."""
        import dataretrieval
        from dataretrieval import interruptions

        for name in ("ChunkInterrupted", "QuotaExhausted", "ServiceInterrupted"):
            assert getattr(dataretrieval, name) is getattr(interruptions, name)
            assert name in dataretrieval.__all__
        assert issubclass(dataretrieval.QuotaExhausted, dataretrieval.ChunkInterrupted)
        assert issubclass(
            dataretrieval.ServiceInterrupted, dataretrieval.ChunkInterrupted
        )
        assert issubclass(
            dataretrieval.ChunkInterrupted, dataretrieval.DataRetrievalError
        )
        # No ``RuntimeError`` mixin, so one ``except DataRetrievalError`` spans
        # chunked and single-shot failures alike.
        assert not issubclass(dataretrieval.ChunkInterrupted, RuntimeError)

    def test_ordinary_imports_do_not_load_ogc_interruptions(self):
        """Only callers naming the deprecated path should see its warning."""
        import importlib
        import sys

        import dataretrieval
        import dataretrieval.ogc as ogc

        sys.modules.pop("dataretrieval.ogc.interruptions", None)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            importlib.reload(ogc)

        assert not [w for w in caught if issubclass(w.category, DeprecationWarning)]
        assert "dataretrieval.ogc.interruptions" not in sys.modules
        assert dataretrieval.ChunkInterrupted is not None

    def test_ogc_interruptions_path_warns_and_names_the_replacement(self):
        """The v1.2.0 import path works through its migration window."""
        import importlib
        import sys

        sys.modules.pop("dataretrieval.ogc.interruptions", None)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            module = importlib.import_module("dataretrieval.ogc.interruptions")

        deprecations = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        assert len(deprecations) == 1, [str(w.message) for w in caught]
        message = str(deprecations[0].message)
        assert "`dataretrieval.interruptions`" in message
        assert module.OGC_INTERRUPTIONS_REMOVAL_DATE in message

        import dataretrieval

        for name in module.__all__:
            assert getattr(module, name) is getattr(dataretrieval, name)

    def test_top_level_parallel_chunks_is_deprecated_and_keeps_its_scope(self):
        """``dataretrieval.parallel_chunks`` still works but warns and names
        ``waterdata.target_chunks`` and ``ngwmn.target_chunks``, the per-adapter
        replacements (ADR 0010: a top-level name implies every adapter applies it,
        and the non-OGC adapters ignore it without an error; ADR 0015 renames it).
        Until removal it keeps its package-wide effect, so a block written for
        both OGC adapters still reaches both."""
        import dataretrieval
        from dataretrieval import configuration, ngwmn

        assert "parallel_chunks" not in dataretrieval.__all__
        assert "target_chunks" in ngwmn.__all__

        with pytest.warns(DeprecationWarning, match="`ngwmn.target_chunks`") as caught:
            top_level = dataretrieval.parallel_chunks
        assert caught[0].filename == __file__

        with top_level(4):
            assert configuration.target_chunks(adapter="waterdata") == 4
            assert configuration.target_chunks(adapter="ngwmn") == 4


class Test_BaseMetadata:
    """Tests of BaseMetadata"""

    def test_init_with_response(self):
        response = mock.MagicMock()
        md = utils.BaseMetadata(response)

        # Test parameters initialized from the API response
        assert md.url is not None
        assert md.query_time is not None
        assert md.header is not None

        # site_info is abstract on BaseMetadata; only wqp implements it.
        with pytest.raises(NotImplementedError):
            _ = md.site_info

    def test_pickle_keeps_historical_import_path(self):
        """New pickles remain readable by releases predating the class move."""
        import pickle

        from dataretrieval._response_metadata import BaseMetadata

        md = BaseMetadata.__new__(BaseMetadata)
        md.url = "https://example.test"
        md.query_time = None
        md.header = {}
        md.comment = None

        payload = pickle.dumps(md)

        assert b"dataretrieval.utils" in payload
        assert pickle.loads(payload).__class__ is BaseMetadata


class Test_to_str:
    """Tests of the to_str function."""

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            pytest.param([1, "a", 2], "1,a,2", id="list"),
            pytest.param((1, "b", 3), "1,b,3", id="tuple"),
            pytest.param((i for i in (1, 2, 3)), "1,2,3", id="generator"),
            pytest.param(pd.Series([10, 20]), "10,20", id="series"),
            pytest.param(pd.Index(["x", "y"]), "x,y", id="index"),
            pytest.param("already a string", "already a string", id="string"),
            pytest.param(123, None, id="non-iterable"),
        ],
    )
    def test_to_str_joins_an_iterable(self, value, expected):
        assert utils.to_str(value) == expected

    def test_to_str_set(self):
        # A set has no order, so only its elements are fixed.
        assert sorted(utils.to_str({1, 2}).split(",")) == ["1", "2"]

    def test_to_str_custom_delimiter(self):
        assert utils.to_str([1, 2, 3], delimiter="|") == "1|2|3"


class Test_attach_datetime_columns:
    """Tests of _attach_datetime_columns, which derives <prefix>DateTime UTC
    columns from Date/Time/TimeZone triplets in Samples and WQP CSVs."""

    def test_wqx3_triplet_resolves_to_utc(self):
        df = pd.DataFrame(
            {
                "Activity_StartDate": ["2024-01-09", "2024-02-15"],
                "Activity_StartTime": ["10:00:00", "14:30:00"],
                "Activity_StartTimeZone": ["PST", "EST"],
            }
        )
        df = _wqx._attach_datetime_columns(df)
        assert df["Activity_StartDateTime"][0] == pd.Timestamp(
            "2024-01-09 18:00:00", tz="UTC"
        )
        assert df["Activity_StartDateTime"][1] == pd.Timestamp(
            "2024-02-15 19:30:00", tz="UTC"
        )
        assert df["Activity_StartTimeZone"].tolist() == ["PST", "EST"]

    def test_legacy_wqp_triplet_resolves_to_utc(self):
        df = pd.DataFrame(
            {
                "ActivityStartDate": ["2024-01-09"],
                "ActivityStartTime/Time": ["10:00:00"],
                "ActivityStartTime/TimeZoneCode": ["PST"],
            }
        )
        df = _wqx._attach_datetime_columns(df)
        assert df["ActivityStartDateTime"][0] == pd.Timestamp(
            "2024-01-09 18:00:00", tz="UTC"
        )

    @pytest.mark.parametrize(
        ("zone", "utc"),
        [
            # Guam Standard Time, UTC+10, in both the USGS time-zone codes and
            # the WQX TimeZone domain, not Gulf Standard Time (UTC+4).
            ("GST", "2024-06-01 00:00:00"),
            # Hawaii-Aleutian Daylight Time, UTC-9, from the USGS codes.
            ("HDT", "2024-06-01 19:00:00"),
            # American Samoa as the Samples database writes it (USGS codes).
            ("ZP-11", "2024-06-01 21:00:00"),
        ],
    )
    def test_zone_resolves_as_the_services_define_it(self, zone, utc):
        df = pd.DataFrame(
            {
                "Activity_StartDate": ["2024-06-01"],
                "Activity_StartTime": ["10:00:00"],
                "Activity_StartTimeZone": [zone],
            }
        )
        df = _wqx._attach_datetime_columns(df)
        assert df["Activity_StartDateTime"][0] == pd.Timestamp(utc, tz="UTC")

    def test_unknown_timezone_is_NaT(self):
        df = pd.DataFrame(
            {
                "Activity_StartDate": ["2024-01-09"],
                "Activity_StartTime": ["10:00:00"],
                "Activity_StartTimeZone": ["BOGUS"],
            }
        )
        df = _wqx._attach_datetime_columns(df)
        assert df["Activity_StartDateTime"].isna().all()

    def test_existing_datetime_column_not_overwritten(self):
        df = pd.DataFrame(
            {
                "Activity_StartDate": ["2024-01-09"],
                "Activity_StartTime": ["10:00:00"],
                "Activity_StartTimeZone": ["PST"],
                "Activity_StartDateTime": ["preexisting"],
            }
        )
        df = _wqx._attach_datetime_columns(df)
        assert df["Activity_StartDateTime"].tolist() == ["preexisting"]


class Test_to_state:
    """Tests of the shared state normalizer in ``codes.states``."""

    def test_accepts_every_encoding(self):
        from dataretrieval.codes.states import to_state

        # name (any case), postal (any case), bare FIPS, and prefixed FIPS all
        # resolve to the same canonical full name.
        for value in ("Wisconsin", "wisconsin", "WI", "wi", "55", "US:55"):
            assert to_state(value) == "Wisconsin"

    def test_converts_to_each_representation(self):
        from dataretrieval.codes.states import to_state

        assert to_state("WI", "name") == "Wisconsin"
        assert to_state("Wisconsin", "postal") == "WI"
        assert to_state("Wisconsin", "fips") == "55"
        assert to_state("Wisconsin", "fips_us") == "US:55"
        # Conversion is independent of the input encoding.
        assert to_state("55", "postal") == "WI"
        assert to_state("wi", "fips_us") == "US:55"

    def test_rejects_unrecognized_state(self):
        from dataretrieval.codes.states import to_state

        for bad in ("XX", "99", "US:99", "Wisconson"):
            with pytest.raises(ValueError, match="not a recognized US state"):
                to_state(bad)

    def test_rejects_unknown_target(self):
        from dataretrieval.codes.states import to_state

        with pytest.raises(ValueError, match="Invalid to"):
            to_state("WI", "zipcode")

    def test_resolves_an_iterable_element_wise(self):
        from dataretrieval.codes.states import to_state

        # An iterable of mixed encodings returns a list, converted element-wise.
        assert to_state(["WI", "Minnesota", "39"]) == [
            "Wisconsin",
            "Minnesota",
            "Ohio",
        ]
        assert to_state(["WI", "CA"], "fips_us") == ["US:55", "US:06"]
        # An unrecognized element fails the whole call (fail-fast).
        with pytest.raises(ValueError, match="not a recognized US state"):
            to_state(["WI", "XX"])

    def test_the_table_names_no_endpoint_parameter_of_its_own(self):
        """``to_state`` is a pure conversion with no ``state`` argument and no
        endpoint behind it, so the remedy in its rejection must not name a
        differently-named parameter that this call does not accept."""
        from dataretrieval.codes.states import to_state

        with pytest.raises(ValueError) as excinfo:
            to_state("Atlantis")
        message = str(excinfo.value)
        assert "state_name" not in message
        assert "state_code" not in message


class TestTerritories:
    """The five territories are real ANSI/FIPS entities, and every service this package
    queries has data for them.
    """

    @pytest.mark.parametrize(
        ("name", "postal", "fips"),
        [
            ("Puerto Rico", "PR", "72"),
            ("Guam", "GU", "66"),
            ("Virgin Islands", "VI", "78"),
            ("American Samoa", "AS", "60"),
            ("Northern Mariana Islands", "MP", "69"),
        ],
    )
    def test_each_territory_is_in_both_code_tables(self, name, postal, fips):
        """Each code resolves to the others. The input encodings themselves are
        :class:`Test_to_state`'s concern."""
        from dataretrieval.codes.states import to_state

        for value in (name, postal, fips):
            assert to_state(value, "name") == name
            assert to_state(value, "postal") == postal
            assert to_state(value, "fips") == fips

    def test_the_census_name_of_the_virgin_islands_is_accepted(self):
        """The table names it as the services do; the name it had before is
        still accepted as input."""
        from dataretrieval.codes.states import to_state

        assert to_state("US Virgin Islands") == "Virgin Islands"

    def test_the_ngwmn_shim_routes_a_territory_to_each_queryable(self):
        """``sites`` filters on ``state_name``, ``providers`` on ``state``."""
        from dataretrieval.codes.states import apply_state

        assert apply_state({"state": "Puerto Rico"}, to="name", into="state_name") == {
            "state_name": "Puerto Rico"
        }
        assert apply_state({"state": "Puerto Rico"}, to="postal", into="state") == {
            "state": "PR"
        }


class TestApplyStateUnrecognized:
    """The remedy for an unknown value names the endpoint's API state parameter.

    Which parameter is public differs by endpoint, so the message must be built
    where those names are known.
    """

    def test_the_remedy_names_this_endpoints_native_parameters(self):
        from dataretrieval.codes.states import apply_state

        with pytest.raises(ValueError) as excinfo:
            apply_state(
                {"state": "Atlantis"},
                to="name",
                into="state_name",
                reject=("state_code", "state_name"),
            )
        message = str(excinfo.value)
        assert "not a recognized US state" in message
        assert "Pass state_name or state_code directly instead" in message
        assert "using the API's native value" in message

    def test_an_endpoint_with_no_alternative_offers_none(self):
        """NGWMN's getters expose only the unified ``state``, so appending a remedy from
        ``into`` directed a caller to ``get_sites(state_name=...)`` (``TypeError``) or
        back to this same error."""
        from dataretrieval.codes.states import apply_state

        for into, to in (("state", "postal"), ("state_name", "name")):
            with pytest.raises(ValueError) as excinfo:
                apply_state({"state": "Atlantis"}, to=to, into=into)
            assert "instead" not in str(excinfo.value)


def test_retrying_get_maps_invalid_url(monkeypatch):
    """Direct active-service GETs do not leak raw httpx2 InvalidURL errors."""
    import httpx2

    monkeypatch.setattr(
        _querying,
        "_get",
        mock.Mock(side_effect=httpx2.InvalidURL("invalid URL")),
    )

    with pytest.raises(exceptions.URLTooLong):
        _querying._get_with_retry("https://example.invalid")


class TestFormatDatetime:
    """``format_datetime`` joins the three columns NWIS RDB splits a
    timestamp across, and is the only place the package parses a local time
    with a named zone. It is deprecated, so every call here also warns."""

    def test_joins_date_time_and_zone_into_utc(self):
        df = pd.DataFrame(
            {
                "sample_dt": ["2018-01-24", "2018-06-24"],
                "sample_tm": ["10:30", "10:30"],
                "sample_tz_cd": ["EST", "EDT"],
            }
        )

        with pytest.warns(DeprecationWarning, match=REMOVALS["utils.format_datetime"]):
            out = utils.format_datetime(df, "sample_dt", "sample_tm", "sample_tz_cd")

        assert str(out["datetime"].dt.tz) == "UTC"
        # EST is -0500 and EDT -0400, so the same wall clock is a different
        # instant in each row, which is why the zone column cannot be ignored.
        assert out["datetime"][0].hour == 15
        assert out["datetime"][1].hour == 14

    def test_the_named_replacement_gives_the_same_result(self):
        """Runs the call in the message: pandas rejects "EST" and "EDT", so a
        replacement that omits the offset mapping would raise."""
        df = pd.DataFrame(
            {
                "sample_dt": ["2018-01-24", "2018-06-24"],
                "sample_tm": ["10:30", "10:30"],
                "sample_tz_cd": ["EST", "EDT"],
            }
        )

        with pytest.warns(DeprecationWarning) as caught:
            out = utils.format_datetime(
                df.copy(), "sample_dt", "sample_tm", "sample_tz_cd"
            )
        replacement = str(caught[0].message).split("use `")[1].split("` instead")[0]
        names = {"pandas": pd, "dataretrieval": dataretrieval, "df": df}
        combined = eval(replacement, names)

        pd.testing.assert_series_equal(combined, out["datetime"], check_names=False)

    def test_warns_and_keeps_going_when_a_timestamp_will_not_parse(self):
        """An unparseable row becomes NaT rather than failing the whole frame,
        but dropping timestamps would return an incomplete frame with
        nothing to mark the gap, so it warns and names the columns to
        check."""
        df = pd.DataFrame(
            {
                # A missing date field, as an RDB row with an unrecorded
                # sample date arrives. There is no ``errors="coerce"``, so a
                # malformed *string* raises; only an absent value reaches here.
                "sample_dt": ["2018-01-24", numpy.nan],
                "sample_tm": ["10:30", "10:30"],
                "sample_tz_cd": ["EST", "EST"],
            }
        )

        with pytest.warns(UserWarning, match="incomplete dates"):
            out = utils.format_datetime(df, "sample_dt", "sample_tm", "sample_tz_cd")

        assert out["datetime"].isna().sum() == 1
        assert out["datetime"].notna().sum() == 1


def test_base_metadata_repr_names_the_type_and_url():
    """``md`` is what a user prints when a query returns something unexpected, so
    the repr has to show which metadata class it is and which URL produced it."""
    response = mock.MagicMock()
    response.url = "https://example.test/items?limit=1"
    md = utils.BaseMetadata(response)
    assert "BaseMetadata" in repr(md)
    assert "https://example.test/items?limit=1" in repr(md)
