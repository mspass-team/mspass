"""Offline S3 worker lifecycle tests; no AWS credentials or network are used."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from botocore.config import Config
from botocore import UNSIGNED

import mspasspy.io.s3client as s3


@pytest.fixture(autouse=True)
def offline_clients(monkeypatch):
    monkeypatch.setenv("ES_OAUTH2__REFRESH_TOKEN", "synthetic-refresh")
    monkeypatch.delenv("ES_OAUTH2__ACCESS_TOKEN", raising=False)
    s3.fetch_s3_client.cache_clear()
    monkeypatch.setattr(
        s3.boto3, "Session", Mock(side_effect=AssertionError("unmocked Session"))
    )
    monkeypatch.setattr(
        s3.boto3, "client", Mock(side_effect=AssertionError("unmocked client"))
    )
    monkeypatch.setattr(
        s3, "EarthScopeClient", Mock(side_effect=AssertionError("unmocked SDK"))
    )
    yield
    s3.fetch_s3_client.cache_clear()


def test_serial_default_session_cached(monkeypatch):
    session = Mock()
    factory = Mock(return_value=session)
    monkeypatch.setattr(s3.boto3, "Session", factory)
    assert s3.fetch_s3_client(parallel=False) is session.client.return_value
    assert s3.fetch_s3_client(parallel=False) is session.client.return_value
    factory.assert_called_once_with()
    session.client.assert_called_once()
    args, kwargs = session.client.call_args
    assert args == ("s3",)
    assert kwargs["config"].request_checksum_calculation == "when_required"
    assert kwargs["config"].response_checksum_validation == "when_required"


def test_serial_custom_session_and_config():
    session = Mock()
    config = Config(region_name="us-west-2")
    first = s3.fetch_s3_client(False, session, config)
    assert s3.fetch_s3_client(False, session, config) is first
    session.client.assert_called_once_with("s3", config=config)
    alternate = Mock()
    assert s3.fetch_s3_client(False, alternate, config) is alternate.client.return_value
    alternate.client.assert_called_once_with("s3", config=config)


def test_parallel_looks_up_current_worker_and_registration(monkeypatch):
    first, second, replacement = Mock(), Mock(), Mock()
    workers = [
        SimpleNamespace(data={"earthscope_s3client": first}),
        SimpleNamespace(data={"earthscope_s3client": second}),
    ]
    get_worker = Mock(side_effect=workers)
    monkeypatch.setattr(s3, "get_worker", get_worker)
    assert s3.fetch_s3_client() is first
    assert s3.fetch_s3_client() is second
    monkeypatch.setattr(s3, "get_worker", lambda: workers[1])
    workers[1].data["earthscope_s3client"] = replacement
    assert s3.fetch_s3_client() is replacement
    workers[1].data["custom"] = first
    # Ignored serial parameters need not be hashable in worker mode.
    assert (
        s3.fetch_s3_client(session={}, session_config={}, worker_data_key="custom")
        is first
    )


def test_parallel_errors_include_cause_and_key(monkeypatch):
    failure = RuntimeError("outside worker")
    monkeypatch.setattr(s3, "get_worker", Mock(side_effect=failure))
    with pytest.raises(ValueError, match="Dask worker context") as error:
        s3.fetch_s3_client()
    assert error.value.__cause__ is failure
    monkeypatch.setattr(s3, "get_worker", lambda: SimpleNamespace(data={}))
    with pytest.raises(ValueError, match="name=missing") as error:
        s3.fetch_s3_client(worker_data_key="missing")
    assert isinstance(error.value.__cause__, KeyError)


@pytest.mark.parametrize("plugin_type", [s3.AnonymousS3Worker, s3.StockS3Worker])
def test_standard_plugin_configuration_and_lifecycle(monkeypatch, plugin_type):
    client = Mock()
    factory = Mock(return_value=client)
    monkeypatch.setattr(s3.boto3, "client", factory)
    plugin = plugin_type(key="custom", region="us-west-1")
    worker = SimpleNamespace(data={"unrelated": object()})
    plugin.teardown(worker)
    plugin.setup(worker)
    assert worker.data["custom"] is client
    args, kwargs = factory.call_args
    assert args == ("s3",)
    assert kwargs["region_name"] == "us-west-1"
    if plugin_type is s3.AnonymousS3Worker:
        assert kwargs["config"].signature_version is UNSIGNED
    else:
        assert "config" not in kwargs
    plugin.teardown(worker)
    plugin.teardown(worker)
    client.close.assert_called_once_with()
    assert "custom" not in worker.data
    assert "unrelated" in worker.data


class RejectWrites(dict):
    def __setitem__(self, key, value):
        raise RuntimeError("registration failed")


@pytest.mark.parametrize("plugin_type", [s3.AnonymousS3Worker, s3.StockS3Worker])
def test_standard_plugin_setup_failures(monkeypatch, plugin_type):
    plugin = plugin_type()
    worker = SimpleNamespace(data=RejectWrites())
    client = Mock()
    factory = Mock(return_value=client)
    monkeypatch.setattr(s3.boto3, "client", factory)
    with pytest.raises(RuntimeError, match="registration failed"):
        plugin.setup(worker)
    client.close.assert_called_once_with()
    plugin.teardown(worker)
    factory.side_effect = RuntimeError("creation failed")
    with pytest.raises(RuntimeError, match="creation failed"):
        plugin.setup(worker)
    plugin.teardown(worker)


def earthscope_mocks(monkeypatch):
    from earthscope_sdk.client.user.models import AwsTemporaryCredentials

    sdk = Mock()
    sdk.user.get_aws_credentials.return_value = AwsTemporaryCredentials(
        aws_access_key_id="synthetic-key",
        aws_secret_access_key="synthetic-secret",
        aws_session_token="synthetic-session",
        expiration=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    factory = Mock(return_value=sdk)
    monkeypatch.setattr(s3, "EarthScopeClient", factory)
    session_factory = Mock()
    monkeypatch.setattr(s3.boto3, "Session", session_factory)
    return sdk, session_factory


def test_earthscope_snapshot_serializes_to_multiple_workers(monkeypatch):
    import cloudpickle

    sdk, session_factory = earthscope_mocks(monkeypatch)
    plugin = s3.EarthscopeS3Worker(key="custom")
    payload = cloudpickle.dumps(plugin)
    assert b"synthetic-refresh" not in payload
    for _ in range(2):
        copy = cloudpickle.loads(payload)
        worker = SimpleNamespace(data={})
        copy.teardown(worker)
        copy.setup(worker)
        session_factory.assert_called_with(
            aws_access_key_id="synthetic-key",
            aws_secret_access_key="synthetic-secret",
            aws_session_token="synthetic-session",
        )
        client = worker.data["custom"]
        client.reset_mock()
        copy.teardown(worker)
        copy.teardown(worker)
        client.close.assert_called_once_with()
        assert not worker.data
    sdk.user.get_aws_credentials.assert_called_once_with(role="s3-miniseed", force=True)
    sdk.close.assert_called_once_with()


def test_earthscope_grant_failure_closes_driver_sdk(monkeypatch):
    sdk, session_factory = earthscope_mocks(monkeypatch)
    sdk.user.get_aws_credentials.side_effect = RuntimeError("grant failed")
    with pytest.raises(RuntimeError, match="grant failed"):
        s3.EarthscopeS3Worker()
    sdk.close.assert_called_once_with()
    session_factory.assert_not_called()


@pytest.mark.parametrize("stage", ["client", "registration", "close"])
def test_earthscope_worker_releases_resources_on_failure(monkeypatch, stage):
    _, factory = earthscope_mocks(monkeypatch)
    plugin = s3.EarthscopeS3Worker()
    worker = SimpleNamespace(data=RejectWrites() if stage == "registration" else {})
    client = factory.return_value.client.return_value
    if stage == "client":
        factory.return_value.client.side_effect = RuntimeError("failed")
    elif stage == "close":
        client.close.side_effect = RuntimeError("failed")

    with pytest.raises(RuntimeError, match="failed"):
        plugin.setup(worker)
        plugin.teardown(worker)

    if stage == "client":
        client.close.assert_not_called()
    else:
        client.close.assert_called_once_with()
    plugin.teardown(worker)
    assert not worker.data


@pytest.mark.parametrize(
    "plugin_type", [s3.AnonymousS3Worker, s3.StockS3Worker, s3.EarthscopeS3Worker]
)
def test_teardown_preserves_replacement_client(monkeypatch, plugin_type):
    if plugin_type is s3.EarthscopeS3Worker:
        _, factory = earthscope_mocks(monkeypatch)
        client = factory.return_value.client.return_value
    else:
        client = Mock()
        monkeypatch.setattr(s3.boto3, "client", Mock(return_value=client))
    plugin = plugin_type()
    worker = SimpleNamespace(data={})
    plugin.setup(worker)
    replacement = Mock()
    worker.data[plugin.worker_key] = replacement
    plugin.teardown(worker)
    assert worker.data[plugin.worker_key] is replacement
    replacement.close.assert_not_called()
    client.close.assert_called_once_with()


def test_earthscope_expiry_rejects_requests_and_late_workers(monkeypatch):
    from boto3.session import Session

    sdk, _ = earthscope_mocks(monkeypatch)
    monkeypatch.setattr(s3.boto3, "Session", Session)
    original = s3.EarthscopeS3Worker()
    worker = SimpleNamespace(data={})
    original.setup(worker)
    client = worker.data[original.worker_key]
    params = {"Bucket": "synthetic-seismic-data", "Key": "waveform.mseed"}
    assert client.generate_presigned_url("get_object", Params=params)
    original.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    with pytest.raises(RuntimeError, match="re-register"):
        client.generate_presigned_url("get_object", Params=params)
    with pytest.raises(RuntimeError, match="re-register"):
        original.setup(SimpleNamespace(data={}))
    original.teardown(worker)
    replacement = s3.EarthscopeS3Worker()
    replacement.setup(worker)
    assert replacement.expires_at > original.expires_at
    assert sdk.user.get_aws_credentials.call_count == 2
    replacement.teardown(worker)


def test_serial_client_reads_existing_miniseed_via_stubbed_s3(monkeypatch):
    from io import BytesIO
    from pathlib import Path

    import boto3
    import numpy as np
    from botocore.response import StreamingBody
    from botocore.stub import Stubber
    from obspy import read

    payload = (Path(__file__).parents[1] / "data" / "3channels.mseed").read_bytes()
    expected = read(BytesIO(payload), format="MSEED")
    # Explicit test credentials keep boto3 away from the credential-provider chain.
    session = boto3.session.Session(
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1",
    )
    client = s3.fetch_s3_client(False, session)
    with Stubber(client) as stubber:
        stubber.add_response(
            "get_object",
            {
                "Body": StreamingBody(BytesIO(payload), len(payload)),
                "ContentLength": len(payload),
            },
            {"Bucket": "test-waveforms", "Key": "3channels.mseed"},
        )
        response = s3.fetch_s3_client(False, session).get_object(
            Bucket="test-waveforms", Key="3channels.mseed"
        )
        actual = read(BytesIO(response["Body"].read()), format="MSEED")
        stubber.assert_no_pending_responses()
    client.close()
    assert len(actual) == len(expected) == 3
    for result, reference in zip(actual, expected):
        assert result.stats == reference.stats
        np.testing.assert_array_equal(result.data, reference.data)


def test_explicit_refresh_token_ignores_cached_access_token(monkeypatch, tmp_path):
    from earthscope_sdk.config import settings

    profile = tmp_path / "default"
    profile.mkdir()
    (profile / "tokens.json").write_text('{"access_token": "stale-on-disk"}')
    monkeypatch.setattr(settings, "_LOCAL_APP_DIR", tmp_path)
    earthscope_mocks(monkeypatch)
    s3.EarthscopeS3Worker()
    resolved = s3.EarthScopeClient.call_args.kwargs["settings"]
    assert resolved.oauth2.refresh_token.get_secret_value() == "synthetic-refresh"
    assert resolved.oauth2.access_token is None


def test_driver_reads_rotated_tokens_from_named_profile(monkeypatch, tmp_path):
    from earthscope_sdk.config import settings

    monkeypatch.delenv("ES_OAUTH2__REFRESH_TOKEN")
    monkeypatch.chdir(tmp_path)
    profile = tmp_path / "science"
    profile.mkdir()
    (tmp_path / "config.toml").write_text(
        '[profile.science.oauth2]\nclient_id = "synthetic-public-client"\n'
    )
    tokens = profile / "tokens.json"
    monkeypatch.setattr(settings, "_LOCAL_APP_DIR", tmp_path)
    earthscope_mocks(monkeypatch)
    for token in ("original", "rotated"):
        tokens.write_text('{"refresh_token": "' + token + '"}')
        s3.EarthscopeS3Worker(profile_name="science")
        resolved = s3.EarthScopeClient.call_args.kwargs["settings"]
        assert resolved.oauth2.client_id == "synthetic-public-client"
        assert resolved.oauth2.refresh_token.get_secret_value() == token


def test_missing_refresh_token_fails_before_worker_setup(monkeypatch, tmp_path):
    from earthscope_sdk.config import settings

    monkeypatch.delenv("ES_OAUTH2__REFRESH_TOKEN")
    monkeypatch.setattr(settings, "_LOCAL_APP_DIR", tmp_path)
    monkeypatch.chdir(tmp_path)
    with pytest.raises(RuntimeError, match="No EarthScope refresh token found"):
        s3.EarthscopeS3Worker()
    s3.EarthScopeClient.assert_not_called()


def test_driver_reuses_rotated_environment_token_without_mixing_identities(
    monkeypatch, tmp_path
):
    from earthscope_sdk.config.models import Tokens
    from earthscope_sdk.config import settings

    monkeypatch.setattr(s3, "_earthscope_env_identity", None)
    monkeypatch.setattr(s3, "_earthscope_env_tokens", None)
    monkeypatch.setattr(settings, "_LOCAL_APP_DIR", tmp_path)
    sdk, _ = earthscope_mocks(monkeypatch)
    grant = sdk.user.get_aws_credentials.return_value
    used = []

    def acquire(**kwargs):
        resolved = s3.EarthScopeClient.call_args.kwargs["settings"]
        token = resolved.oauth2.refresh_token.get_secret_value()
        used.append(token)
        if len(used) == 1:
            resolved.write_tokens(Tokens(refresh_token="rotated-first-token"))
        return grant

    sdk.user.get_aws_credentials.side_effect = acquire
    s3.EarthscopeS3Worker(key="first-network")
    s3.EarthscopeS3Worker(key="second-network")
    monkeypatch.setenv("ES_OAUTH2__REFRESH_TOKEN", "new-identity")
    s3.EarthscopeS3Worker(key="third-network")
    assert used == ["synthetic-refresh", "rotated-first-token", "new-identity"]
    assert not list(tmp_path.iterdir())


def test_snapshot_does_not_reuse_closed_serial_cached_client(monkeypatch):
    _, factory = earthscope_mocks(monkeypatch)
    session = factory.return_value
    closed = s3.fetch_s3_client(False, session)
    closed.close()
    fresh = Mock()
    session.client.return_value = fresh
    plugin = s3.EarthscopeS3Worker()
    worker = SimpleNamespace(data={})
    plugin.setup(worker)
    assert worker.data[plugin.worker_key] is fresh
    plugin.teardown(worker)
    fresh.close.assert_called_once_with()
