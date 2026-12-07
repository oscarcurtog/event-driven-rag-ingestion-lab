from unittest.mock import Mock, patch

import pytest
from botocore.exceptions import ClientError

from ingestion_lab.aws_clients import (
    NotLocalStackError,
    client,
    guard_resource,
    resource,
    validate_endpoint,
)
from ingestion_lab.s3_ops import ensure_bucket, read_object
from scripts import preflight


@pytest.mark.parametrize(
    "url",
    [
        "https://s3.amazonaws.com",
        "http://localhost:80",
        "http://localhost:4567",
        "http://localhost",
        "http://10.0.0.5:4566",
        "http://x.localhost.localstack.cloud:4566",
        "http://test:secret@localhost:4566",
        "http://localhost:4566/path",
        "http://localhost:4566?token=secret",
        "http://localhost:4566#secret",
        "http://[broken",
    ],
)
def test_ft002_rejects_before_boto3(url):
    with patch("boto3.client") as factory, patch("boto3.Session") as session:
        with pytest.raises(NotLocalStackError, match="Endpoint rechazado"):
            client("s3", url)
        factory.assert_not_called()
        session.assert_not_called()


@pytest.mark.parametrize("factory", [client, resource])
def test_resource_and_client_reject_nonlocal_endpoint(factory):
    with patch("boto3.Session") as session:
        with pytest.raises(NotLocalStackError, match="Endpoint rechazado"):
            factory("dynamodb", "https://dynamodb.us-east-1.amazonaws.com")
        session.assert_not_called()


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1", "localhost.localstack.cloud"])
def test_explicit_host_port(host):
    validate_endpoint(f"http://{host}:4566")


def test_credentials_ignore_environment_and_aws_files(monkeypatch, tmp_path):
    config = tmp_path / "config"
    credentials = tmp_path / "credentials"
    config.write_text("[profile dangerous]\nregion=eu-west-1\n")
    credentials.write_text("[dangerous]\naws_access_key_id=UNUSED\naws_secret_access_key=UNUSED\n")
    monkeypatch.setenv("AWS_PROFILE", "dangerous")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "UNUSED")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "UNUSED")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "UNUSED")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials))
    actual = client("s3")  # Construye cliente real, sin solicitudes HTTP.
    creds = actual._request_signer._credentials.get_frozen_credentials()
    assert (creds.access_key, creds.secret_key, creds.token) == ("test", "test", "test")
    assert actual.meta.region_name == "us-east-1"
    monkeypatch.setenv("AWS_PROFILE", "nonexistent-profile")
    assert client("s3")._request_signer._credentials.access_key == "test"


def test_ft008_no_mutation():
    deletion = Mock()
    with pytest.raises(NotLocalStackError, match="refused unsafe resource"):
        guard_resource("cliente-prod-bucket")
        deletion()
    deletion.assert_not_called()


def error(code):
    return ClientError({"Error": {"Code": code}}, "CreateBucket")


def test_existing_bucket_and_unexpected_errors():
    s3 = Mock()
    s3.create_bucket.side_effect = error("BucketAlreadyOwnedByYou")
    ensure_bucket(s3)
    s3.head_bucket.assert_not_called()
    s3.create_bucket.side_effect = error("AccessDenied")
    with pytest.raises(ClientError):
        ensure_bucket(s3)


def test_missing_key_is_not_success():
    s3 = Mock()
    s3.get_object.side_effect = error("NoSuchKey")
    with pytest.raises(FileNotFoundError, match="NoSuchKey"):
        read_object(s3, "fundamento-lab-docs", "missing.pdf")


def test_ft001_preflight_unavailable(capsys):
    with (
        patch.object(preflight, "check_interpreter"),
        patch.object(preflight.subprocess, "run"),
        patch.object(
            preflight.urllib.request.OpenerDirector, "open", side_effect=ConnectionRefusedError
        ),
    ):
        assert preflight.main() == 1
    output = capsys.readouterr().err
    assert "LocalStack no disponible" in output
    assert "Traceback" not in output
    assert "secret" not in output


def test_ft004_wrong_interpreter(monkeypatch, capsys):
    monkeypatch.setattr(preflight.sys, "prefix", "/outside-venv")
    assert preflight.main() == 1
    output = capsys.readouterr()
    assert "sys.executable=" in output.out
    assert "Use Python 3.12" in output.err


def test_destructive_guard_accepts_lab():
    guard_resource("fundamento-lab-docs")
