"""Clientes aislados de perfiles, credenciales y proxies del usuario."""

from urllib.parse import urlsplit

import boto3
import botocore.session
from botocore.config import Config

from ingestion_lab.config import (
    ACCESS_KEY,
    ALLOWED_AUTHORITIES,
    ENDPOINT_URL,
    LOCALSTACK_ACCOUNT_ID,
    REGION,
    SECRET_KEY,
    SESSION_TOKEN,
)


class NotLocalStackError(RuntimeError):
    """Destino fuera de la allowlist del laboratorio."""


def validate_endpoint(endpoint_url: str) -> None:
    try:
        url = urlsplit(endpoint_url)
        allowed = (
            url.scheme == "http"
            and url.netloc in ALLOWED_AUTHORITIES
            and url.path in ("", "/")
            and not url.query
            and not url.fragment
        )
    except ValueError:
        allowed = False
    if not allowed:
        # No reflejar URL: podría contener credenciales.
        raise NotLocalStackError("Endpoint rechazado: use un host:puerto LocalStack permitido.")


def client(service: str, endpoint_url: str | None = None, *, region: str = REGION):
    endpoint = ENDPOINT_URL if endpoint_url is None else endpoint_url
    validate_endpoint(endpoint)
    # Session explícita evita AWS_PROFILE y la cadena de credenciales ~/.aws.
    isolated = botocore.session.Session(
        session_vars={
            "profile": (None, None, None, None),
            "config_file": (None, None, "/dev/null", None),
            "credentials_file": (None, None, "/dev/null", None),
            "csm_enabled": (None, None, False, None),
        }
    )
    session = boto3.Session(
        botocore_session=isolated,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        aws_session_token=SESSION_TOKEN,
        region_name=region,
    )
    return session.client(
        service,
        endpoint_url=endpoint,
        config=Config(
            retries={"max_attempts": 1, "mode": "standard"},
            connect_timeout=2,
            read_timeout=5,
            proxies={},
            s3={"addressing_style": "path"},
        ),
    )


def resource(service: str, endpoint_url: str | None = None, *, region: str = REGION):
    """Crea un recurso Boto3 con el mismo guard local y credenciales ficticias que client()."""
    endpoint = ENDPOINT_URL if endpoint_url is None else endpoint_url
    validate_endpoint(endpoint)
    isolated = botocore.session.Session(
        session_vars={
            "profile": (None, None, None, None),
            "config_file": (None, None, "/dev/null", None),
            "credentials_file": (None, None, "/dev/null", None),
            "csm_enabled": (None, None, False, None),
        }
    )
    session = boto3.Session(
        botocore_session=isolated,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        aws_session_token=SESSION_TOKEN,
        region_name=region,
    )
    return session.resource(
        service,
        endpoint_url=endpoint,
        config=Config(
            retries={"max_attempts": 1, "mode": "standard"},
            connect_timeout=2,
            read_timeout=5,
            proxies={},
        ),
    )


def assert_localstack() -> dict:
    identity = client("sts").get_caller_identity()
    if identity["Account"] != LOCALSTACK_ACCOUNT_ID:
        raise NotLocalStackError("Cuenta inesperada: se requiere LocalStack 000000000000.")
    return identity


def guard_resource(name: str) -> None:
    if not name.startswith("fundamento-lab-") or name == "fundamento-lab-":
        raise NotLocalStackError("refused unsafe resource")
