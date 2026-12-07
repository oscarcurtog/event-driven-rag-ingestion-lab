import pytest

from ingestion_lab.aws_clients import NotLocalStackError, assert_localstack, client
from scripts.preflight import check_health


@pytest.fixture(scope="session", autouse=True)
def localstack_available():
    try:
        check_health()
    except NotLocalStackError:
        raise
    except RuntimeError:
        pytest.skip("LocalStack no responde: integración NO verificada")
    # Una identidad errónea es FAIL, no indisponibilidad.
    assert_localstack()


@pytest.fixture
def s3():
    return client("s3")


@pytest.fixture
def sqs():
    return client("sqs")


@pytest.fixture
def dynamodb():
    return client("dynamodb")
