"""Diagnóstico solo lectura; no arranca ni modifica infraestructura."""

import json
import subprocess
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

from ingestion_lab.config import ENDPOINT_URL  # noqa: E402


def check_interpreter() -> None:
    print(f"sys.executable={sys.executable}; Python={sys.version.split()[0]}")
    if sys.version_info[:2] != (3, 12) or Path(sys.prefix) != ROOT / ".venv":
        raise RuntimeError("Use Python 3.12 en el .venv del repositorio.")


def check_health() -> dict:
    from ingestion_lab.aws_clients import validate_endpoint

    validate_endpoint(ENDPOINT_URL)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    # No redirecciones a destinos fuera de la allowlist.
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None

    opener.add_handler(NoRedirect())
    try:
        with opener.open(f"{ENDPOINT_URL.rstrip('/')}/_localstack/health", timeout=3) as response:
            health = json.load(response)
    except (OSError, ValueError) as exc:
        raise RuntimeError("LocalStack no disponible en el endpoint permitido.") from exc
    if health.get("services", {}).get("s3") not in {"running", "available"}:
        raise RuntimeError("LocalStack responde pero S3 no está disponible.")
    return health


def main() -> int:
    try:
        check_interpreter()
        try:
            import boto3
        except ImportError as exc:
            raise RuntimeError(
                "Falta boto3: ejecute .venv/bin/python -m pip install -r requirements.txt"
            ) from exc
        print(f"boto3={boto3.__version__}")
        from ingestion_lab.aws_clients import assert_localstack, validate_endpoint

        validate_endpoint(ENDPOINT_URL)
        subprocess.run(
            ["docker", "info", "--format", "Docker={{.ServerVersion}}"],
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        )
        print("Docker=disponible")
        health = check_health()
        print(
            f"LocalStack={health.get('version')} edition={health.get('edition')} "
            f"persistence={health.get('features', {}).get('persistence')}"
        )
        print(f"STS Account={assert_localstack()['Account']}")
        return 0
    except Exception as exc:
        # No imprimir excepciones SDK/subprocess: podrían reflejar configuración externa.
        safe = str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
        print(f"ERROR preflight: {safe}. Revise Docker, LocalStack y el venv.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
