"""Genera PDFs sintéticos deterministas; no sube ni procesa nada en AWS/LocalStack."""

import argparse
import hashlib
import json
import sys
from pathlib import Path


def generate_documents(
    output_dir: Path, *, run_id: str, count: int, seed: str, size_bytes: int = 1024
) -> list[dict]:
    if not 1 <= count <= 10_000:
        raise ValueError("count debe estar entre 1 y 10.000")
    if not 128 <= size_bytes <= 1_048_576:
        raise ValueError("size_bytes debe estar entre 128 y 1 MiB")
    if not run_id or "/" in run_id or ".." in run_id:
        raise ValueError("run_id debe ser un identificador simple")
    output_dir.mkdir(parents=True, exist_ok=True)
    manifest = []
    for number in range(1, count + 1):
        document_id = f"load-{number:06d}"
        key = f"incoming/{run_id}/{document_id}.pdf"
        header = f"%PDF-1.4\n% synthetic seed={seed} id={document_id}\n".encode()
        footer = b"\n%%EOF\n"
        content_length = size_bytes - len(header) - len(footer)
        if content_length < 0:
            raise ValueError("size_bytes demasiado pequeño para la cabecera sintética")
        seed_bytes = hashlib.sha256(f"{seed}:{document_id}".encode()).digest()
        body = (
            header
            + (seed_bytes * ((content_length + len(seed_bytes) - 1) // len(seed_bytes)))[
                :content_length
            ]
            + footer
        )
        path = output_dir / f"{document_id}.pdf"
        path.write_bytes(body)
        manifest.append(
            {
                "document_id": document_id,
                "bucket_key": key,
                "filename": str(path),
                "size_bytes": len(body),
                "sha256": hashlib.sha256(body).hexdigest(),
                "seed": seed,
            }
        )
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--seed", required=True)
    parser.add_argument("--size-bytes", type=int, default=1024)
    args = parser.parse_args()
    try:
        manifest = generate_documents(
            args.output_dir,
            run_id=args.run_id,
            count=args.count,
            seed=args.seed,
            size_bytes=args.size_bytes,
        )
        args.manifest.parent.mkdir(parents=True, exist_ok=True)
        args.manifest.write_text(json.dumps(manifest, indent=2) + "\n")
    except Exception as exc:
        print(f"ERROR generate_docs: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(f"Generados={len(manifest)} Seed={args.seed} Manifest={args.manifest}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
