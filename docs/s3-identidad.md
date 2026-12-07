# Identidad S3 — P1

Salida real del 2026-11-20: [demo completa](experiments/p1-demo.txt).
LocalStack Pro 2026.10.8, región principal us-east-1, persistencia deshabilitada.

| Campo | Significado | Observación real |
|---|---|---|
| Bucket | Contenedor de objetos | `fundamento-lab-docs` |
| Key | Nombre completo dentro del bucket | `incoming/contrato_000001.pdf` |
| Prefix | Filtro textual, no directorio físico | `incoming/` |
| Filename | Nombre del archivo local, independiente de Key | `documento.pdf` |
| Size | Bytes almacenados | `139` |
| LastModified | Fecha de la escritura observada | `2026-11-20 15:08:56+00:00` |
| ETag | Identificador opaco que S3 devuelve | `"83721b9a6f5d57725e2d202a29e46beb"` |
| SHA-256 | Hash calculado sobre los bytes completos | `1c3403198affdb3b8ebacca9045298128dbe5cc975b5ecdbdc60246c1f286c6e` |

SHA-256 origen = SHA-256 descargado y comparación de bytes correcta (FT-011).
Metadatos recuperados con `head_object`: `synthetic=true`, `parseable=false`.
El principal sigue sin versionado: `get_bucket_versioning` no devolvió Status.
`VersionId` identifica una versión concreta; no equivale a hash ni está incluido en
`s3://fundamento-lab-docs/incoming/contrato_000001.pdf`.

## Dos versiones aisladas del principal

Bucket de demo: `fundamento-lab-versioning-demo`, misma key de contrato, versionado Enabled.
Cada versión se descargó explícitamente usando `get_object(VersionId=...)` y coincidió
con sus bytes de entrada.

| Bytes sintéticos | VersionId observado | SHA-256 descargado |
|---|---|---|
| SYNTHETIC version 1 | `AaH5gOWXjsUfSAXzBhd6S6_0Q65EX0yM` | `1f2752efe7009bf8def46ab9b0fc4e58b9a13c9958996d9977e39433646c6291` |
| SYNTHETIC version 2 | `AaH5gOWY3tIUa33Bi81f9yqjO2iOzeVU` | `bdf46a047c965157071eb658718022203f3e718702891bdffd5328da5135c1ce` |

Los identificadores cambiarán al repetir la demo. Los de esta tabla corresponden a
la salida guardada, anterior a la siguiente ejecución hecha por pytest.

## FT-027: multipart real

Se subieron dos partes (5 MiB de A y 13 bytes finales) y se completó una única subida,
sin carga ni gran cantidad de objetos:

```text
Bucket=fundamento-lab-docs
Key=multipart/synthetic.bin
Size=5242893
ETag="8a89a9e600d47453d5ed54308e057d34-2"
SHA-256=5d9a845932fce4a4a2beb704827acacaaaa28fefc2bd2be77c47fd96c4604033
```

Los bytes descargados coinciden con la concatenación original. El sufijo `-2` refleja
las dos partes en esta observación. La identidad de contenido usa SHA-256 propio;
ETag no es un hash SHA-256 ni se interpreta universalmente como MD5. La documentación
oficial explica que el ETag multipart no es el MD5 del objeto completo:
[AWS, integridad de objetos](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html).

## Errores e idempotencia

La demo recibió y gestionó `NoSuchKey` para `missing/not-present.pdf`.
`read_object` lanza `FileNotFoundError` descriptivo y propaga cualquier otro error.
No existe ledger ni transición a COMPLETED en P1.

`ensure_bucket` hace create directamente, admite exclusivamente `BucketAlreadyOwnedByYou`
y espera disponibilidad. Evita la carrera de comprobar ausencia y crear después.
LocalStack devolvió HTTP 200 al recrear el bucket propio; ese código no permite afirmar
si la llamada lo creó por primera vez. La prueba concurrente de dos creaciones pasó.
En AWS, el caso histórico us-east-1 puede devolver 200 y restablecer ACL; no extrapolar
este script de laboratorio a producción sin revisar ese efecto:
[AWS, BucketAlreadyOwnedByYou](https://docs.aws.amazon.com/botocore/latest/reference/services/s3/client/exceptions/BucketAlreadyOwnedByYou.html).
No se midió cambio de ACL en LocalStack.

FT-010: cliente `eu-west-1` contra el mismo endpoint dio `head_bucket=200` y
`LocationConstraint=null` (bucket us-east-1). En este emulador no hubo rechazo de región;
no demuestra el comportamiento de redirección ni autorización regional de AWS real.

El listado usa paginator. La prueba genera dos páginas de un objeto con PageSize=1;
no prueba el caso de más de 1.000 objetos, reservado a P13.
