# ADR-005 — Limitador compartido para solicitudes de embeddings

- **Estado:** Aceptado para el laboratorio P7.
- **Fecha:** 2026-11-28.

## Contexto

`MaximumConcurrency` limita cuántas invocaciones Lambda puede iniciar el Event Source
Mapping, pero no aplica una cuota de solicitudes por minuto a un proveedor. Cada PDF puede
generar varias solicitudes y otras aplicaciones podrían usar la misma cuota.

Un contador en memoria de Lambda no sirve como límite compartido: cada entorno de ejecución
tendría su propia copia y no vería las solicitudes de otros entornos.

## Decisión

El mock mantiene una fila compartida en DynamoDB (`fundamento-lab-embedding-quota`). Una
actualización condicional por revisión serializa la reserva de cada solicitud, mantiene sus
marcas de tiempo en una ventana móvil de 60 segundos y controla reservas concurrentes con
lease. Cuando se alcanza RPM, el worker espera capacidad; con `wait_for_capacity=false`, el
mock devuelve 429. La tabla se crea desde `scripts.bootstrap` y se añade al rol simulado de
Lambda con permisos `GetItem` y `PutItem`.

Cada ejecución experimental usa un `scope` independiente para aislar métricas entre
escenarios; las invocaciones Lambda de ese escenario comparten el mismo `scope`. El valor
predeterminado es `global`.

## Consecuencias y límites

- El laboratorio puede mostrar que varias invocaciones observan el mismo límite sin añadir
  Redis ni un servicio coordinador.
- La escritura condicional puede convertirse en punto de contención; guardar todas las
  marcas de tiempo hace crecer la fila. Es suficiente para esta escala de laboratorio.
- No representa un limitador de producción de alta disponibilidad ni certifica la latencia,
  rendimiento o semántica de concurrencia de AWS real.
- Para producción se deben comparar un token bucket distribuido y un servicio de cuota
  dedicado, decidir la política de fairness y medir contención/coste. No se incluye ahora.
- El vector determinista `MOCK_VECTOR` no es semántico y no se conecta a Bedrock.

## Evidencia

`docs/experiments/P7_2026-11-28.md` registra la prueba compartida de cuota, la solicitud 101
rechazada y las tres cargas por `MaximumConcurrency`.
