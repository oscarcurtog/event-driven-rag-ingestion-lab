# Fundamento Ingestion Lab

Lee la [spec maestra](contexto/FUNDAMENTO_INGESTION_LAB_MASTER_SPEC.md), que prevalece,
y [PLAN.md](PLAN.md) antes de cambiar código. El traspaso inicial cerró P0/P1; el usuario validó ambas y autorizó continuar fase por fase.
Informar según spec §16 y detenerse al cerrar cada fase.

- Solo LocalStack con endpoint validado y credenciales ficticias explícitas.
- No tocar repositorios de trabajo ajenos al laboratorio ni usar sus entornos virtuales.
- Los commits, push, subagentes y workflows requieren autorización explícita.
- Destrucción solo de recursos fundamento-lab-* y pasando el guard.
- No cargas por defecto; registrar resultados auténticos, incluidos SKIP y FAIL.
- Ejecutar ruff y pytest; conservar evidencia en docs/experiments/ y PLAN.md.
