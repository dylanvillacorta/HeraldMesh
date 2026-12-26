# Plan de la v0.0.1

| # | Entrega | Alcance (archivos) | Depende de | Estado |
| :--- | :--- | :--- | :--- | :--- |
| H0 | Esqueleto: módulo Go, comandos vacíos, `web/embed.go`, CI | raíz, `cmd/`, `web/embed.go`, `.github/` | — | completada |
| H1 | Modelo, claves, almacenamiento y configuración en memoria | `internal/model`, `keyring`, `store`, `state` | H0 | completada |
| H2 | Panel web | `web/` salvo `embed.go` | H0 | completada |
| H3a | Laboratorio, canales falsos, aceptación y comprobación del despliegue | `test/`, `deploy/lab/` | H0 | completada |
| H3b | Imagen, archivos y guía de despliegue, Worker y scripts | `Dockerfile`, `deploy/`, `scripts/`, `docs/despliegue.md` | H0 | completada |
| H4 | Canales y entrega de mensajes | `internal/channel`, `internal/delivery` | H1 | completada |
| H5 | Clúster: `/sync`, invitación, unión y rotación | `internal/cluster`, `internal/setup` | H1 | completada |
| H6 | API pública, API privada y arranque | `internal/publicapi`, `internal/adminapi`, `cmd/` | H4, H5 | completada |
| H7 | Integración: aceptación en verde y revisión del panel real | todo | H2, H3a, H3b, H6 | completada |
| H8 | Release v0.0.1 preparado, sin publicar | `release/v0.0.1` | H7 | completada |

Trabajo en paralelo: H1, H2 y H3a; después, H4, H5 y H3b.
