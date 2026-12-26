# HeraldMesh

HeraldMesh es un servicio en Go que recibe notificaciones por HTTP (`POST /notify`) con un token y las entrega a canales como correo y Telegram. Funciona como un solo binario sin CGO en uno, dos o tres nodos, sin consenso ni líder, detrás del plan gratuito de Cloudflare.

## Empezar

- **Desplegar:** sigue la [guía de despliegue](docs/despliegue.md).
- **Comprobar que todo funciona:** `scripts/verify.ps1` ejecuta todas las pruebas y los escenarios de aceptación contra
  la imagen real, con canales falsos. Necesita Docker, Go y Node.
- **Probarlo en este equipo:** `deploy/lab/` levanta tres nodos con canales falsos
  ([verificación](docs/verificacion.md)).

## Documentación

- [Notas de la v0.0.1](docs/notas/v0.0.1.md)
- [Especificación](docs/especificacion.md)
- [Diseño](docs/diseno.md)
- [Contratos](docs/contratos.md)
- [Panel](docs/panel.md)
- [Verificación](docs/verificacion.md)
- [Plan](docs/plan.md)
