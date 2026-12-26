# HeraldMesh

HeraldMesh es un servicio en Go que recibe notificaciones por HTTP (`POST /notify`) con un token y las entrega a canales como correo y Telegram. Funciona como un solo binario sin CGO en uno, dos o tres nodos, sin consenso ni líder, detrás del plan gratuito de Cloudflare.

## Estado

En desarrollo inicial (esqueleto del repositorio).

## Documentación

- [Especificación](docs/especificacion.md)
- [Diseño](docs/diseno.md)
- [Contratos](docs/contratos.md)
- [Panel](docs/panel.md)
- [Verificación](docs/verificacion.md)
- [Plan](docs/plan.md)
