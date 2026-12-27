# HeraldMesh: reglas del proyecto (Parte II)

Complementa las reglas globales del usuario. Flujo Git con `develop`.

## Fuentes de verdad

1. [docs/especificacion.md](docs/especificacion.md): qué es el producto. Manda sobre todo lo demás.
2. [docs/diseno.md](docs/diseno.md): reglas numeradas que resuelven los huecos.
3. [docs/contratos.md](docs/contratos.md): formas exactas de API, `/sync`, archivos y costuras entre paquetes.
4. [docs/panel.md](docs/panel.md) y [docs/verificacion.md](docs/verificacion.md).
5. [docs/plan.md](docs/plan.md): backlog.

Si el código y un documento difieren, se corrige el código. Lo que ningún documento cubra se anota en *Supuestos*.

## Stack

- Go 1.27 (`toolchain go1.27.5`), sin CGO. Módulo `github.com/dylanvillacorta/heraldmesh`.
- Dependencias directas aprobadas: `modernc.org/sqlite` v1.64.0, `golang.org/x/crypto` v0.62.0 y
  `github.com/nicholas-fedor/shoutrrr` v0.27.0. Nada más: HTTP, criptografía, HKDF, X25519, logs y pruebas salen de la
  librería estándar.
- Panel: `svelte` 5.61.1, `vite` 8.4.4 y `@sveltejs/vite-plugin-svelte` 7.3.3, con npm y `package-lock.json`. Sin otras
  dependencias, tampoco de desarrollo.
- Imágenes base fijadas por digest: `golang:1.27.5-alpine`, `node:24.24.0-alpine`,
  `cloudflare/cloudflared:2026.12.2`; imagen final `scratch`.
- Toda versión nueva debe tener al menos 7 días de publicada (`min-release-age=7` en `web/.npmrc`; fecha comprobada a
  mano en Go y Docker).

## Verificación por componente

| Componente | Comandos |
| :--- | :--- |
| Go | `gofmt -l .` sin salida, `go vet ./...`, `go test ./...` |
| Panel (`web/`) | `npm ci`, `npm test`, `npm run build` |
| Worker (`deploy/worker/`) | `node --test` |
| Aceptación | `go run ./test/acceptance` (necesita Docker) |
| Todo, como en el CI | `scripts/verify.ps1` ([verificacion.md](docs/verificacion.md), sección 5) |

`go test -race` necesita CGO; se ejecuta en CI o en un contenedor de Go con `gcc`.

## Convenciones

- Código e identificadores en inglés; comentarios, textos del panel, mensajes de error de la API y documentación en
  español. Comentarios solo cuando explican un porqué; se cita la regla (`// R5`) si ayuda.
- Errores de Go envueltos con contexto (`fmt.Errorf("…: %w", err)`). Nada de `panic` en operación normal.
- Cada regla de diseno.md con lógica tiene al menos una prueba. Las pruebas no usan red externa ni esperas reales de más
  de un segundo.
- Finales de línea LF en todo el repositorio, también en Windows.

## Puertos y servicios locales

- El laboratorio usa solo `127.0.0.1`: paneles en 18081, 18082 y 18083; Worker en 18080; canales falsos en 18090.
- El equipo tiene contenedores de otros proyectos: no se detienen, borran ni reinician. Solo se tocan recursos de
  Docker con la etiqueta `heraldmesh` o el proyecto de Compose `heraldmesh-lab`. Nunca `docker system prune`.

## Producción y release

- Nada escribe en producción sin aprobación (G1): `main`, tags, GitHub Release, `ghcr.io/dylanvillacorta/heraldmesh` y
  cualquier orden de `wrangler deploy` o `cloudflared tunnel create`.
- Artefactos del release, en `dist/` (ignorado por Git): binarios `linux/amd64` y `linux/arm64` en `.tar.gz`, paquete de
  despliegue en `.zip`, `SHA256SUMS` e imagen multiarquitectura cargada en el Docker local.
- `scripts/verify.ps1` comprueba el commit completo; `scripts/release.ps1` construye los artefactos; `scripts/publish.ps1` publica y solo se ejecuta tras la aprobación.
