# Verificación de HeraldMesh

Tres formas de comprobar que funciona, de la más rápida a la más real.

| Nivel | Orden | Qué demuestra |
| :--- | :--- | :--- |
| Unitario | `go test ./...` | Reglas de [diseno.md](diseno.md) con tiempo simulado |
| Aceptación | `go run ./test/acceptance` | A1 a A10 con la **imagen real** en Docker, varios nodos y canales falsos |
| Despliegue | `go run ./test/smoke …` | El sistema ya publicado, desde internet |

Además, `docker compose -f deploy/lab/compose.yaml up` levanta un laboratorio para probar a mano.

## 1. Principios

- **V1. Misma imagen.** Las pruebas usan la imagen que se publicará, sin modos ocultos, rutas de prueba ni variables que
  cambien su comportamiento.
- **V2. Canales falsos, protocolo real.** Un servicio `canales` atiende `api.telegram.org` y un servidor SMTP con TLS.
  Los nodos llegan a él por alias de red de Docker y confían en su certificado con `SSL_CERT_FILE`, una variable
  estándar de Go.
- **V3. Implementación independiente.** El programa de aceptación arma los sobres de `/sync` por su cuenta, siguiendo
  contratos.md, sin importar paquetes de `internal/`. Así detecta diferencias entre el código y el contrato.
- **V4. Aislamiento.** Cada escenario crea sus redes, volúmenes y contenedores con una etiqueta propia y borra solo
  esos. Los puertos del equipo son aleatorios y solo en `127.0.0.1`. No toca otros contenedores.
- **V5. Rapidez.** Los escenarios independientes corren en paralelo (4 a la vez por defecto). El total debe quedar
  cerca de 2 minutos sin contar la construcción de la imagen.
- **V6. Informe claro.** Una línea por criterio con resultado y duración, y salida distinta de 0 si algo falla. Con un
  fallo, guarda los logs de los nodos y dice dónde.

## 2. Servicio de canales falsos (`test/fakes`)

Un programa en Go, solo con la librería estándar:

- **Telegram** por HTTPS en 443: `POST /bot<token>/sendMessage`, con las respuestas reales de la API, incluidos los
  errores en JSON.
- **SMTP** en 465 (TLS) y 587 (STARTTLS), con autenticación.
- **Control y consulta** por HTTP en 8090: ver los mensajes recibidos, borrarlos y fijar el comportamiento por canal y
  credencial: `ok`, `unauthorized`, `not_found`, `rate_limited` (con espera), `server_error`, `hang` y `refuse`. Incluye
  una página simple que lista lo recibido, para el laboratorio.
- Al arrancar genera una autoridad y un certificado para `api.telegram.org` y `smtp.lab`, y los deja en un volumen que
  los nodos montan en solo lectura.

## 3. Escenarios de aceptación

| Criterio | Escenario |
| :--- | :--- |
| A1 | Dos nodos y el Worker real ejecutado en Node, con un simulador del Tunnel que aplica la regla `^/(notify\|sync\|health)$`. Se apaga un nodo y se envían 10 `POST`; todos reciben 200 o 202 y llegan. Se repite apagando el otro. |
| A2 | Tres nodos y el canal colgado para que haya 202 sin envío. Se mata al dueño (`docker kill`), se repara el canal y el mensaje llega entre 25 y 45 segundos después de la muerte. |
| A3 | Un nodo con `/data` en un `tmpfs` pequeño, lleno a propósito: `POST` da 200 y llega. Otro nodo arranca con `/data` en solo lectura: igual. |
| A4 | Dos nodos sin red entre sí, ambos con acceso al canal. Un mensaje a cada uno llega al menos una vez. Al volver la red, no queda nada pendiente y ambos coinciden en el estado. |
| A5 | Se apaga n2; en n1 se crea un cliente, se edita otro, se borra un destino y se revoca un token. n2 vuelve y en menos de 60 segundos tiene lo mismo, sin lo borrado; el token revocado da 401. |
| A6 | Un nodo con el canal en error: `POST` da 503 en 5 a 6 segundos. Se repara el canal y el mismo `POST` con la misma clave termina en 200, con un solo mensaje recibido por cada envío aceptado. |
| A7 | Sobre válido: 200. El mismo sobre otra vez: 404. Con un byte cambiado en cada campo: 404. Hora vieja: 404. Emisor inexistente: 404. Todos los 404 son idénticos. |
| A8 | `/`, `/api`, `/api/setup`, `/index.html` y variantes con `..`, `//` y mayúsculas dan 404 en el puerto 8080 y a través del Worker y del Tunnel simulado. Excepción: Cloudflare resuelve los `..` antes del Worker, así que `POST /api/../notify` le llega como `/notify` y, sin token, da 401. |
| A9 | n3 se une con n1 y n2 funcionando. Recibe clientes, tokens, destinos y rutas; acepta un `POST` con un token existente; n2 lo conoce en segundos y ningún contenedor se reinició. |
| A10 | El código usado se rechaza. El caducado se comprueba con la prueba de Go de reloj simulado, que este programa ejecuta. Se retira n3: sus peticiones a n1 y n2 dan 404, n1 y n2 siguen sincronizando y los secretos se leen con la clave nueva. |

Además de los criterios:

| Código | Escenario |
| :--- | :--- |
| X1 | Correo por TLS y por STARTTLS, con tildes en asunto y cuerpo, y varios destinatarios. |
| X2 | Credencial inválida: 422, destino fallido en el historial y reintento manual que termina en enviado tras reparar. |
| X3 | Idempotencia: misma clave y contenido, un solo envío; otro contenido, 409, en el mismo nodo y en otro. |
| X4 | Límite por token: 429 con `Retry-After`; los demás tokens no se ven afectados. |
| X5 | Reinicio con pendientes: `docker kill` y arranque; el pendiente se envía. |
| X6 | Apagado ordenado con pendientes: otro nodo los envía sin esperar 30 segundos. |
| X7 | Los logs de todos los nodos no contienen ningún token, contraseña, título, mensaje, clave ni código de invitación usados en las pruebas. |
| X8 | Conflicto: el mismo cliente editado en dos nodos sin red; al volver coinciden y el panel lista lo descartado. |

## 4. Comprobación del despliegue (`test/smoke`)

`go run ./test/smoke -url https://notifier.ejemplo.com -nodos https://n1.ejemplo.com,https://n2.ejemplo.com -token nt_…`

Comprueba, sin tocar la configuración: `/health` de cada nodo; 404 en `/`, `/api` y `/api/setup` en cada nodo y en el
Worker; 401 con un token falso; y, con `-token`, un envío real de prueba por el Worker y por cada nodo, y la repetición
con la misma clave. El token se puede pasar en `HERALDMESH_TOKEN` para que no quede en el historial de la consola.

## 5. Verificación completa en local (`scripts/verify.ps1`)

Hace en el equipo lo mismo que los cuatro trabajos del CI, para poder publicar aunque GitHub Actions no esté disponible:

| Paso | Contenido |
| :--- | :--- |
| Go | `gofmt -l .`, `go vet ./...` y `go test -race ./...` en un contenedor `golang:1.27.5`; y, sin `-race`, `go test -run TestFlood ./internal/app`, con el cuerpo de 16 MB completo |
| Panel | `npm ci`, `npm test` y `npm run build` en `web/` |
| Worker | `node --test` en `deploy/worker/` y en `test/worker-runner/` |
| Aceptación | Construye `heraldmesh:dev` y ejecuta `go run ./test/acceptance` |

- Los tres primeros corren a la vez; la aceptación, después, para que la carga del equipo no altere sus tiempos.
- Exige un árbol de Git limpio: lo probado es un commit, no unos archivos sueltos.
- Deja `dist/verificacion.json` con el commit, el ID de la imagen probada, la hora, y el resultado y la duración de cada
  paso. Un paso que no se ejecutó figura como no ejecutado, nunca como correcto.
- Sale con código distinto de 0 si algo falla o no se ejecuta.

`scripts/publish.ps1` exige que los checks del PR estén en verde. Si GitHub no pudo ejecutarlos, solo continúa con el
parámetro `-SinCI`, que además exige un `dist/verificacion.json` completo, correcto y del mismo commit que se publica. Un
check que se ejecutó y falló nunca se puede saltar.

## 6. Construir y publicar (`scripts/release.ps1` y `scripts/publish.ps1`)

- **Un solo commit.** `release.ps1` exige un árbol de Git limpio y anota el commit en `dist/release.json` y en la etiqueta
  `org.opencontainers.image.revision` de la imagen. `publish.ps1` solo publica si ese commit, el de la imagen, el de la
  verificación y la cabeza del PR son el mismo; fusiona exigiendo esa misma cabeza y pone el tag en el commit de fusión
  del PR, no en lo que haya en `main` en ese momento.
- **Artefactos completos.** `SHA256SUMS` contiene exactamente los artefactos esperados, ni uno más ni uno menos, y todas
  las sumas coinciden.
- **Notas.** Salen de `docs/notas/<versión>.md`, que forma parte del commit publicado. El título del PR es el asunto de la
  fusión y su resumen va en el tag.
- **Sin aprobación no escribe nada.** Sin `-Aprobado` solo comprueba y enseña lo que haría. No pide datos a mitad de la
  ejecución: todo lo que pueda fallar por permisos o sesión se comprueba antes de la primera escritura.
- **Reanudable.** Tras un corte se puede repetir: cada paso comprueba si ya está hecho, y si lo hecho no coincide con lo
  aprobado, se detiene.
- **Vuelta a `develop`.** Se hace en el worktree que tenga `develop`, con la guardia de Git, no en el del release.
