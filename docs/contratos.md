# Contratos de HeraldMesh v0.0.1

Formas exactas que comparten el servicio, el panel y las pruebas. Las reglas están en [diseno.md](diseno.md).

Convenciones: JSON en UTF-8; fechas en RFC 3339 UTC con milisegundos (`2026-12-26T14:05:09.123Z`), salvo donde se
indique; un valor ausente es `null`, nunca se omite el campo; las listas vacías son `[]`.

## 1. API pública (8080)

### `POST /notify`

Respuestas con cuerpo `application/json`:

| Código | Cuerpo |
| :--- | :--- |
| 200 | `{"id":"…","idempotency_key":"…","status":"sent","sent":2,"failed":0,"pending":0}` |
| 202 | Igual, con `"status":"accepted"` |
| 422 por rechazo | Igual, con `"status":"failed"` (ninguno enviado) o `"partial"` |
| 503 por falta de garantía | Igual, con `"status":"pending"` y cabecera `Retry-After: 5` |
| Resto | `{"error":"<código>","message":"<texto en español>"}` |

Códigos de `error`: `invalid_json`, `invalid_message`, `invalid_idempotency_key`, `body_too_large`, `unauthorized`,
`rate_limited`, `idempotency_conflict`, `no_destinations`, `queue_full`, `unavailable`.

`401` lleva `WWW-Authenticate: Bearer`. `429` lleva `Retry-After`. Otro método en `/notify`: 405.

### `GET /health`

`200` con cuerpo `ok` en `text/plain`, siempre que el proceso atienda.

### `POST /sync`

Ver la sección 3. Éxito: 200 con un sobre. Cualquier rechazo: 404 sin cuerpo.

Cualquier otra ruta del puerto 8080: 404 sin cuerpo.

## 2. API privada (8081)

Errores: `{"error":{"code":"…","message":"<texto en español>","field":"<campo o null>"}}`.

| Código HTTP | `code` |
| :--- | :--- |
| 400 | `invalid_json` |
| 401 | `unauthorized`, `invalid_credentials`, `invalid_setup_code` |
| 403 | `bad_origin` |
| 404 | `not_found` |
| 409 | `already_configured`, `duplicate`, `cannot_remove_self`, `nothing_to_retry`, `node_exists`, `public_url_required`, `read_only` |
| 422 | `validation` (con `field`), `invalid_invite`, `join_failed` |
| 429 | `rate_limited` (con `Retry-After`) |
| 500 / 507 | `internal` / `storage_failed` |

Sin sesión, todo `/api` responde 401 salvo `GET /api/setup`, `POST /api/setup` y `POST /api/login`. Un nodo sin
configurar responde 409 `not_configured` en el resto. Cualquier ruta desconocida de `/api` es 404 en JSON. Fuera de
`/api`, una ruta sin archivo devuelve el `index.html` del panel.

### 2.1 Asistente y sesión

- `GET /api/setup` → `{"configured":false}`
- `POST /api/setup` para crear:
  `{"code":"ABCD-EFGH","mode":"create","username":"dylan","password":"…","node_id":"n1","url":"https://n1.ejemplo.com"}`
  (`url` puede ser `null`) → 201
  `{"node_id":"n1","username":"dylan","key_file":{"name":"heraldmesh-n1-cluster.key","content":"…"}}` y cookie de
  sesión. `content` es el contenido exacto de `/data/cluster.key`; solo se entrega aquí.
- `POST /api/setup` para unirse: `{"code":"ABCD-EFGH","mode":"join","invite":"hm1_…"}` → 200
  `{"node_id":"n2","nodes":["n1","n2"]}`. Sin sesión: se entra con el usuario del clúster.
- `POST /api/login`: `{"username":"…","password":"…"}` → 200 `{"username":"…","node_id":"n1"}` y cookie.
- `GET /api/session` → 200 `{"username":"…","node_id":"n1"}`
- `POST /api/logout` → 204 y cookie borrada.

### 2.2 Clientes y tokens

Cliente:

```json
{"id":"cl_…","name":"Servidores","enabled":true,"updated_at":"…","updated_by":"n1",
 "tokens":[{"id":"tk_…","client_id":"cl_…","prefix":"nt_AbCd","rate_limit":60,"enabled":true,
            "updated_at":"…","updated_by":"n1"}]}
```

- `GET /api/clients` → `{"clients":[…]}`, por nombre. `GET /api/clients/{id}` → cliente.
- `POST /api/clients` `{"name":"…"}` → 201 cliente. Nombre de 1 a 80 caracteres.
- `PATCH /api/clients/{id}` `{"name"?,"enabled"?}` → 200 cliente.
- `DELETE /api/clients/{id}` → 204.
- `GET /api/clients/{id}/tokens` → `{"tokens":[…]}`
- `POST /api/clients/{id}/tokens` `{"rate_limit"?}` → 201 `{"token":{…},"secret":"nt_…"}`. `secret` es `nt_` y 32 bytes
  en base64url sin relleno (43 caracteres); solo se entrega aquí. `prefix` son sus primeros 7 caracteres.
- `PATCH /api/clients/{id}/tokens/{token_id}` `{"rate_limit"?,"enabled"?}` → 200 token.
- `DELETE /api/clients/{id}/tokens/{token_id}` → 204. Revoca.

### 2.3 Destinos

```json
{"id":"ds_…","name":"Guardia","type":"telegram","enabled":true,"updated_at":"…","updated_by":"n1",
 "config":{"chat_id":"-1001234"},"secrets":{"bot_token":{"set":true,"hint":"x9Zk"}}}
```

| Tipo | `config` | `secrets` |
| :--- | :--- | :--- |
| `telegram` | `chat_id`: número, `@canal` o `<chat>:<tema>` | `bot_token` (obligatorio) |
| `email` | `host`, `port` (1–65535), `security` (`tls`, `starttls` o `none`), `username` (o `""`), `from`, `from_name` (o `""`), `to` (lista de 1 a 20) | `password` (`hint` siempre `null`) |

- `security`: `tls` es TLS desde el inicio (465); `starttls` exige STARTTLS (587); `none`, sin cifrado y sin
  credenciales salvo en `localhost`.
- `GET /api/destinations` → `{"destinations":[…]}`. `GET /api/destinations/{id}` → destino.
- `POST /api/destinations` `{"name","type","config":{…},"secrets":{"bot_token":"…"}}` → 201 destino.
- `PATCH /api/destinations/{id}` `{"name"?,"enabled"?,"config"?,"secrets"?}` → 200. `config`, si viene, va completo. El
  tipo no cambia.
- `DELETE /api/destinations/{id}` → 204.
- `POST /api/destinations/{id}/test` → 200 `{"ok":true,"duration_ms":212,"error":null,"kind":null}` o
  `{"ok":false,"duration_ms":90,"error":"…","kind":"temporary"}` (`permanent` si es definitivo).

### 2.4 Rutas

`{"id":"rt_…","token_id":"tk_…","category":"alertas","destination_id":"ds_…"}`. La categoría vacía es la ruta por
defecto.

- `GET /api/routes` → `{"routes":[…]}`
- `PUT /api/routes` `{"token_id":"…","category":"alertas","destination_ids":["ds_…"]}` → 200 `{"routes":[…]}` de esa
  pareja. Deja exactamente esos destinos: crea los que faltan y borra los que sobran. Lista vacía: quita la categoría.
- `DELETE /api/routes/{id}` → 204.

Categoría: hasta 64 caracteres, sin espacios al inicio ni al final; distingue mayúsculas.

### 2.5 Mensajes

```json
{"id":"…","created_at":"…","expires_at":"…","token_id":"tk_…","token_prefix":"nt_AbCd","client_id":"cl_…",
 "client_name":"Servidores","category":"alertas","title":"Backup","status":"pending","owner":"n1","turn":0,
 "deliveries":[{"destination_id":"ds_…","destination_name":"Guardia","type":"telegram","status":"pending",
                "attempts":2,"next_at":"…","last_error":"…","updated_at":"…"}]}
```

Estado del mensaje: `pending` si queda algo pendiente; si no, `sent`, `partial` o `failed`. Estado de entrega:
`pending`, `sent`, `failed`.

- `GET /api/messages?status=&client_id=&destination_id=&category=&before=&limit=` → `{"messages":[…],"next":"…"}`, del
  más nuevo al más viejo. `limit` de 1 a 200, 50 por defecto. `next` se pasa en `before`; `null` si no hay más.
- `GET /api/messages/{id}` → mensaje más `"message":"<texto>"`.
- `POST /api/messages/{id}/retry` → 202 mensaje. Si no hay destinos fallidos, 409 `nothing_to_retry`.

### 2.6 Clúster

`GET /api/cluster`:

```json
{"self":"n1","epoch":1,"key_id":"…","state":"ok",
 "nodes":[{"id":"n1","url":"https://…","enabled":true,"self":true,"status":"ok","last_ok_at":null,"last_error":null,
           "clock_skew_ms":0,"config_in_sync":true}],
 "invites":[{"node_id":"n3","url":"https://…","expires_at":"…"}],
 "conflicts":[{"id":"…","kind":"client","record_id":"cl_…","name":"Servidores","winner_node":"n2","winner_version":3,
               "loser_node":"n1","loser_version":3,"discarded":{"name":"Servidores A"},"detected_at":"…"}],
 "warnings":[{"code":"clock_skew","severity":"warning","node_id":"n2","message":"…"}],
 "rotation":{"epoch":2,"pending":["n3"],"failed":[]},
 "queue":{"owned":0,"copies":0,"capacity":10000},
 "disk":{"ok":true,"read_only":false,"error":null},
 "settings":{"history_days":30}}
```

`state`: `ok`, `removed` (N15) o `disabled` (N16). `status` del nodo: `ok`, `unreachable`, `unauthorized` (N17) o
`unknown`. `rotation` es `null` si no hay ninguna en curso ni con fallos. `severity`: `warning` o `critical`. Códigos de
aviso: `clock_skew`, `node_unauthorized`, `node_unreachable`, `disk_error`, `read_only`, `rejoin_required`, `removed`,
`no_public_url`.

- `POST /api/cluster/nodes` `{"id":"n2","url":"https://…","rejoin":false}` → 201
  `{"node_id":"n2","url":"…","code":"hm1_…","expires_at":"…"}`
- `PATCH /api/cluster/nodes/{id}` `{"url"?,"enabled"?}` → 200 nodo. También sobre el nodo propio.
- `DELETE /api/cluster/nodes/{id}` → 200 `{"rotation":{…}}`
- `DELETE /api/cluster/invites/{node_id}` → 204
- `DELETE /api/cluster/conflicts/{id}` → 204
- `POST /api/cluster/rejoin` `{"invite":"hm1_…"}` → 200 `{"node_id":"n3","nodes":[…]}`
- `PUT /api/cluster/settings` `{"history_days":30}` → 200 `{"history_days":30}`

## 3. Protocolo `/sync`

### 3.1 Derivaciones

HKDF-SHA256 con sal vacía y salida de 32 bytes. `K` es la clave del clúster (32 bytes).

| Uso | Material | `info` |
| :--- | :--- | :--- |
| Sobre del nodo `X` | `K` | `heraldmesh/v1/sync/X` |
| Almacenamiento | `K` | `heraldmesh/v1/storage` |
| Invitación | secreto de 32 bytes del código | `heraldmesh/v1/join` |
| Envoltorio en `key_rotate` | X25519(privada de quien rota, pública de quien recibe) | `heraldmesh/v1/rotate/<emisor>/<receptor>/<época>` |

`key_id` = los primeros 16 caracteres hexadecimales de SHA-256(`heraldmesh/v1/key-id` ‖ `K`). Para `join`, `key_id` es
`join:` y los primeros 32 caracteres hexadecimales de SHA-256(secreto).

### 3.2 Sobre

```json
{"v":1,"key_id":"…","from":"n1","to":"n2","ts":1798295014464,"id":"<32 hex>","nonce":"<base64>","data":"<base64>"}
```

- `ts`: milisegundos desde 1970. Base64 estándar con relleno.
- Datos asociados, unidos con `\n`: `heraldmesh-sync`, `1`, `req` o `res`, `key_id`, `from`, `to`, `ts` en decimal, `id`.
- La respuesta invierte `from` y `to`, usa la clave del nodo que responde, su propia hora y el mismo `id`.
- En `join`, `from` es `join`, `to` es el nodo que invita (su ID va en el código) y ambos sentidos usan la clave de
  invitación.

Código de invitación: `hm1_` + base64url sin relleno del JSON `{"u":"<url>","i":"<nodo que invita>","n":"<nombre
asignado>","s":"<secreto en base64url sin relleno>"}`.

### 3.3 Contenido

Petición: `{"op":"<operación>","body":{…}}`. Respuesta: `{"ok":true,"body":{…}}` o `{"ok":false,"error":"<código>"}`.

**Registro** (`record`):
`{"kind":"client","id":"…","version":3,"node_id":"n1","updated_at":"…","deleted":false,"lineage":[[1,"n1"],[2,"n2"],[3,"n1"]],"data":{…}}`.
`kind`: `node`, `client`, `token`, `destination`, `route`, `admin`. `data` usa los campos de la tabla; en destinos,
`config` y `secrets` van legibles dentro del sobre, y cada nodo los cifra con su clave de almacenamiento.

| Operación | Petición (`body`) | Respuesta (`body`) |
| :--- | :--- | :--- |
| `join` | `{"public_key":"<base64>"}` | `{"node_id","url","epoch","rotated_by","key":"<base64>","records":[…]}` |
| `key_rotate` | `{"epoch","rotated_by","wrapped":{"nonce","data"},"records":[…nodos…]}` | `{"epoch","rotated_by"}` vigentes tras procesarla; o error `key_not_adopted` si aún no puede adoptarla sin perder datos (N14): quien rota lo reintenta |
| `config_push` | `{"records":[…]}` | `{"records":[…]}`: los propios que ganaron a los recibidos |
| `config_digest` | `{"entries":[{"kind","id","version","node_id","deleted"}]}` | `{"records":[…],"want":[{"kind","id"}]}`; quien pregunta responde a `want` con `config_push` |
| `msg_put` | `{"message":{…}}` | `{"stored":true}` o error `conflict`, `full`, `disabled`, `stale` |
| `msg_lease` | `{"items":[{"id","turn"}]}` | `{"unknown":["…"],"stale":[{"id","turn","owner"}]}` |
| `msg_done` | `{"id","turn","deliveries":[{…}]}` | `{}` |
| `msg_state` | `{"ids":["…"]}` | `{"messages":[{"id","turn","owner","deliveries":[{…}]}]}`; omite los desconocidos |

El envoltorio de `key_rotate` es AES-256-GCM sobre los 32 bytes de la clave nueva, con datos asociados
`heraldmesh-rotate\n1\n<emisor>\n<receptor>\n<época>`.

**Mensaje** en `msg_put`:

```json
{"id":"…","token_id":"tk_…","idempotency_key":"…","body_hash":"<hex>","title":"…","message":"…","category":"…",
 "created_at":"…","expires_at":"…","owner":"n1","turn":0,
 "deliveries":[{"destination_id":"ds_…","status":"pending","attempts":0,"next_at":"…","last_error":null,
                "tried_by":["n1"],"updated_at":"…"}]}
```

ID del mensaje: los primeros 32 caracteres hexadecimales de SHA-256(`heraldmesh/v1/message` ‖ 0x00 ‖ `token_id` ‖ 0x00 ‖
`idempotency_key`). `body_hash`: SHA-256 en hexadecimal de SHA-256(título) ‖ SHA-256(mensaje) ‖ SHA-256(categoría), cada
uno como 32 bytes; un campo ausente cuenta como texto vacío.

## 4. Archivos en `/data`

- `heraldmesh.db` (más `-wal` y `-shm`).
- `cluster.key`: `{"format":1,"epoch":1,"rotated_by":"n1","key":"<base64>","previous":"<base64 o null>"}`.
  Mientras haya clave anterior incluye también `previous_adopted_at`, la hora en que dejó de ser la actual (N14).

## 5. Línea de comandos

- `heraldmesh` o `heraldmesh serve [-public :8080] [-admin 127.0.0.1:8081] [-data ./data]`. En la imagen:
  `-admin 0.0.0.0:8081 -data /data`.
- `heraldmesh health [-url http://127.0.0.1:8080/health]`: sale con 0 si responde 200. Lo usa el `HEALTHCHECK`.
- `heraldmesh version`: imprime la versión.

El código inicial aparece en el log en una línea JSON con `"msg":"codigo de configuracion"` y el campo `setup_code`.

## 6. Costuras entre paquetes de Go

| Paquete | Ofrece | No conoce |
| :--- | :--- | :--- |
| `internal/model` | Tipos compartidos: registro, tipos de datos, mensaje, entrega, ID, validaciones de N2 y R12 | Todo lo demás |
| `internal/keyring` | Clave actual y anterior, derivaciones, sobres de almacenamiento, `cluster.key` | HTTP, SQLite |
| `internal/store` | SQLite, migraciones, lectura y escritura de registros, mensajes y tablas locales, modo degradado | HTTP, clúster |
| `internal/state` | Copia en memoria de la configuración, ediciones (R3, R7), fusión (R4–R6), conflictos, resolución de token y rutas | HTTP |
| `internal/channel` | `Send` de un destino y clasificación de errores; Telegram y correo con Shoutrrr | Cola, SQLite |
| `internal/delivery` | Aceptar mensajes, cola, reintentos, reserva, relevo y manejo de `msg_*`; define la interfaz de «pares» que necesita | HTTP, cifrado |
| `internal/cluster` | Sobres, cliente y manejador de `/sync`, digest, invitación, unión, rotación; implementa «pares» | Canales |
| `internal/setup` | Código inicial, crear y unirse | Panel |
| `internal/publicapi`, `internal/adminapi` | HTTP | SQLite directo |

El tiempo se prueba con `testing/synctest` de la librería estándar o con un reloj inyectado; ninguna prueba unitaria
espera tiempo real de más de un segundo.
