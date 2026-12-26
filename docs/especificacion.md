# Especificación técnica: HeraldMesh

25 dic 2026 · Dylan. Documento de origen del producto. Los huecos que deja abiertos se resuelven en
[diseno.md](diseno.md); si ambos se contradicen, manda este documento.

HeraldMesh recibe un `POST` con un token y lo reparte a correo, Telegram y otros canales. Es un solo binario en Go
que funciona con uno, dos o tres nodos, detrás del plan gratuito de Cloudflare.

## 1. Alcance y garantía de entrega

Un OK significa que el mensaje ya se envió a todos sus destinos o que al menos dos nodos lo tienen. Sin una de esas
dos condiciones, el servicio responde 503 y el cliente debe reintentar.

- **Se aceptan duplicados.** Ante la duda, el mensaje se envía otra vez. Es comportamiento documentado, no un error.
- **El disco no bloquea el envío.** El mensaje sale desde memoria; SQLite es el respaldo para retomar pendientes tras
  un reinicio.
- **No hay consenso ni líder.** Cualquier nodo acepta mensajes y cambios de configuración, incluso aislado.
- **El cliente reintenta.** Ante un 5xx, un corte o un timeout, repite el `POST` con el mismo ID.

Queda un caso de pérdida: que fallen a la vez todos los nodos que tenían el mensaje, sin poder recuperar sus discos.
Un canal que rechaza el mensaje de forma definitiva, por ejemplo por un token revocado, queda como fallido y visible
en el panel.

La primera versión envía por correo y Telegram. No incluye WhatsApp, plantillas, estadísticas avanzadas ni recepción
de respuestas.

## 2. Arquitectura

Todos los nodos son iguales y ejecutan el mismo binario. Un tercer nodo se agrega con su propio Tunnel y su nombre
`n3`. El tráfico `/sync` entre nodos viaja por HTTPS a través de los Tunnel. El contenido va cifrado aparte, así que
Cloudflare no puede leerlo.

## 3. Puertos y API

El servicio abre dos servidores HTTP separados, cada uno con su propio enrutador. Una ruta privada no existe en el
puerto público: allí responde 404.

### 3.1 Puerto 8080, público

| Ruta | Uso | Autenticación |
| :--- | :--- | :--- |
| `POST /notify` | Recibir un mensaje | `Authorization: Bearer <token>` |
| `POST /sync` | Comunicación entre nodos | Clave del clúster |
| `GET /health` | Saber si el nodo responde; no muestra versión ni detalles | Ninguna |

El token va siempre en la cabecera, nunca en la URL.

```
POST /notify
Authorization: Bearer nt_...
Idempotency-Key: backup-2026-12-25
Content-Type: application/json

{"title": "Backup", "message": "Falló en srv-1", "category": "alertas"}
```

`message` es obligatorio. `category` elige los destinos configurados para ese token; si falta, se usa la ruta por
defecto. El cuerpo admite hasta 64 KB. `Idempotency-Key` identifica el mensaje durante 24 horas y evita duplicados al
reintentar. El Worker la genera si falta.

| Código | Significado | ¿Reintentar? |
| :--- | :--- | :--- |
| 200 | Enviado a todos los destinos | No |
| 202 | Guardado en al menos dos nodos, envío en curso | No |
| 400 / 413 | JSON inválido / cuerpo demasiado grande | No |
| 401 | Token inválido o revocado | No |
| 409 | Misma `Idempotency-Key` con otro contenido | No |
| 422 | Sin destinos, o todos rechazaron el mensaje de forma definitiva | No |
| 429 | Límite del token superado | Sí, tras `Retry-After` |
| 503 | Aún sin garantía de entrega | Sí, con la misma clave |

### 3.2 Puerto 8081, privado

Sirve el panel en `/` y su API en `/api`, desde el mismo origen. No necesita CORS ni otro servidor web.

| Ruta | Uso |
| :--- | :--- |
| `POST /api/setup` | Asistente inicial; se desactiva al terminar |
| `POST /api/login`, `POST /api/logout` | Sesión del administrador |
| `/api/clients` | Crear, ver, editar y borrar clientes |
| `/api/clients/{id}/tokens` | Generar y revocar tokens |
| `/api/destinations` | Gestionar correo, Telegram y otros destinos |
| `POST /api/destinations/{id}/test` | Enviar un mensaje de prueba |
| `/api/routes` | Asociar token y categoría con destinos |
| `GET /api/messages` | Historial y estado por destino |
| `POST /api/messages/{id}/retry` | Reintentar un envío fallido |
| `GET /api/cluster` | Estado de los nodos y de la sincronización |
| `/api/cluster/nodes` | Invitar, editar y quitar nodos |

## 4. Envío de un mensaje

El nodo que recibe el mensaje es su dueño y lo envía de inmediato desde memoria.

1. Valida el token contra la copia de la configuración en memoria.
2. Coloca el mensaje en la cola en memoria.
3. En paralelo, lo envía a sus destinos, lo copia a los otros nodos y lo escribe en SQLite.
4. Responde 200 si terminó el envío, o 202 si otro nodo confirmó la copia.
5. Si en 5 segundos no ocurrió ninguna de las dos cosas, responde 503 y sigue intentando.
6. Al terminar cada destino, avisa a los otros nodos.

Con un solo nodo no existe el 202: el OK llega solo cuando el mensaje se envió.

### 4.1 Relevo si el dueño cae

El dueño renueva una reserva cada 10 segundos mientras trabaja. Si pasan 30 segundos sin renovación, envía el segundo
nodo; a los 60, el tercero. El orden es circular según la lista de nodos. Si los nodos pierden contacto entre sí,
ambos pueden enviar el mismo mensaje. Es el duplicado aceptado.

### 4.2 Reintentos hacia los canales

- **Error temporal** (timeout, 429, 5xx): espera 5, 15, 45 y 120 segundos; después, cada 5 minutos. Respeta el
  `Retry-After` del canal.
- **Tres fallos temporales seguidos:** el dueño cede el envío al siguiente nodo, por si el problema es su propia
  conexión.
- **Error definitivo** (credencial inválida, destino inexistente): marca ese destino como fallido.
- **24 horas sin éxito:** el mensaje caduca y queda como fallido.

La cola admite 10 000 mensajes pendientes por nodo. Llena, responde 503.

## 5. Sincronización entre nodos

Todo pasa por `POST /sync`, con un tipo de operación dentro del contenido cifrado.

| Operación | Cuándo | Qué lleva |
| :--- | :--- | :--- |
| `join` | Al unirse un nodo | Código de invitación; devuelve la clave y la lista de nodos |
| `key_rotate` | Al quitar un nodo | La clave nueva, cifrada con la anterior y con la clave propia de cada nodo |
| `config_push` | Al guardar un cambio | Los registros modificados |
| `config_digest` | Al arrancar y cada minuto | ID y versión de cada registro; el otro nodo devuelve lo que falta |
| `msg_put` | Al recibir un mensaje | El mensaje completo |
| `msg_lease` | Cada 10 segundos | Los mensajes que el dueño sigue enviando |
| `msg_done` | Al terminar un destino | Resultado por destino |
| `msg_state` | Al arrancar | Consulta el estado de los pendientes antes de reenviarlos |

### 5.1 Conflictos de configuración

Cada registro lleva un número de versión y el ID del nodo que lo editó. Gana la versión más alta; en empate, el ID de
nodo mayor. El panel muestra el cambio descartado. Los borrados se conservan como marca, para que un nodo atrasado no
recupere un registro eliminado. Un token revocado sigue activo en un nodo aislado hasta que este vuelva a sincronizar.

### 5.2 Cifrado y autenticación

- Los nodos comparten una clave aleatoria de 32 bytes, que genera el primero. De ella se derivan con HKDF claves
  distintas para cada nodo emisor y para el almacenamiento.
- El contenido y la respuesta van en AES-256-GCM. Emisor, receptor, hora e ID de petición quedan autenticados.
- Se rechazan las peticiones con más de 60 segundos de diferencia y los ID ya vistos.
- Lo que no se puede autenticar recibe un 404 sin explicación.

Los servidores necesitan NTP. Si el reloj de un nodo se desvía más de 60 segundos, los demás rechazan sus peticiones;
el panel lo avisa.

## 6. Datos

Cada nodo tiene su propio archivo SQLite en modo WAL. Las tablas replicadas incluyen además `version`, `node_id`,
`updated_at` y `deleted`.

| Tabla | Campos principales | ¿Se replica? |
| :--- | :--- | :--- |
| `nodes` | id, url, public_key, enabled | Sí |
| `clients` | id, name, enabled | Sí |
| `tokens` | id, client_id, hash, prefix, rate_limit, enabled | Sí |
| `destinations` | id, name, type, secret_enc, enabled | Sí |
| `routes` | id, token_id, category, destination_id | Sí |
| `admins` | id, username, password_hash | Sí |
| `messages` | id, token_id, idempotency_key, body_hash, payload_enc, owner, lease_until, created_at | Por operaciones `msg_*` |
| `deliveries` | message_id, destination_id, status, attempts, next_at, last_error | Por operaciones `msg_*` |
| `local` | node_id, private_key | No |
| `invites` | secret_hash, node_id, expires_at, used_at | No |
| `sessions` | id_hash, admin_id, expires_at | No |

El ID interno del mensaje se deriva del token y de `Idempotency-Key`, así que dos nodos generan el mismo. El
historial se borra a los 30 días; el plazo es configurable.

## 7. Panel web y seguridad

El panel se hace con Svelte y Vite, se compila a archivos estáticos y se incluye en el binario con `go:embed`. Se
puede administrar desde cualquier nodo; los cambios llegan al resto. Además del asistente inicial, tiene cinco
pantallas: clientes y tokens, destinos, rutas por categoría, historial de mensajes y clúster, para ver, agregar y
quitar nodos.

- **Acceso:** el puerto 8081 se publica solo en `127.0.0.1`. Desde otro equipo se entra por VPN o túnel SSH, nunca por
  Cloudflare Tunnel.
- **Sesión:** contraseña con Argon2id, cookie `HttpOnly` y `SameSite=Strict`, y comprobación de origen en cada cambio.
- **Tokens de cliente:** 32 bytes aleatorios. Se muestran una vez y solo se guarda su hash SHA-256.
- **Secretos de los canales:** cifrados en SQLite. El panel nunca los devuelve completos.
- **Límites:** 60 mensajes por minuto y token, por defecto, contados en cada nodo. Los intentos con token inválido
  tienen un límite aparte.
- **Registros:** sin tokens, secretos ni contenido de mensajes.

Cloudflare sí puede ver el token y el mensaje que llegan a `/notify`, porque descifra el HTTPS del cliente. El cifrado
propio protege solo `/sync`.

## 8. Cloudflare gratuito

El diseño cabe en el plan gratuito, sin Load Balancing. El salto entre nodos lo hace un Worker, porque el reintento
automático entre registros A no está garantizado en ese plan.

| Pieza | Límite gratuito | Uso en HeraldMesh |
| :--- | :--- | :--- |
| [Workers](https://developers.cloudflare.com/workers/platform/limits/) | 100 000 peticiones al día y 10 ms de CPU por petición; esperar a un nodo no consume CPU | Recibir en `notifier.tudominio.com` y elegir nodo |
| [Tunnel](https://developers.cloudflare.com/tunnel) | Disponible en todos los planes | Conectar cada nodo sin abrir puertos |
| [Universal SSL](https://developers.cloudflare.com/ssl/edge-certificates/universal-ssl/limitations) | Dominio y subdominios de primer nivel | n1, n2 y n3 |
| [Reglas WAF](https://developers.cloudflare.com/waf/custom-rules/) | 5 reglas, sin expresiones regulares | Opcional: el Tunnel ya filtra las rutas |
| [Límite de peticiones](https://developers.cloudflare.com/waf/rate-limiting-rules/) | 1 regla, por IP y en ventanas de 10 segundos | Opcional: HeraldMesh aplica sus propios límites |

### 8.1 Por qué no basta con varios registros A

- La [documentación de DNS](https://developers.cloudflare.com/dns/manage-dns-records/how-to/round-robin-dns/)
  describe el reintento, pero no dice en qué planes funciona.
- El [anuncio de la función](https://blog.cloudflare.com/new-tools-to-monitor-your-server-and-avoid-downtime) la
  limita a Pro, Business y Enterprise.
- Solo actúa ante [ciertos fallos de conexión](https://developers.cloudflare.com/fundamentals/security/protect-your-origin-server/).
  Un 503 del nodo no provoca otro intento.

### 8.2 Si se agota la cuota o falla el Worker

Al superar la cuota diaria, Cloudflare devuelve el error 1027 hasta la medianoche UTC. Los clientes que admitan varias
URL deben usar n1 y n2 como respaldo. Cloudflare sigue siendo un punto único de entrada: si cae por completo, no
entran mensajes desde internet ni se sincronizan los nodos por esta vía. Los mensajes ya aceptados se siguen enviando.

## 9. Implementación en Go

Un binario sin CGO, con la librería estándar para HTTP y criptografía. Las dependencias principales son
`modernc.org/sqlite`, `golang.org/x/crypto` para Argon2id y el
[fork de Shoutrrr de nicholas-fedor](https://pkg.go.dev/github.com/nicholas-fedor/shoutrrr) para los canales.

```
cmd/heraldmesh/      arranque y apagado ordenado
internal/setup/      asistente inicial e invitaciones
internal/publicapi/  /notify, /sync, /health
internal/adminapi/   /api y archivos del panel
internal/delivery/   cola en memoria, reintentos y relevo
internal/cluster/    operaciones y cifrado de /sync
internal/channel/    interfaz común y adaptador de Shoutrrr
internal/store/      SQLite y migraciones
web/                 panel en Svelte con Vite
deploy/              Compose, Worker y Tunnel
```

## 10. Configuración de cada nodo

Todo se configura en el panel; no hace falta un `.env`. Al abrirlo por primera vez, un asistente pide el código de un
solo uso que aparece en el log del nodo y ofrece dos opciones.

**Crear un clúster.** Sirve también para un solo nodo:

1. Crear el usuario administrador.
2. Poner nombre al nodo, por ejemplo `n1`, y su dirección pública si habrá más nodos.
3. El nodo genera la clave del clúster y ofrece descargar una copia.

**Unirse a un clúster.** El Tunnel del nodo nuevo debe estar funcionando:

1. En el panel de un nodo existente, pulsar «Agregar nodo» e indicar nombre y dirección, por ejemplo `n2` y
   `https://n2.tudominio.com`.
2. Copiar el código de invitación. Vale una sola vez y caduca a los 15 minutos.
3. Pegarlo en el asistente del nodo nuevo, que recibe la clave, la lista de nodos y toda la configuración.

Los demás nodos se enteran sin reiniciar. La lista de nodos del Worker se actualiza aparte, en Cloudflare.

Al quitar un nodo se genera una clave nueva y se reparte al resto, porque el nodo retirado conoce la anterior. Un nodo
apagado durante ese cambio debe volver a unirse con otra invitación. Cada nodo vuelve a cifrar sus secretos con la
clave nueva. Si el nodo retirado pudo quedar en manos ajenas, hay que cambiar también las credenciales de los canales
y los tokens.

La clave se guarda en `/data/cluster.key`, legible solo por el servicio. Los puertos no se cambian en el panel, porque
de ellos depende poder abrirlo: se ajustan en Docker Compose.

### 10.1 Docker Compose

```yaml
services:
  heraldmesh:
    image: heraldmesh:latest
    ports:
      - "127.0.0.1:8081:8081"
    volumes:
      - data:/data
    restart: unless-stopped

  cloudflared:
    image: cloudflare/cloudflared:latest
    command: tunnel --config /etc/cloudflared/config.yml run
    volumes:
      - ./cloudflared:/etc/cloudflared:ro
    restart: unless-stopped

volumes:
  data:
```

El puerto 8080 no se publica en el servidor: solo cloudflared llega a él por la red de Docker. En producción se fijan
versiones concretas en lugar de `latest`.

### 10.2 Tunnel del nodo

```yaml
tunnel: ID_DEL_TUNNEL_N1
credentials-file: /etc/cloudflared/credentials.json
ingress:
  - hostname: n1.tudominio.com
    path: ^/(notify|sync|health)$
    service: http://heraldmesh:8080
  - service: http_status:404
```

Cada nodo usa un Tunnel distinto, para poder dirigirse a uno concreto.

### 10.3 Worker

```js
const NODES = ["https://n1.tudominio.com", "https://n2.tudominio.com"];

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (request.method !== "POST" || pathname !== "/notify") {
      return new Response(null, { status: 404 });
    }

    const body = await request.arrayBuffer();
    const headers = {
      "Authorization": request.headers.get("Authorization") ?? "",
      "Content-Type": "application/json",
      "Idempotency-Key":
        request.headers.get("Idempotency-Key") ?? crypto.randomUUID(),
    };

    const start = Math.floor(Math.random() * NODES.length);
    let unauthorized = false;

    for (let i = 0; i < NODES.length; i++) {
      const node = NODES[(start + i) % NODES.length];
      try {
        const res = await fetch(`${node}/notify`, {
          method: "POST", headers, body,
          signal: AbortSignal.timeout(6000),
        });
        if (res.status < 500 && res.status !== 401) return res;
        if (res.status === 401) unauthorized = true;
        await res.body?.cancel();
      } catch {
        // Nodo inaccesible: se prueba el siguiente.
      }
    }

    return new Response(null, { status: unauthorized ? 401 : 503 });
  },
};
```

El Worker también prueba otro nodo ante un 401, por si el token es reciente y aún no se ha sincronizado.

## 11. Pruebas de aceptación

| # | Criterio |
| :--- | :--- |
| A1 | Con un nodo apagado, un único `POST` a `notifier.tudominio.com` recibe 200 o 202. |
| A2 | Si el dueño se apaga justo después del 202, otro nodo envía el mensaje en unos 30 segundos. |
| A3 | Con el disco lleno o en solo lectura, el mensaje se envía igual. |
| A4 | Con dos nodos incomunicados, el mensaje llega al menos una vez. |
| A5 | Un nodo que estuvo apagado recupera la configuración en menos de un minuto tras arrancar, sin revivir borrados. |
| A6 | Con un solo nodo y el canal caído, la respuesta es 503, nunca un OK. |
| A7 | Una petición a `/sync` repetida o alterada se rechaza. |
| A8 | Desde internet, `/` y `/api` responden 404. |
| A9 | Un nodo nuevo se une con un código de invitación y recibe toda la configuración, sin reiniciar los demás. |
| A10 | Un código de invitación usado o caducado se rechaza, y un nodo retirado ya no puede sincronizar. |

## 12. Decisiones tomadas

| Tema | Decisión | Motivo |
| :--- | :--- | :--- |
| Nombre | HeraldMesh; repositorio y binario `heraldmesh` | Una red de mensajeros |
| Canales | Correo y Telegram en la primera versión | WhatsApp no figura entre los [canales de Shoutrrr](https://deepwiki.com/nicholas-fedor/shoutrrr) y necesita un adaptador propio; pasa a la segunda |
| Token | Solo en la cabecera `Authorization` | En la URL podría acabar en registros |
| Panel | Svelte con Vite | Genera archivos estáticos pequeños |
| Coordinación | Sin consenso; se aceptan duplicados | Funciona igual con uno, dos o tres nodos |
| Configuración | Todo en el panel, con asistente inicial; sin `.env` | Agregar un nodo no exige copiar claves ni reiniciar los demás |

**Pendiente antes de un uso comercial:** existe una red Bluetooth para hospitales llamada
[Herald MESH](https://heraldprox.io/mesh/). Es otro ámbito, pero conviene consultar el registro de marcas.
