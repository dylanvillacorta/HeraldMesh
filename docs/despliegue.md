# Guía de despliegue de HeraldMesh

Guía paso a paso para desplegar HeraldMesh con **uno, dos o tres nodos** detrás del plan gratuito de Cloudflare.
Está pensada para seguirla de principio a fin sin conocer la arquitectura interna del proyecto.

> **Qué valores debes reemplazar**
>
> En todos los ejemplos aparecen estos marcadores. Sustitúyelos por los tuyos:
>
> | Marcador | Qué es | Ejemplo |
> | :--- | :--- | :--- |
> | `tudominio.com` | Tu dominio gestionado en Cloudflare | `midominio.org` |
> | `notifier.tudominio.com` | Dirección pública del Worker para tus clientes | `notifier.midominio.org` |
> | `n1.tudominio.com`, `n2.tudominio.com`, `n3.tudominio.com` | Dirección pública de cada nodo | `n1.midominio.org` |
> | `ID_DEL_TUNNEL_N1` (y `N2`, `N3`) | UUID que devuelve `cloudflared tunnel create` | `a1b2c3d4-...` |
> | `usuario@servidor-n1` | Usuario SSH y dirección IP/host de cada servidor | `ubuntu@203.0.113.10` |
> | `v0.0.1` | Versión publicada de HeraldMesh que vas a desplegar | `v0.0.1` |
> | `nt_...` | Token Bearer generado en el panel de HeraldMesh | `nt_AbCdEf...` |

---

## 1. Requisitos previos

- **Servidores Linux** (uno por nodo) con:
  - Docker Engine y el plugin `docker compose` (v2).
  - Arquitectura `amd64` (`x86_64`) o `arm64` (`aarch64`).
  - Acceso saliente a internet por HTTPS (443) y SMTP si usas correo (465 o 587). **No necesitas abrir puertos entrantes** en el router ni en el cortafuegos.
  - Acceso por SSH para administrar el panel.
  - Unos 512 MB de memoria libre y 2 GB de disco libre (detalle en la sección 1.1).
  - `unzip`, para abrir el paquete de despliegue (`sudo apt install unzip` en Debian o Ubuntu).
- **Cuenta gratuita de Cloudflare** con tu dominio `tudominio.com` activo.
- **En tu equipo local** (para publicar el Worker y comprobar el despliegue):
  - Node.js 22 o 24 (incluye `npx`).
  - Go 1.27 (solo si quieres ejecutar `go run ./test/smoke`).
  - `curl`.
  - `ssh`, `scp` y la herramienta `gh` de GitHub con la sesión iniciada (`gh auth login`), para descargar el paquete.
  - Una copia del repositorio (solo para `test/smoke`, sección 10.1).
- **Un canal de notificación listo** (al menos uno):
  - **Telegram:** token del bot (`@BotFather`) y `chat_id`.
  - **Correo (SMTP):** servidor, puerto (`465` TLS o `587` STARTTLS), usuario, contraseña, remitente y destinatarios.

### 1.1 Memoria, procesador y disco

Medido en cada nodo de un clúster de dos, con canales falsos y dos procesadores. El porcentaje es de un procesador.

| Situación | Memoria | Procesador |
| :--- | :--- | :--- |
| En reposo, recién configurado | 17 MB | 0 % |
| 1 mensaje por segundo | 20 MB | 0,2 % |
| 50 mensajes por segundo | 27 MB | 5–8 % |
| 500 mensajes por segundo | 53–60 MB | 28–46 % |
| En reposo tras unos 15 000 mensajes en el día | 40–44 MB | 0 % |
| En reposo tras unos 28 000 mensajes en el día | 67–71 MB | 0 % |
| Canal caído y 12 000 mensajes de 1 KB esperando | 118–123 MB | 28–55 % |
| Colas llenas | 240 MB (pico de 252 MB) | 5–22 % |

- `compose.yaml` pone a `heraldmesh` un techo de **384 MB**. Es un límite, no una reserva.
- `cloudflared` va aparte: 35 MB medidos sin conexión con Cloudflare. Con tráfico real puede ser algo más.
- **Disco por mensaje y nodo:** 1,5 KB para un texto de 500 bytes, 2,7 KB para 1 KB y 79 KB para 60 KB. Con 1000 mensajes
  cortos al día y 30 días de historial son unos 46 MB. El historial se ajusta en el panel, de 1 a 365 días.
- **Disco fijo:** unos 125 MB de imágenes y, como mucho, 60 MB de registros, que rotan solos.

---

## 2. Sincronización de reloj (NTP)

Los nodos rechazan peticiones `/sync` si su reloj se desvía más de **60 segundos** respecto al de los demás (y el panel avisa a partir de 30 segundos). Comprueba NTP en **cada servidor**:

```bash
timedatectl status
```

Debes ver `System clock synchronized: yes` y `NTP service: active`. Si no está activo:

```bash
sudo timedatectl set-ntp true
timedatectl status
```

En distribuciones sin `systemd-timesyncd`, instala y habilita `chrony` o `ntpsec`.

---

## 3. Crear los Tunnel de Cloudflare y sus registros DNS

Cada nodo tiene **su propio Tunnel** para que el Worker y el resto de nodos puedan dirigirse a él de forma individual.

No hace falta instalar `cloudflared`: se usa su imagen oficial. Haz esta sección **una sola vez**, en el servidor `n1`
(o en cualquier Linux con Docker). Si tu usuario necesita `sudo` para usar Docker, añádelo dentro de la función.

```bash
mkdir -p ~/.cloudflared
cf() {
  docker run --rm --user "$(id -u):$(id -g)" -e HOME=/h \
    -v "$HOME/.cloudflared:/h/.cloudflared" \
    cloudflare/cloudflared:2026.12.2@sha256:1984c699f48667554b8249e4f4953bf3d217ec20a9f6974a3770fb79712087e4 "$@"
}
# Muestra un enlace: ábrelo en tu navegador y elige tu dominio.
cf tunnel login
```

Crea un Tunnel y un registro DNS por cada nodo que vayas a tener:

```bash
# Para 1, 2 o 3 nodos
cf tunnel create heraldmesh-n1
cf tunnel route dns heraldmesh-n1 n1.tudominio.com
```

```bash
# Solo con 2 o 3 nodos
cf tunnel create heraldmesh-n2
cf tunnel route dns heraldmesh-n2 n2.tudominio.com
```

```bash
# Solo con 3 nodos
cf tunnel create heraldmesh-n3
cf tunnel route dns heraldmesh-n3 n3.tudominio.com
```

Cada `tunnel create` muestra el UUID del Tunnel (`ID_DEL_TUNNEL_N1`, etc.) y guarda `~/.cloudflared/<UUID>.json`. Ese
archivo es la credencial de **ese** nodo y va a su servidor como `credentials.json`. `cert.pem`, en la misma carpeta, da
control sobre tus Tunnel: no lo copies a los demás servidores.

> **Importante:** Universal SSL gratuito de Cloudflare cubre `tudominio.com` y subdominios de primer nivel como `n1.tudominio.com`. No uses subdominios anidados como `n1.alertas.tudominio.com`.

### 3.1 Desactivar el bloqueo de bots de Cloudflare

Los clientes de `/notify` y los nodos al usar `/sync` no son navegadores. En el panel de Cloudflare, dentro de tu dominio:

1. Ve a **Security** → **Settings**, filtra por **Bot traffic** y deja **Bot Fight Mode** desactivado. En el plan
   gratuito no se puede omitir con reglas WAF ni con Page Rules: solo sirve apagarlo.
2. **Browser Integrity Check** viene activado. Puedes dejarlo así. Si una petición responde con el **error 1010**, crea
   en **Security** → **Security rules** una regla personalizada con acción **Skip**, marca **Browser Integrity Check** y
   usa esta expresión (con tus nombres):

```text
(http.host in {"notifier.tudominio.com" "n1.tudominio.com" "n2.tudominio.com" "n3.tudominio.com"} and http.request.uri.path in {"/notify" "/sync" "/health"})
```

---

## 4. Archivos por nodo

### 4.1 Llevar el paquete de despliegue a cada servidor

El paquete está en el GitHub Release, y el repositorio es privado. Descárgalo **en tu equipo** y cópialo:

```bash
gh release download v0.0.1 --repo dylanvillacorta/heraldmesh --pattern "*despliegue.zip" --pattern SHA256SUMS
scp heraldmesh-v0.0.1-despliegue.zip SHA256SUMS usuario@servidor-n1:
```

En **cada servidor**, comprueba la suma, extrae y coloca los archivos:

```bash
sha256sum --check --ignore-missing SHA256SUMS
unzip -o heraldmesh-v0.0.1-despliegue.zip -d ~/heraldmesh-paquete
mkdir -p ~/heraldmesh/cloudflared
chmod 755 ~/heraldmesh/cloudflared
cp ~/heraldmesh-paquete/deploy/node/compose.yaml ~/heraldmesh/
cp ~/heraldmesh-paquete/deploy/node/cloudflared/config.yml ~/heraldmesh/cloudflared/
```

`sha256sum` debe responder `OK` para el zip.

Copia además la credencial del Tunnel de **ese** nodo como `~/heraldmesh/cloudflared/credentials.json`. En el servidor
donde creaste los Tunnel:

```bash
# Para el propio n1
cp ~/.cloudflared/ID_DEL_TUNNEL_N1.json ~/heraldmesh/cloudflared/credentials.json
# Para otro nodo (antes, crea allí la carpeta con las órdenes de arriba)
scp ~/.cloudflared/ID_DEL_TUNNEL_N2.json usuario@servidor-n2:heraldmesh/cloudflared/credentials.json
```

### 4.2 Permisos

`cloudflared` corre en el contenedor como el usuario `65532`, así que el archivo debe ser suyo. En cada servidor:

```bash
chmod 644 ~/heraldmesh/cloudflared/config.yml
sudo chown 65532:65532 ~/heraldmesh/cloudflared/credentials.json
sudo chmod 400 ~/heraldmesh/cloudflared/credentials.json
```

Con otro dueño y esos permisos, `cloudflared` termina con `couldn't read tunnel credentials ... permission denied`.

### 4.3 Configurar el Tunnel

En `~/heraldmesh/cloudflared/config.yml`, reemplaza `ID_DEL_TUNNEL_N1` y `n1.tudominio.com` por los de ese nodo (`n1`, `n2` o `n3`):

```yaml
tunnel: ID_DEL_TUNNEL_N1
credentials-file: /etc/cloudflared/credentials.json
ingress:
  - hostname: n1.tudominio.com
    path: ^/(notify|sync|health)$
    service: http://heraldmesh:8080
  - service: http_status:404
```

Valida el archivo y cada ruta con la misma imagen de `cloudflared`:

```bash
cd ~/heraldmesh
docker run --rm -v "$PWD/cloudflared:/etc/cloudflared:ro" \
  cloudflare/cloudflared:2026.12.2@sha256:1984c699f48667554b8249e4f4953bf3d217ec20a9f6974a3770fb79712087e4 \
  tunnel --config /etc/cloudflared/config.yml ingress validate

for ruta in /notify /sync /health / /api /api/setup; do
  echo "=== $ruta ==="
  docker run --rm -v "$PWD/cloudflared:/etc/cloudflared:ro" \
    cloudflare/cloudflared:2026.12.2@sha256:1984c699f48667554b8249e4f4953bf3d217ec20a9f6974a3770fb79712087e4 \
    tunnel --config /etc/cloudflared/config.yml ingress rule "https://n1.tudominio.com$ruta"
done
```

Debe mostrar `Matched rule #0` (`http://heraldmesh:8080`) para `/notify`, `/sync` y `/health`, y `Matched rule #1` (`http_status:404`) para `/`, `/api` y `/api/setup`.

### 4.4 Permiso para descargar la imagen

El paquete `ghcr.io/dylanvillacorta/heraldmesh` nace privado: sin permiso, `docker compose up` falla con `denied` o
`unauthorized`. Elige una de las dos salidas.

**A. Iniciar sesión en cada servidor (recomendada).**

1. En GitHub crea un **token clásico** con **solo** el alcance `read:packages`:
   <https://github.com/settings/tokens/new?scopes=read:packages>. Ponle caducidad y anótala.
2. En cada servidor, con el mismo usuario (y el mismo `sudo`, si lo usas) con el que ejecutarás `docker compose`:

```bash
read -rs CR_PAT   # pega el token y pulsa Intro; no se muestra ni queda en el historial
echo "$CR_PAT" | docker login ghcr.io -u dylanvillacorta --password-stdin
unset CR_PAT
```

Docker guarda el token en `~/.docker/config.json` sin cifrar; por eso no debe tener ningún otro alcance.

**B. Hacer público el paquete.** En GitHub, en el paquete `heraldmesh` → **Package settings** → **Change visibility** →
**Public**. Los servidores ya no necesitan token, pero cualquiera podrá descargar la imagen y GitHub no permite volver a
hacerlo privado.

### 4.5 Qué trae `compose.yaml`

- Publica el panel (`8081`) **solo en `127.0.0.1`**. El puerto `8080` no se expone al servidor; solo `cloudflared` llega a él por la red interna de Docker.
- Sistema de archivos de solo lectura (`read_only: true`), salvo el volumen `data` montado en `/data` y un `tmpfs` en `/tmp`.
- Sin capacidades de Linux (`cap_drop: [ALL]`) y `no-new-privileges:true`.
- `stop_grace_period: 30s` para dar tiempo al apagado ordenado (L12).
- Si usas una versión distinta de `v0.0.1`, cambia la etiqueta de `image:` en `compose.yaml`.

---

## 5. Primer arranque y código del log

En cada servidor, dentro de `~/heraldmesh`:

```bash
docker compose up -d
docker compose ps
```

Espera a que `heraldmesh` aparezca como `healthy` (unos 30 segundos). Para ver el código de un solo uso del asistente inicial:

```bash
docker compose logs heraldmesh | grep "codigo de configuracion"
```

Verás una línea JSON parecida a:

```json
{"time":"...","level":"INFO","msg":"codigo de configuracion","setup_code":"ABCD-EFGH"}
```

Anota el `setup_code` de **ese** nodo. Si reinicias el contenedor antes de configurarlo, se genera un código nuevo.

---

## 6. Abrir el panel por túnel SSH

El panel nunca se expone por Cloudflare Tunnel. Desde tu equipo local, abre un túnel SSH hacia el nodo:

```bash
ssh -L 8081:127.0.0.1:8081 usuario@servidor-n1
```

Mientras esa sesión SSH esté abierta, entra en tu navegador a:

`http://127.0.0.1:8081`

Para configurar varios nodos a la vez desde tu equipo, puedes usar puertos locales distintos:

```bash
ssh -L 18081:127.0.0.1:8081 usuario@servidor-n1
ssh -L 18082:127.0.0.1:8081 usuario@servidor-n2
ssh -L 18083:127.0.0.1:8081 usuario@servidor-n3
```

---

## 7. Crear el clúster y unir nodos

### 7.1 Crear el clúster en `n1` (sirve para 1, 2 o 3 nodos)

1. Abre `http://127.0.0.1:8081` (túnel SSH hacia `n1`).
2. Introduce el código `setup_code` de `n1` y elige **Crear un clúster**.
3. Crea el usuario administrador (contraseña de 12 a 128 caracteres).
4. Pon como nombre del nodo `n1`.
5. Si vas a tener más de un nodo, indica la dirección pública `https://n1.tudominio.com`. (Si solo tendrás un nodo, puedes dejarla vacía).
6. **Descarga y guarda la copia de `cluster.key`** en un lugar seguro (gestor de contraseñas o bóveda cifrada). Solo se ofrece en este paso.

### 7.2 Unir `n2` (y `n3` si corresponde)

1. En el panel de `n1`, ve a **Clúster** → **Agregar nodo**.
2. Introduce el nombre (`n2`) y la dirección pública (`https://n2.tudominio.com`).
3. Copia el código de invitación (`hm1_...`). **Vale una sola vez y caduca en 15 minutos.**
4. Abre el túnel SSH hacia `n2` y entra en su panel (`http://127.0.0.1:18082`).
5. Introduce el `setup_code` de `n2`, elige **Unirse a un clúster** y pega el código `hm1_...`.
6. Inicia sesión con el usuario administrador del clúster.
7. En menos de un minuto verás `n1` y `n2` en estado `ok` en ambos paneles, sin reiniciar ninguno.

Repite los pasos 1 a 7 con `n3` y `https://n3.tudominio.com` si despliegas tres nodos.

---

## 8. Configurar cliente, token, destino y ruta

En cualquier nodo del panel:

1. **Destinos** → crea tu destino de Telegram o correo y pulsa **Probar** para confirmar que entrega.
2. **Clientes** → crea un cliente (por ejemplo `Servidores`) y genera un **Token**. Copia el valor `nt_...`; solo se muestra una vez.
3. **Rutas** → asigna ese token (y la categoría que quieras, o vacío para la ruta por defecto) a tu destino.

---

## 9. Publicar el Worker de Cloudflare

El Worker recibe en `https://notifier.tudominio.com/notify` y reparte las peticiones entre tus nodos, reintentando ante caída, `503` o `401`.

En tu equipo local, entra en la carpeta `deploy/worker/`:

```bash
cd deploy/worker
```

1. **Edita `src/index.js`**, primera línea, con las URL de tus nodos:
   - 1 nodo: `const NODES = ["https://n1.tudominio.com"];`
   - 2 nodos: `const NODES = ["https://n1.tudominio.com", "https://n2.tudominio.com"];`
   - 3 nodos: `const NODES = ["https://n1.tudominio.com", "https://n2.tudominio.com", "https://n3.tudominio.com"];`

2. **Edita `wrangler.jsonc`** y cambia `notifier.tudominio.com` por tu dominio real. El archivo ya desactiva `workers.dev` y `preview_urls` y activa la observabilidad sin registros de invocación, porque estos guardan las cabeceras de cada petición.

3. **Inicia sesión y publica** usando una versión fija de `wrangler` (publicada hace al menos 7 días; `4.176.0` se publicó el 2026-12-17):

```bash
npx --yes wrangler@4.176.0 login
npx --yes wrangler@4.176.0 deploy
```

> **Probar el Worker en local antes de publicar:**
>
> ```bash
> npx --yes wrangler@4.176.0 dev --local --port 18080
> ```

---

## 10. Comprobar el despliegue

### 10.1 Con `test/smoke`

Pasa el token en la variable de entorno `HERALDMESH_TOKEN` para que no quede en el historial:

**Bash / macOS / Linux:**

```bash
read -rs HERALDMESH_TOKEN
export HERALDMESH_TOKEN
go run ./test/smoke \
  -url https://notifier.tudominio.com \
  -nodos https://n1.tudominio.com,https://n2.tudominio.com
unset HERALDMESH_TOKEN
```

**PowerShell (Windows):**

```powershell
$env:HERALDMESH_TOKEN = Read-Host -Prompt "Token nt_..."
go run ./test/smoke -url https://notifier.tudominio.com -nodos https://n1.tudominio.com,https://n2.tudominio.com
Remove-Item Env:HERALDMESH_TOKEN
```

`test/smoke` comprueba `/health` en cada nodo, `404` en `/`, `/api` y `/api/setup` desde internet, `401` con token falso y un envío real con repetición idempotente.

### 10.2 Enviar una notificación con `curl`

```bash
curl -i -X POST https://notifier.tudominio.com/notify \
  -H "Authorization: Bearer nt_TU_TOKEN" \
  -H "Idempotency-Key: prueba-manual-001" \
  -H "Content-Type: application/json" \
  -d '{"title":"Prueba","message":"HeraldMesh funcionando"}'
```

Respuestas esperadas: `200` (enviado a todos los destinos) o `202` (copiado en al menos dos nodos, envío en curso).

---

## 11. Copias de seguridad y restauración

Los dos elementos que no se pueden perder en un nodo son el volumen `/data` (que contiene `heraldmesh.db` y `cluster.key`) y la copia externa de `cluster.key`.

### 11.1 Copia de seguridad de `/data` y `cluster.key`

Desde `~/heraldmesh` en el servidor. El volumen se llama `heraldmesh_data` porque la carpeta es `heraldmesh`
(compruébalo con `docker volume ls`):

```bash
cd ~/heraldmesh
# Copia consistente deteniendo momentáneamente el servicio (en un clúster de 2-3 nodos, los demás siguen atendiendo)
docker compose stop heraldmesh
mkdir -p backups && chmod 700 backups
docker run --rm \
  -v heraldmesh_data:/data:ro \
  -v "$PWD/backups:/backup" \
  alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e \
  sh -c 'umask 077 && tar czf "/backup/heraldmesh-data-$(date -u +%Y%m%dT%H%M%SZ).tar.gz" -C /data .'
docker compose start heraldmesh
```

El archivo contiene `cluster.key` y queda a nombre de `root`. Sácalo del servidor y guárdalo cifrado. Guarda igual, fuera
del servidor, la copia de `cluster.key` que descargaste en el asistente inicial.

### 11.2 Restaurar `/data`

Cambia `ARCHIVO_DE_COPIA.tar.gz` por el nombre real (`sudo ls backups`). La orden comprueba que la copia se puede leer
**antes** de borrar nada:

```bash
cd ~/heraldmesh
docker compose stop heraldmesh
docker run --rm \
  -v heraldmesh_data:/data \
  -v "$PWD/backups:/backup:ro" \
  alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e \
  sh -c 'f=/backup/ARCHIVO_DE_COPIA.tar.gz; tar tzf "$f" >/dev/null && find /data -mindepth 1 -delete && tar xzf "$f" -C /data && chown -R 65532:65532 /data && if [ -f /data/cluster.key ]; then chmod 600 /data/cluster.key; fi'
docker compose start heraldmesh
```

Si la base existe pero falta `cluster.key`, el nodo no arrancará hasta que restaures la clave correcta (regla S7).

---

## 12. Actualizar a una versión nueva sin cortes

Con **2 o 3 nodos**, actualiza **de uno en uno**:

1. Entra al panel del nodo a actualizar (por túnel SSH) y comprueba en **Clúster** que los demás nodos estén en estado `ok`.
2. En ese servidor, edita `~/heraldmesh/compose.yaml` y cambia la etiqueta de `image:` (por ejemplo, de `v0.0.1` a `v0.0.2`).
3. Descarga y recrea el contenedor:
   ```bash
   cd ~/heraldmesh
   docker compose pull heraldmesh
   docker compose up -d heraldmesh
   ```
4. Espera a que `docker compose ps` muestre `healthy` y que el panel vuelva a verlo en estado `ok` y sincronizado.
5. Repite con el siguiente nodo.

Gracias a `stop_grace_period: 30s`, el nodo saliente cede sus pendientes al siguiente nodo antes de apagarse (L12) y el Worker redirige las nuevas peticiones a los nodos activos.

---

## 13. Quitar un nodo

1. En el panel de un nodo que **permanece**, ve a **Clúster** y pulsa **Quitar** en el nodo que vas a retirar.
   - Esto rota la clave del clúster (nueva época) y la reparte al resto de nodos.
2. En tu equipo local, actualiza `NODES` en `deploy/worker/src/index.js` para quitar la URL del nodo retirado y vuelve a publicar el Worker:
   ```bash
   cd deploy/worker
   npx --yes wrangler@4.176.0 deploy
   ```
3. En el servidor retirado, detén y elimina los contenedores:
   ```bash
   cd ~/heraldmesh
   docker compose down
   ```
4. Si el nodo retirado pudo quedar **comprometido**, quitarlo no basta: tuvo la configuración completa y pudo cambiarla antes.
   - Revisa en **Clúster** que solo aparezcan nodos tuyos y con la dirección correcta. Quita los que no reconozcas.
   - Revisa clientes, destinos y rutas, y rota los tokens de cliente y las credenciales de los canales (Telegram/SMTP).
   - Ante la duda, crea un clúster nuevo con volúmenes vacíos: cambia también la clave y la contraseña del administrador.

> Si algún nodo estuvo apagado durante el retiro, no recibirá la clave nueva y deberás volver a unirlo con una invitación nueva (`rejoin`).

---

## 14. Problemas frecuentes

| Síntoma | Causa probable | Solución |
| :--- | :--- | :--- |
| Los nodos no sincronizan y `/sync` devuelve `404` | Reloj desfasado más de 60 s, clave rotada mientras el nodo estaba apagado, o `credentials.json` incorrecto | Comprueba `timedatectl status` (sección 2). Si estuvo apagado durante un retiro, vuelve a unirlo desde **Clúster**. |
| `heraldmesh` no arranca y menciona `cluster.key` | Existe `heraldmesh.db` pero falta `cluster.key` o no coincide con la clave que cifró los secretos (S7) | Restaura la copia de `cluster.key` en `/data` con permisos `600` y dueño `65532:65532`. |
| El panel no carga en `http://127.0.0.1:8081` | El túnel SSH no está abierto o el contenedor no está sano | Revisa `ssh -L 8081:127.0.0.1:8081 ...` y `docker compose ps` / `docker compose logs heraldmesh`. |
| Error `403 bad_origin` en el panel | Entraste con un nombre en vez de `localhost` o una IP, o hay un proxy intermedio que cambia `Origin` o `Host` | Accede directamente a `http://127.0.0.1:8081` (o el mismo puerto local del túnel SSH). |
| `POST /notify` devuelve `503` desde un único nodo | El canal externo (Telegram/SMTP) está caído o inaccesible | Revisa el estado del destino en el panel; un solo nodo no devuelve `202`. |
| `POST /notify` devuelve `401` tras crear un token | El token aún no se sincronizó a todos los nodos o está pausado/revocado | Espera unos segundos (el Worker reintenta en otro nodo) y confirma que el token y el cliente estén habilitados. |
| Cloudflare devuelve error `1027` | Se agotó la cuota gratuita diaria de 100 000 peticiones del Worker | Espera al reinicio diario (00:00 UTC). Los clientes que admitan varias URL pueden usar `n1` y `n2` como respaldo. |
| `docker compose up` o `pull` termina con `denied` o `unauthorized` | El paquete de ghcr.io es privado y el servidor no inició sesión, o el token caducó | Sección 4.4. |
| `cloudflared` reinicia con `couldn't read tunnel credentials` | `credentials.json` no pertenece a `65532` | Sección 4.2. |
| Clientes o nodos reciben `403` o una página de desafío de Cloudflare | Bot Fight Mode está activado | Desactívalo (sección 3.1); las reglas no lo omiten. |
| Cloudflare responde con el error `1010` | Browser Integrity Check rechaza al cliente | Regla personalizada con acción **Skip** (sección 3.1). |
| `cloudflared` no conecta | `ID_DEL_TUNNEL` o `credentials.json` no coinciden, o bloqueo saliente en el puerto 7844/443 | Ejecuta la validación de `config.yml` (sección 4.3) y revisa `docker compose logs cloudflared`. |
| El contenedor no escribe en `/data` | Permisos incorrectos tras una restauración manual | Asegúrate de que el contenido de `/data` pertenezca a `65532:65532`. |
