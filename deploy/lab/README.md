# Laboratorio local de HeraldMesh

Este laboratorio levanta tres nodos (`n1`, `n2`, `n3`), el servicio de canales falsos (`canales`) y el ejecutor del Worker en `127.0.0.1`.

## Puertos

| Servicio | URL local |
| :--- | :--- |
| Worker (`/notify`) | `http://127.0.0.1:18080` |
| Panel de `n1` | `http://127.0.0.1:18081` |
| Panel de `n2` | `http://127.0.0.1:18082` |
| Panel de `n3` | `http://127.0.0.1:18083` |
| Canales falsos (UI y control) | `http://127.0.0.1:18090` |

## Arrancar el laboratorio

1. Construye la imagen local del servicio con la etiqueta `heraldmesh:dev` (o define `HERALDMESH_IMAGE`):

   ```bash
   docker build -t heraldmesh:dev .
   ```

2. Levanta los servicios:

   ```bash
   docker compose -f deploy/lab/compose.yaml up --build
   ```

3. Consulta el código inicial de cada nodo en sus logs:

   ```bash
   docker compose -f deploy/lab/compose.yaml logs n1 n2 n3 | findstr setup_code
   ```

   En Linux/macOS sustituye `findstr` por `grep`.

## Configurar los nodos en el panel

1. Abre `http://127.0.0.1:18081`, introduce el código de `n1` y elige **Crear clúster**:
   - **ID del nodo:** `n1`
   - **URL pública:** `http://n1:8080`
2. Desde la pantalla **Clúster** de `n1`, agrega `n2` con URL `http://n2:8080` y copia el código de invitación (`hm1_...`).
3. Abre `http://127.0.0.1:18082`, introduce el código de `n2`, elige **Unirse a un clúster** y pega la invitación.
4. Repite el paso anterior para `n3` (`http://n3:8080`) en `http://127.0.0.1:18083`.

## Datos para configurar los canales falsos en el panel

Los nodos confían en la autoridad generada por `canales` mediante `SSL_CERT_FILE=/certs/ca.crt` y alcanzan los servicios por alias de red de Docker.

### Telegram falso

- **Tipo:** `telegram`
- **Chat ID:** `-1001234` (o cualquier ID numérico / `@canal`)
- **Bot token:** `123456:lab-bot-token` (cualquier token con formato válido)

### Correo falso (TLS implícito, puerto 465)

- **Tipo:** `email`
- **Host:** `smtp.lab`
- **Puerto:** `465`
- **Seguridad:** `tls`
- **Usuario:** `lab`
- **Contraseña:** `lab-pass`
- **Remitente:** `avisos@lab.test`
- **Destinatarios:** `destino@lab.test`

### Correo falso (STARTTLS, puerto 587)

- Igual que el anterior, con **Puerto:** `587` y **Seguridad:** `starttls`.

## Enviar un mensaje de prueba

```bash
curl -X POST http://127.0.0.1:18080/notify \
  -H "Authorization: Bearer <tu-token>" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: lab-1" \
  -d '{"title":"Prueba","message":"Hola desde el laboratorio"}'
```

Revisa los mensajes recibidos en `http://127.0.0.1:18090`.

## Simular fallos en canales falsos

```bash
curl -X POST http://127.0.0.1:18090/behavior \
  -H "Content-Type: application/json" \
  -d '{"channel":"telegram","credential":"*","mode":"rate_limited","retry_after":5}'
```

Modos soportados: `ok`, `unauthorized`, `not_found`, `rate_limited`, `server_error`, `hang`, `refuse`.
Para volver al comportamiento normal:

```bash
curl -X DELETE http://127.0.0.1:18090/behavior
```

## Apagar y limpiar

```bash
docker compose -f deploy/lab/compose.yaml down -v
```
