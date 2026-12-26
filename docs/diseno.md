# Diseño de HeraldMesh v0.0.1

Resuelve lo que [especificacion.md](especificacion.md) deja abierto. Cada regla lleva un código para poder citarla en
los prompts, las pruebas y la revisión. Las formas exactas de los JSON están en [contratos.md](contratos.md).

## 1. Modelo de configuración replicada

- **R1. Registro.** Todo lo replicado (nodos, clientes, tokens, destinos, rutas, administradores) comparte una
  cabecera: tipo, ID, versión, nodo que lo editó, fecha de edición, marca de borrado y linaje.
- **R2. Linaje.** Lista de los últimos 16 pares (versión, nodo) por los que pasó el registro. Sirve para distinguir
  «estoy atrasado» de «hubo dos ediciones a la vez».
- **R3. Edición local.** Sube la versión en 1, pone el ID del nodo propio y la fecha, y agrega el par al linaje.
- **R4. Orden de fusión.** Gana la versión más alta; en empate, el ID de nodo mayor (comparación de texto). La fusión
  da el mismo resultado sin importar el orden en que lleguen los cambios ni cuántas veces lleguen.
- **R5. Borrado definitivo.** En clientes, tokens, destinos, rutas y administradores, un registro borrado gana a uno
  no borrado **aunque este tenga una versión mayor**; así un token revocado no revive por una edición simultánea. Los
  ID son aleatorios y no se reutilizan. En nodos manda solo R4, para poder readmitir un nombre con otra invitación.
- **R6. Marca de borrado.** Conserva cabecera y nombre visible (o prefijo del token y su cliente). Se eliminan
  secretos, hash de contraseña y configuración del canal. No caduca.
- **R7. Borrado en cascada.** Borrar un cliente borra sus tokens y las rutas de estos; borrar o revocar un token borra
  sus rutas; borrar un destino borra sus rutas. Todo en la misma transacción. Una ruta que apunta a algo borrado se
  ignora.
- **R8. Conflicto visible.** Hay conflicto cuando el registro perdedor no aparece en el linaje del ganador. El nodo que
  lo detecta guarda localmente tipo, ID, nombre, nodos y versiones de ambos, y un resumen de los campos descartados
  sin secretos. El panel lo lista y permite descartarlo. Si el linaje del ganador ya está recortado (R2) y su par más
  antiguo es posterior al perdedor, no se puede saber: se trata como atraso, no como conflicto.
- **R9. Guardar desde el panel.** Primero la transacción en SQLite, luego la memoria, luego `config_push`. Si el disco
  falla, la API responde error y no cambia nada.
- **R10. Guardar desde otro nodo.** Se aplica en memoria aunque el disco falle; se reintenta la escritura y el panel
  avisa.
- **R11. Lectura.** `/notify` nunca lee SQLite para validar el token ni para buscar destinos: usa una copia inmutable
  en memoria que se reemplaza entera con cada cambio.
- **R12. ID.** Los nodos usan su nombre como ID (`n1`): de 1 a 32 caracteres `a-z`, `0-9` y `-`, sin guion al inicio
  ni al final. El resto usa 16 bytes aleatorios en hexadecimal, con prefijo de tipo: `cl_`, `tk_`, `ds_`, `rt_`,
  `ad_`.
- **R13. Token pausado o revocado.** Pausar es `enabled = false` y se puede deshacer. Revocar es borrar (R5) y no se
  puede deshacer. Un cliente deshabilitado invalida todos sus tokens. En todos los casos `/notify` responde 401.

## 2. Clave del clúster y cifrado

- **C1. Archivo.** `/data/cluster.key`, permisos 0600, escritura atómica (archivo temporal, `fsync`, renombrar).
  Contiene la época, la clave actual y la clave anterior.
- **C2. Época.** Número que sube en 1 con cada rotación. Cada clave tiene un `key_id` público derivado de ella, que no
  la revela.
- **C3. Derivación.** HKDF-SHA256 con etiquetas distintas por uso: una por nodo emisor para `/sync`, una para el
  almacenamiento, una para las invitaciones y una para envolver claves en la rotación.
- **C4. Sobre de `/sync`.** AES-256-GCM con nonce aleatorio de 12 bytes. Se autentican como datos asociados: versión
  del formato, sentido (petición o respuesta), `key_id`, emisor, receptor, hora e ID de petición. La respuesta usa la
  clave del nodo que responde y el mismo ID, de modo que no sirve para otra petición.
- **C5. Rechazo.** Se responde 404 con cuerpo vacío, igual en todos los casos: sobre ilegible, `key_id` desconocido,
  emisor desconocido o borrado, receptor distinto del nodo propio, desvío mayor de 60 segundos, ID repetido o
  contenido alterado. La hora y el ID se comprueban **después** de autenticar, para que un tercero no pueda llenar la
  memoria de ID.
- **C6. Repetición.** Los ID se recuerdan 150 segundos. Tras reiniciar se pierde esa memoria, así que se rechaza
  cualquier petición con hora anterior al arranque del proceso. Límite aceptado: un sobre capturado de un nodo con el
  reloj adelantado se puede repetir una vez tras un reinicio, dentro de esos 60 segundos; fusionar dos veces lo mismo no
  cambia nada.
- **C7. Almacenamiento.** `secret_enc` y `payload_enc` llevan delante el `key_id` y autentican el ID de su registro,
  para que un secreto no pueda moverse a otra fila.
- **C8. Identidad del nodo.** Cada nodo genera un par X25519. La pública va en `nodes`; la privada, en `local`,
  cifrada con la clave de almacenamiento.
- **C9. Reloj.** En cada respuesta de otro nodo, incluidos los 404, se compara la cabecera `Date` con la hora propia.
  Si la respuesta trae un sobre válido, se usa la hora del sobre, porque Cloudflare pone su propia `Date`.
  Un desvío mayor de 30 segundos produce un aviso en el panel; mayor de 60, un aviso grave.
- **C10. Límite de `/sync`.** Cuerpo de hasta 16 MB. Plazo de 10 segundos por petición saliente, salvo que se indique
  otro. El cliente no sigue redirecciones. Quien no tiene la clave no puede agotar la memoria ni las conexiones:
  todos los cuerpos de `/sync` que se están leyendo comparten un máximo de 32 MB, contado por lo que de verdad se ha
  recibido y no por lo declarado; todo cuerpo, también el pequeño, debe llegar a un ritmo mínimo; y una conexión que
  aún espera su cuerpo se puede cerrar para atender a otra. Una petición con el cuerpo completo nunca se corta. El
  puerto público admite 512 conexiones a la vez.

## 3. Unión y retiro de nodos

- **N1. Requisito.** Para invitar, el nodo que invita debe tener dirección pública. Si no la tiene, la API lo dice y el
  panel ofrece ponerla.
- **N2. Direcciones válidas.** `https://` siempre; `http://` solo hacia `localhost`, IP privada o de loopback, o un
  nombre sin puntos (red de Docker). Sin usuario, ruta, consulta ni fragmento.
- **N3. Código.** Prefijo `hm1_` y, en base64url, la dirección del nodo que invita, el nombre asignado y un secreto de
  32 bytes. Solo se guarda el hash del secreto. Una invitación nueva para el mismo nombre anula la anterior.
  El secreto vive solo en la memoria del nodo que invita: si se reinicia, sus invitaciones sin usar se borran y el panel
  no las muestra.
- **N4. `join`.** Va cifrado con una clave derivada del secreto, así que quien no tenga el código no lee ni la
  petición ni la respuesta. El nodo que invita marca el código como usado **antes** de responder. Si no puede
  guardarlo en disco, rechaza la unión.
- **N5. Respuesta de `join`.** Nombre y dirección asignados, clave del clúster con su época y todos los registros de
  configuración, con sus secretos.
- **N6. Alta.** El nodo que invita crea o actualiza el registro del nodo nuevo con su clave pública y lo reparte con
  `config_push`. El nodo nuevo guarda todo, empieza a sincronizar y pide el digest de inmediato.
- **N7. Nombre en uso.** No se puede invitar con el nombre de un nodo activo salvo que se marque que es una readmisión
  (`rejoin: true`). Un nombre retirado sí se puede volver a usar.
- **N8. Volver a unirse.** Un nodo ya configurado puede pegar un código nuevo desde su pantalla de clúster. Conserva
  sus mensajes y fusiona la configuración con R4 y R5.
- **N9. Quitar un nodo.** Un nodo no puede quitarse a sí mismo. Al quitar otro: se marca como borrado, se le avisa con
  la clave vieja (mejor esfuerzo, 3 segundos), se genera la clave nueva con época + 1 y se reparte con `key_rotate`. Las
  invitaciones sin usar para ese nombre quedan anuladas, también en los demás nodos cuando reciben el borrado.
- **N10. `key_rotate`.** Va en un sobre cifrado con la clave anterior. Dentro, la clave nueva va envuelta con una clave
  derivada del secreto X25519 entre el nodo que rota y el que recibe. El nodo retirado conoce la clave anterior, pero
  no puede abrir el envoltorio ni fabricar uno válido en nombre de otro. Incluye la lista de registros de nodos.
- **N11. Reparto.** Se reintenta cada 5 segundos durante 2 minutos. El nodo que no lo reciba queda marcado como «debe
  volver a unirse».
- **N12. Aceptación.** `key_rotate` es la única operación que se acepta con la clave anterior. Se adopta si su par
  (época, nodo que rota) es mayor que el actual. El nodo que rota debe ser el emisor del sobre. Cada nodo ejecuta una
  sola rotación o adopción a la vez.
- **N13. Rotaciones simultáneas.** Gana el par (época, nodo) mayor. El nodo que pierde adopta la clave ganadora y, si
  el nodo que él retiró sigue recibiendo la clave ganadora, vuelve a rotar con época + 1. Si otro nodo contesta con un
  par mayor, no ha confirmado esa clave: conoce una ganadora que está por llegar. La lista de registros de nodos de
  `key_rotate` es la del momento en que empezó esa rotación, es decir, la de los nodos que reciben la clave, y no cambia
  en los reintentos. Quien adopta la clave la compara con lo que sabe: si en ella figura vivo un nodo que él mismo borró
  con una versión mayor, ese nodo tiene la clave y hay que volver a rotar, aunque la rotación propia hubiera terminado o
  el proceso se hubiera reiniciado. Un nodo readmitido después de terminada la rotación no se vuelve a quitar. Si un
  nodo rota otra vez antes de terminar el reparto, a cada pendiente le envía la clave nueva en un sobre con la última
  clave que ese nodo tiene, también si ya se le había marcado como «debe volver a unirse».
  **Límite.** Volver a rotar le toca solo a quien borró al nodo. Con hasta tres nodos, lo que admite esta versión, basta
  salvo en los retiros cruzados: dos nodos incomunicados que se quitan entre sí, o cada uno a otro distinto. Entonces
  vale la lista de quien tenga el par mayor; quien quede fuera vuelve a unirse, y el administrador revisa la lista de
  nodos y repite el retiro que falte, lo que crea otra clave.
- **N14. Recifrado.** Al adoptar una clave, el nodo escribe primero `cluster.key` con la actual y la anterior, y después
  vuelve a cifrar secretos, mensajes y clave privada en una transacción. Si se corta a la mitad, al arrancar lee con
  cualquiera de las dos y termina el trabajo. La clave anterior se conserva 3 minutos desde la adopción, también tras un
  reinicio, y solo se borra si ya no queda nada cifrado con ella. Si no se puede escribir `cluster.key`, quien inicia la
  rotación la cancela sin cambiar nada, y quien la recibe la adopta en memoria, avisa y reintenta la escritura cada 5
  segundos. Si falla el recifrado, la rotación sigue y el recifrado se reintenta cada 5 segundos hasta que no quede nada
  con la clave anterior. Nunca se descarta una clave con la que todavía hay algo cifrado: mientras sea así, el nodo no
  inicia otra rotación ni adopta otra clave, y quien rota lo reintenta.
- **N15. Nodo retirado.** Al enterarse de su retiro, deja de aceptar `/notify` (503) y lo muestra en el panel. Sigue
  enviando los mensajes que ya tenía.
- **N16. Nodo deshabilitado.** Sigue sincronizando configuración, pero no recibe copias, no releva y responde 503 en
  `/notify`. Sirve para mantenimiento. Sus mensajes pendientes los cede al siguiente nodo habilitado, igual que en L6; si
  ninguno los acepta, los termina él.
- **N17. Sin autenticación mutua.** Si un nodo recibe 404 en `/sync` de otro cuya ruta `/health` sí responde, el panel
  avisa que quizá deba volver a unirse o revisar su reloj.

## 4. Mensajes

### 4.1 Aceptación en `/notify`

- **M1. Orden de comprobación.** Método y ruta; nodo operativo (configurado, habilitado, no retirado, no apagándose:
  si no, 503); token (401); límite (429); tamaño (413); JSON (400); idempotencia (200, 202, 409, 422); destinos (422);
  capacidad (503).
- **M2. Cuerpo.** Objeto JSON en UTF-8 de hasta 65 536 bytes. `message` obligatorio y no vacío tras quitar espacios.
  `title` opcional, hasta 256 caracteres. `category` opcional, hasta 64 caracteres. Los campos desconocidos se
  ignoran; un tipo equivocado o contenido tras el objeto es 400.
- **M3. `Idempotency-Key`.** De 1 a 255 caracteres ASCII visibles; si no cumple, 400. Si falta, el nodo genera una y la
  devuelve en la respuesta.
- **M4. Identidad.** ID = SHA-256 de (ID del token, clave), 32 caracteres hexadecimales. La huella del contenido se
  calcula sobre título, mensaje y categoría ya leídos, no sobre los bytes del JSON.
- **M5. Ventana de 24 horas.** Pasadas 24 horas desde la creación, la misma clave crea un mensaje nuevo; el anterior se
  conserva en el historial con otro ID (`<id>-<fecha unix>`). Dos mensajes con el mismo ID cuyas fechas de creación
  difieren 24 horas o más son mensajes distintos, aunque el contenido sea igual, también al llegar por `msg_put`: nunca
  se fusionan sus estados, y el resultado de un envío del anterior nunca se anota en el nuevo. Lo que siguiera pendiente
  en el anterior queda fallido con motivo `caducado`: un mensaje archivado no vuelve a enviarse solo.
- **M6. Categoría.** Se usan los destinos habilitados de la ruta (token, categoría). Sin categoría, los de la ruta por
  defecto (categoría vacía). Una categoría sin ruta es 422; **no** cae a la ruta por defecto, para que el error se vea.
- **M7. Repetición con la misma clave y contenido.** Se responde según el estado: terminado, 200 o 422; pendiente con
  copia confirmada, 202; pendiente sin garantía, se espera hasta 5 segundos como la primera vez.
- **M8. Repetición en otro nodo.** Si el nodo tiene solo la copia y la reserva del dueño sigue vigente, responde 202
  (dos nodos lo tienen). Si la reserva venció, toma el mensaje y lo trata como propio.
- **M9. Resultado mixto.** Si todos los destinos terminaron, unos enviados y otros rechazados de forma definitiva, y
  aún no se había respondido, la respuesta es 422 con el detalle: no se cumple «enviado a todos» y reintentar no
  sirve. Si ya se había respondido 202, el fallo queda en el panel.
- **M10. Primera condición que se cumpla.** Se responde en cuanto termina el envío o en cuanto otro nodo confirma la
  copia, lo que ocurra antes. Si el cliente corta la conexión, el envío continúa.
- **M11. Límite por token.** Cubo de fichas con capacidad igual al límite por minuto. `Retry-After` en segundos
  enteros, mínimo 1. El token define su límite entre 1 y 6 000.
- **M12. Tokens inválidos.** Hasta 60 por minuto en todo el nodo; después, 429 a los inválidos. Los válidos no se ven
  afectados.
- **M13. Capacidad.** 10 000 mensajes propios pendientes y 32 MB de contenido en memoria, contando también el de los
  terminados que aún no se pueden liberar (M14). Al superar cualquiera, 503.
  Las copias de otros nodos cuentan aparte, hasta 20 000 y 32 MB; llena, no se confirma la copia.
- **M14. Memoria.** Un mensaje terminado conserva su contenido en memoria solo mientras falte escribirlo en disco o
  falten confirmaciones de `msg_done`. Después queda un resumen (ID, huella, fechas, dueño, turno y estados) hasta
  cumplir 24 horas desde su creación. El detalle, el historial y el reintento manual toman el contenido de SQLite. Un
  resumen nunca se escribe encima del mensaje completo, nunca se envía a otro nodo ni a un destino y nunca cuenta como
  copia de un mensaje pendiente.

### 4.2 Envío

- **E1. Aislamiento.** Un destino lento o caído no retrasa a los demás. Hasta 4 envíos simultáneos por destino. Cada
  intento tiene un plazo de 15 segundos.
- **E2. Clasificación.** Definitivo: 400, 401, 403 y 404 de Telegram; 5xx de SMTP, incluidas credenciales rechazadas;
  configuración inválida. Temporal: todo lo demás (red, TLS, DNS, plazo vencido, 429, 5xx de Telegram, 4xx de SMTP).
  Ante la duda, temporal.
- **E3. Esperas.** 5, 15, 45 y 120 segundos tras cada fallo temporal; después, 300. Si el canal pide esperar más, manda
  el canal, hasta un máximo de una hora.
- **E4. Mensajes largos en Telegram.** Más de 4 096 unidades UTF-16 se parte en varios mensajes, por saltos de línea o
  espacios si es posible. Un reintento en el mismo nodo sigue desde la primera parte sin enviar.
- **E5. Formato.** Telegram: título en la primera línea, línea en blanco y mensaje, en texto plano. Correo: título como
  asunto (sin título, `Notificación de <cliente>`) y mensaje como texto plano. El contenido nunca se interpreta como
  HTML, Markdown ni plantilla.
- **E6. Correo con varios destinatarios.** Es un solo destino. Si algún destinatario tiene un error temporal, se
  reintenta; si solo quedan errores definitivos, el destino queda fallido con el detalle. En el mismo nodo, un
  reintento no repite a los destinatarios que ya lo recibieron ni a los que tuvieron un error definitivo.
- **E7. Destino borrado o deshabilitado con envíos pendientes.** Queda fallido, con el motivo.
- **E8. Caducidad.** A las 24 horas de la creación (o del último reintento manual), lo pendiente queda fallido con
  motivo `caducado`.
- **E9. Errores guardados.** `last_error` no contiene token del bot, contraseña, dirección con credenciales ni
  contenido del mensaje. Se recorta a 500 caracteres.

### 4.3 Copias, reserva y relevo

- **L1. Turno.** Cada mensaje lleva un número de turno que empieza en 0 y sube en 1 cada vez que cambia de dueño. Ante
  dos dueños, manda el turno mayor; en empate, el ID de nodo mayor. El que pierde pasa a tener una copia.
- **L2. Copia.** `msg_put` va a todos los nodos habilitados a la vez. Se confirma cuando está en memoria, sin esperar
  al disco. Si falla, se reintenta cada 5 segundos mientras el mensaje siga pendiente, también con los nodos que faltan
  cuando otro ya confirmó. La garantía del 202 vale mientras al menos un nodo tenga la copia confirmada. Si el receptor
  conoce un turno o un dueño que gana al recibido, responde `stale`, esté terminado o no; quien envió consulta
  `msg_state` a ese nodo antes de seguir.
- **L3. Misma clave, otro contenido.** Si el receptor ya tiene ese ID con otra huella, responde `conflict` y no cuenta
  como copia. Si el cliente aún espera, recibe 409 y se cancelan los envíos que no empezaron, que quedan fallidos con
  el motivo. Un mensaje en conflicto no se reserva, no se releva y no envía `msg_done`: el del otro nodo es distinto.
- **L4. Reserva.** El dueño envía cada 10 segundos la lista de ID y turnos que sigue enviando. El receptor contesta qué
  ID no conoce (el dueño los vuelve a copiar) y cuáles tiene con un turno mayor (el dueño los cede). Si la reserva trae
  un turno que gana al conocido, el receptor anota como dueño a quien la envía, pero sus estados siguen siendo del turno
  en que los recibió: así, el `msg_put` que llegue después con el turno nuevo gana (L10). La lista incluye siempre todos
  los mensajes del dueño; una respuesta lenta de un nodo no deja ninguno sin renovar.
- **L5. Relevo.** El orden es la lista de nodos habilitados, ordenada por ID y circular desde el dueño. El primero tras
  el dueño releva a los 30 segundos sin renovación; el siguiente, a los 60. Antes de relevar consulta `msg_state` a los
  demás con un plazo de 2 segundos, por si ya se envió. Si contesta el propio dueño y lo sigue teniendo, cuenta como una
  renovación. Si no queda ningún otro nodo habilitado, porque el dueño se retiró o se deshabilitó, releva igual.
- **L6. Cesión.** Tras tres fallos temporales seguidos de un destino en el mismo dueño, este entrega el mensaje al
  siguiente nodo con `msg_put`, turno + 1 y el estado de cada destino. Espera a que no haya envíos en curso de ese
  mensaje. Si el siguiente no responde, prueba con el que sigue; si ninguno, continúa él.
- **L7. Primer intento tras un relevo o cesión.** Es inmediato si ese nodo aún no lo había intentado; si ya lo intentó,
  respeta la espera pendiente. Un `Retry-After` del canal se respeta siempre.
- **L8. Contador de intentos.** Viaja con el mensaje: las esperas de E3 no se reinician al cambiar de dueño.
- **L9. `msg_done`.** Se envía al terminar cada destino y se reintenta hasta 10 minutos a los nodos que no confirmen.
  El dueño mantiene la reserva del mensaje mientras falte alguna confirmación en ese plazo. A un nodo que no tiene
  confirmada la copia se le envía, en vez de `msg_done`, un `msg_put` con el estado final: así todos conocen el
  resultado y la clave de idempotencia. Una confirmación solo vale para el turno y los estados que se enviaron: lo que
  cambió mientras la petición estaba en curso se vuelve a enviar.
- **L10. Fusión de estados.** `sent` es final y gana siempre: un envío que termina bien se anota aunque entretanto ese
  destino figurara como fallido. Entre los demás manda el turno mayor; con el mismo turno,
  `failed` gana a `pending`.
- **L11. Al arrancar.** Carga pendientes y claves de las últimas 24 horas desde SQLite y consulta `msg_state` a los
  demás con un plazo de 3 segundos. Lo que otro nodo ya terminó no se reenvía; lo que otro nodo posee con turno mayor
  queda como copia; el resto se envía.
- **L12. Apagado ordenado.** Con SIGTERM: `/notify` responde 503, se esperan hasta 10 segundos los envíos en curso, se
  ceden los pendientes al siguiente nodo que responda, se vacía la escritura a SQLite y se cierra. No empieza ningún
  envío nuevo ni acepta copias. Todo el apagado cabe en 25 segundos, sea cual sea el número de pendientes.
- **L13. Reintento manual.** Vuelve a poner en pendiente los destinos fallidos, con intentos en 0, turno + 1 y 24 horas
  nuevas. Se puede hacer desde cualquier nodo que tenga el mensaje.

## 5. Almacenamiento

- **S0. Permisos.** La base y sus archivos auxiliares se crean solo para el usuario del servicio (0600).
- **S1. Escritura.** Los mensajes se escriben en segundo plano por lotes. El envío y la respuesta nunca esperan a
  SQLite.
- **S2. Disco con error.** El nodo sigue funcionando desde memoria, anota el error una vez por minuto en el log, avisa
  en el panel y reintenta cada 5 segundos. Al recuperarse escribe el estado actual de todo lo pendiente.
- **S3. Arranque sin escritura.** Si la base existe pero no se puede abrir para escribir, se lee desde una copia
  temporal o en modo inmutable y el nodo funciona en modo degradado: envía mensajes, no permite cambios de
  configuración y lo avisa.
- **S4. Migraciones.** Numeradas, en una transacción cada una. Una base de una versión futura impide arrancar, con un
  mensaje claro.
- **S5. Historial.** 30 días por defecto, entre 1 y 365, ajustable en la pantalla de clúster **para cada nodo**. La
  purga corre al arrancar y cada hora, y solo borra mensajes terminados.
- **S6. Nodo sin configurar.** Con `/data` vacío, el nodo arranca en modo asistente: `/health` responde, `/notify` y
  `/sync` no aceptan nada (503 y 404) y el panel muestra el asistente.
- **S7. Datos incoherentes.** Si existe la base configurada pero falta `cluster.key`, o ninguna clave abre los
  secretos, el nodo no arranca y explica cómo restaurar la copia de la clave.
- **S8. Asistente interrumpido.** Crear o unirse queda hecho del todo o no queda hecho. Tras un fallo o un corte en
  cualquier paso, el nodo sigue sin configurar y se puede repetir. La base se prepara con un nombre temporal y se
  renombra al final; un `cluster.key` sin base cuenta como nodo sin configurar y, antes de crear otro, se guarda una
  copia con la fecha en el nombre. Los archivos `-wal` y `-shm` que queden de una base que ya no está se apartan igual,
  porque SQLite los aplicaría a la base nueva.

- **S9. Consumo.** El servicio cabe en un servidor pequeño: en reposo no pasa de unas decenas de MB, también tras el
  asistente, un inicio de sesión o un pico de carga, porque devuelve al sistema la memoria que ya no usa; y con todas
  las colas llenas se queda por debajo del límite que fija `compose.yaml` (384 MB). El reposo crece con los mensajes de
  las últimas 24 horas, por los resúmenes de M14. `compose.yaml` también limita los búferes de red del contenedor, que
  cuentan en ese límite; supone que quien se conecta es `cloudflared`, en la misma máquina. Los registros de los contenedores rotan y
  tienen tope. El espacio que libera la purga se reutiliza.

## 6. Panel y API privada

- **P1. Código inicial.** Ocho caracteres sin ambiguos, en formato `XXXX-XXXX`. Se imprime en el log en cada arranque
  sin configurar, y cambia en cada arranque. Tras 10 intentos fallidos se genera otro y se imprime.
- **P2. Contraseña.** De 12 a 128 caracteres. Argon2id con 64 MB, 3 iteraciones y 1 hilo; un cálculo a la vez.
- **P3. Sesión.** ID aleatorio de 32 bytes; en SQLite solo su hash. Dura 12 horas y no se comparte entre nodos. Si el
  disco falla, la sesión vive en memoria. Cookie `hm_session` con `HttpOnly`, `SameSite=Strict` y `Path=/`.
- **P4. Origen.** Todo método distinto de `GET` y `HEAD` exige la cabecera `Origin` con el mismo host y puerto que
  `Host`; si falta o no coincide, 403. Vale también para `/api/setup` y `/api/login`. En todos los métodos, `Host` debe
  ser `localhost` o una dirección IP; con cualquier otro nombre, 403: así una página ajena no puede hacer que su dominio
  apunte al panel.
- **P5. Fuerza bruta.** Diez intentos fallidos de inicio de sesión por minuto en el nodo; después, 429. Un usuario
  inexistente tarda lo mismo que una contraseña errónea.
- **P6. Cabeceras.** `Content-Security-Policy` que solo permite el propio origen, `X-Content-Type-Options: nosniff`,
  `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`; `Cache-Control: no-store` en `/api`.
- **P7. Secretos.** La API devuelve solo si están puestos; del token de Telegram, además, los últimos 4 caracteres. Al
  editar, un secreto ausente o vacío conserva el anterior.
- **P8. Prueba de destino.** Envía un mensaje fijo en el momento, sin cola ni historial, y devuelve el resultado y si
  el error es temporal o definitivo.
- **P9. Escucha.** Fuera de Docker, el panel escucha por defecto en `127.0.0.1:8081`. La imagen lo abre en
  `0.0.0.0:8081` porque Compose lo publica solo en `127.0.0.1`.

## 7. Registros

- **G1. Formato.** `log/slog` en JSON por la salida estándar.
- **G2. Contenido.** ID de mensaje, de token y de destino, nodo, estado, intentos y duración. Nunca token, clave de
  idempotencia, título, mensaje, secretos, clave del clúster, código de invitación ni cuerpo de peticiones. El código
  inicial de P1 es la única excepción.

## 8. Fuera de la v0.0.1

WhatsApp y otros canales, plantillas, estadísticas, recepción de respuestas, varios administradores, cambio de
contraseña desde el panel, métricas de Prometheus y cambio de puertos desde el panel.
