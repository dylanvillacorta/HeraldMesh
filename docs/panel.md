# Panel de HeraldMesh

Herramienta de operación para una persona que administra de uno a tres servidores. Debe dejar ver en segundos si algo
no se entregó y por qué. Consume la API de [contratos.md](contratos.md), sección 2.

## 1. Técnica

- Svelte 5 (runas) y Vite, en JavaScript con JSDoc. Dependencias: `svelte`, `vite` y `@sveltejs/vite-plugin-svelte`,
  nada más. Sin fuentes, imágenes ni scripts externos: la CSP solo permite el propio origen, y no se usan estilos ni
  scripts en línea en el HTML generado.
- Navegación por hash: `#/clientes`, `#/destinos`, `#/rutas`, `#/mensajes`, `#/cluster`. Pantalla inicial: mensajes.
- Un solo módulo hace las peticiones: trata 401 (vuelve al inicio de sesión), errores con `field` (junto al campo) y
  falta de red (aviso con reintento).
- Mensajes y clúster se refrescan cada 5 segundos mientras la pestaña está visible, sin perder posición, foco ni lo
  escrito en un formulario.

## 2. Pantallas

- **Asistente.** Pide el código del log y ofrece «Crear un clúster» o «Unirse a un clúster». Explica dónde ver el código
  (`docker compose logs heraldmesh`). Al crear, muestra la descarga de la copia de la clave y exige marcar «Ya guardé la
  copia» para continuar.
- **Inicio de sesión.** Usuario y contraseña; muestra el nombre del nodo si se conoce.
- **Clientes y tokens.** Lista de clientes con sus tokens. Crear, renombrar, deshabilitar y borrar clientes; generar,
  cambiar límite, pausar y revocar tokens. El token nuevo se muestra una vez, con botón de copiar y un ejemplo de
  `curl` listo para usar.
- **Destinos.** Tarjeta o fila por destino con su tipo y estado. Formulario según tipo. Botón «Enviar prueba» con el
  resultado a la vista. Los secretos guardados se muestran como puestos; dejarlos vacíos los conserva.
- **Rutas.** Se elige un token y se ven sus categorías con sus destinos; «Por defecto» siempre aparece primero. Aviso si
  un token no tiene ninguna ruta, porque respondería 422.
- **Mensajes.** Historial con filtros por estado, cliente, destino y categoría, y carga de más resultados. El detalle
  muestra el texto, el dueño y, por destino, estado, intentos, próximo intento y último error. «Reintentar» solo si
  algo falló.
- **Clúster.** Nodos con estado, último contacto, desvío de reloj y si están al día. «Agregar nodo» muestra el código con
  botón de copiar y su cuenta atrás. Editar dirección, deshabilitar y quitar. Avisos arriba, cambios descartados,
  estado del disco, cola e historial en días. «Volver a unirse» aparece cuando hay un aviso `rejoin_required` o
  `node_unauthorized`, y también en un menú secundario.

## 3. Comportamiento

- Las acciones que no se pueden deshacer (borrar, revocar, quitar nodo) piden confirmación con el nombre de lo
  afectado y su consecuencia. Quitar un nodo explica la rotación de clave y recuerda cambiar credenciales si el nodo
  pudo quedar en manos ajenas.
- Cada lista vacía dice qué es y ofrece la primera acción. El orden natural se sugiere: destino, cliente, token, ruta,
  prueba.
- Los botones muestran que están trabajando y evitan el doble envío. Los errores dicen qué pasó y qué hacer.
- Fechas en hora local, con valor relativo («hace 3 min») y el exacto en `title`.

## 4. Aspecto

- Sobrio y denso, propio de una consola: la información manda. Tema claro y oscuro según el sistema.
- Tipografía del sistema; cifras tabulares; monoespaciada solo para tokens, ID y códigos. Texto base de 14 a 15 px.
- Neutros con un tinte verde azulado muy leve y un único color de acento, verde azulado profundo, reservado a la acción
  principal, la selección y el foco. Los estados usan verde, ámbar y rojo, siempre con icono o texto además del color.
- Bordes finos y espacio en lugar de sombras y tarjetas anidadas. Sin degradados, sin adornos, sin emoji.
- Navegación lateral en pantallas anchas y barra superior en estrechas. Usable desde 360 px de ancho, sin
  desplazamiento horizontal de la página; las tablas se convierten en filas apiladas.
- Accesible: contraste AA, foco visible, todo con teclado, etiquetas reales en formularios, `<dialog>` nativo,
  resultados anunciados con `aria-live`, y sin animación si el sistema pide reducirla.
