/**
 * @typedef {Object} ApiErrorPayload
 * @property {string} code
 * @property {string} message
 * @property {string | null} field
 */

export class ApiError extends Error {
  /**
   * @param {Object} params
   * @param {number} params.status
   * @param {string} params.code
   * @param {string} params.message
   * @param {string | null} [params.field]
   * @param {boolean} [params.isNetworkError]
   * @param {number | null} [params.retryAfter]
   */
  constructor({ status, code, message, field = null, isNetworkError = false, retryAfter = null }) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
    this.field = field;
    this.isNetworkError = isNetworkError;
    this.retryAfter = retryAfter;
  }
}

const PUBLIC_PATHS = new Set(['/api/setup', '/api/login']);

/**
 * Crea un cliente HTTP para la API privada de HeraldMesh.
 * @param {Object} [options]
 * @param {typeof fetch} [options.fetchImpl]
 * @param {() => void} [options.onUnauthorized]
 * @param {() => void} [options.onNotConfigured]
 * @param {(err: ApiError) => void} [options.onNetworkError]
 * @param {() => void} [options.onNetworkRecovered]
 */
export function createApiClient(options = {}) {
  const fetchImpl = options.fetchImpl ?? globalThis.fetch?.bind(globalThis);
  const onUnauthorized = options.onUnauthorized ?? (() => {});
  const onNotConfigured = options.onNotConfigured ?? (() => {});
  const onNetworkError = options.onNetworkError ?? (() => {});
  const onNetworkRecovered = options.onNetworkRecovered ?? (() => {});

  /**
   * @param {string} path
   * @param {Object} [init]
   * @param {string} [init.method]
   * @param {unknown} [init.body]
   * @param {AbortSignal} [init.signal]
   * @param {boolean} [init.suppressUnauthorized]
   * @returns {Promise<any>}
   */
  async function request(path, init = {}) {
    const method = init.method ?? 'GET';
    /** @type {Record<string, string>} */
    const headers = {
      Accept: 'application/json',
    };
    let body;
    if (init.body !== undefined) {
      headers['Content-Type'] = 'application/json';
      body = JSON.stringify(init.body);
    }

    /** @type {Response} */
    let response;
    try {
      response = await fetchImpl(path, {
        method,
        headers,
        body,
        credentials: 'same-origin',
        signal: init.signal,
      });
    } catch (cause) {
      if (cause instanceof Error && cause.name === 'AbortError') {
        throw cause;
      }
      const err = new ApiError({
        status: 0,
        code: 'network_error',
        message: 'No se pudo conectar con el servidor. Comprueba que el servicio esté activo y vuelve a intentarlo.',
        isNetworkError: true,
      });
      onNetworkError(err);
      throw err;
    }

    onNetworkRecovered();

    if (response.status === 204) {
      return null;
    }

    let payload = null;
    const contentType = response.headers.get('content-type') ?? '';
    if (contentType.includes('application/json')) {
      try {
        payload = await response.json();
      } catch {
        payload = null;
      }
    }

    if (!response.ok) {
      const errObj = payload && typeof payload === 'object' && payload.error ? payload.error : null;
      const code = typeof errObj?.code === 'string' ? errObj.code : `http_${response.status}`;
      const field = typeof errObj?.field === 'string' ? errObj.field : null;
      const retryHeader = response.headers.get('retry-after');
      const retryAfter = retryHeader && /^\d+$/.test(retryHeader.trim()) ? Number(retryHeader.trim()) : null;
      const message =
        typeof errObj?.message === 'string' && errObj.message.trim()
          ? errObj.message
          : defaultHttpMessage(response.status, retryAfter);

      const apiError = new ApiError({
        status: response.status,
        code,
        message,
        field,
        retryAfter,
      });

      const basePath = path.split('?')[0];
      if (response.status === 401 && !PUBLIC_PATHS.has(basePath) && !init.suppressUnauthorized) {
        onUnauthorized();
      } else if (response.status === 409 && code === 'not_configured') {
        onNotConfigured();
      }

      throw apiError;
    }

    return payload;
  }

  return {
    request,
    get: (path, init) => request(path, { ...init, method: 'GET' }),
    post: (path, body, init) => request(path, { ...init, method: 'POST', body }),
    put: (path, body, init) => request(path, { ...init, method: 'PUT', body }),
    patch: (path, body, init) => request(path, { ...init, method: 'PATCH', body }),
    del: (path, init) => request(path, { ...init, method: 'DELETE' }),
  };
}

/**
 * @param {number} status
 * @param {number | null} retryAfter
 * @returns {string}
 */
function defaultHttpMessage(status, retryAfter) {
  if (status === 401) {
    return 'Tu sesión ha caducado o no es válida. Inicia sesión de nuevo.';
  }
  if (status === 403) {
    return 'El servidor rechazó la petición por seguridad (origen no autorizado). Recarga la página desde su dirección original.';
  }
  if (status === 404) {
    return 'No se encontró el recurso solicitado. Puede haber sido eliminado desde otro nodo.';
  }
  if (status === 429) {
    return retryAfter
      ? `Demasiados intentos seguidos. Espera ${retryAfter} segundos y vuelve a probar.`
      : 'Demasiados intentos seguidos. Espera un momento y vuelve a probar.';
  }
  if (status === 507) {
    return 'No se pudo guardar en disco. Revisa el espacio disponible y los permisos de escritura.';
  }
  if (status >= 500) {
    return 'Error interno del servidor. Intenta de nuevo en unos segundos y revisa los registros si continúa.';
  }
  return `La petición falló (código ${status}).`;
}
