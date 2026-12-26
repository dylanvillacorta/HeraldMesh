export const VIEWS = /** @type {const} */ (['mensajes', 'clientes', 'destinos', 'rutas', 'cluster']);
export const DEFAULT_VIEW = 'mensajes';

/**
 * Interpreta un hash de URL y devuelve una vista válida del panel.
 * @param {string} hash
 * @returns {'mensajes' | 'clientes' | 'destinos' | 'rutas' | 'cluster'}
 */
export function parseHash(hash) {
  const cleaned = String(hash ?? '')
    .replace(/^#\/?/, '')
    .split(/[?#]/)[0]
    .trim()
    .toLowerCase();

  if (VIEWS.includes(/** @type {any} */ (cleaned))) {
    return /** @type {any} */ (cleaned);
  }
  return DEFAULT_VIEW;
}

/**
 * @param {'mensajes' | 'clientes' | 'destinos' | 'rutas' | 'cluster'} view
 * @returns {string}
 */
export function viewHref(view) {
  return `#/${view}`;
}
