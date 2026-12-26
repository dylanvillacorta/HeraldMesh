const exactFormatter = new Intl.DateTimeFormat('es', {
  dateStyle: 'medium',
  timeStyle: 'medium',
});

const dateOnlyFormatter = new Intl.DateTimeFormat('es', {
  dateStyle: 'short',
  timeStyle: 'short',
});

/**
 * Formatea una fecha RFC 3339 en hora local exacta para el atributo title.
 * @param {string | null | undefined} iso
 * @returns {string}
 */
export function formatExact(iso) {
  if (!iso) return 'Sin registro';
  const time = Date.parse(iso);
  if (!Number.isFinite(time)) return String(iso);
  return exactFormatter.format(new Date(time));
}

/**
 * Formatea una fecha RFC 3339 en hora local corta.
 * @param {string | null | undefined} iso
 * @returns {string}
 */
export function formatShortDate(iso) {
  if (!iso) return '—';
  const time = Date.parse(iso);
  if (!Number.isFinite(time)) return String(iso);
  return dateOnlyFormatter.format(new Date(time));
}

/**
 * Formatea una fecha RFC 3339 como valor relativo en español.
 * @param {string | null | undefined} iso
 * @param {number} [nowMs]
 * @returns {string}
 */
export function formatRelative(iso, nowMs = Date.now()) {
  if (!iso) return 'nunca';
  const target = Date.parse(iso);
  if (!Number.isFinite(target)) return String(iso);

  const diffSec = Math.round((nowMs - target) / 1000);
  const abs = Math.abs(diffSec);
  const isFuture = diffSec < 0;

  if (abs < 10) {
    return isFuture ? 'en unos segundos' : 'ahora mismo';
  }
  if (abs < 60) {
    return isFuture ? `en ${abs} s` : `hace ${abs} s`;
  }

  const mins = Math.round(abs / 60);
  if (mins < 60) {
    return isFuture ? `en ${mins} min` : `hace ${mins} min`;
  }

  const hours = Math.round(mins / 60);
  if (hours < 24) {
    return isFuture ? `en ${hours} h` : `hace ${hours} h`;
  }

  const days = Math.round(hours / 24);
  if (days < 30) {
    return isFuture ? `en ${days} d` : `hace ${days} d`;
  }

  const months = Math.round(days / 30);
  if (months < 12) {
    return isFuture ? `en ${months} mes${months === 1 ? '' : 'es'}` : `hace ${months} mes${months === 1 ? '' : 'es'}`;
  }

  const years = Math.round(days / 365);
  return isFuture ? `en ${years} año${years === 1 ? '' : 's'}` : `hace ${years} año${years === 1 ? '' : 's'}`;
}

/**
 * Cuenta atrás en formato MM:SS o HH:MM:SS.
 * @param {string | null | undefined} iso
 * @param {number} [nowMs]
 * @returns {string}
 */
export function formatCountdown(iso, nowMs = Date.now()) {
  if (!iso) return '00:00';
  const target = Date.parse(iso);
  if (!Number.isFinite(target)) return '00:00';
  const remainingSec = Math.max(0, Math.floor((target - nowMs) / 1000));
  if (remainingSec === 0) return 'caducado';

  const hours = Math.floor(remainingSec / 3600);
  const mins = Math.floor((remainingSec % 3600) / 60);
  const secs = remainingSec % 60;
  const pad = (n) => String(n).padStart(2, '0');
  if (hours > 0) {
    return `${pad(hours)}:${pad(mins)}:${pad(secs)}`;
  }
  return `${pad(mins)}:${pad(secs)}`;
}

/**
 * Formatea un desvío de reloj en milisegundos.
 * @param {number | null | undefined} ms
 * @returns {string}
 */
export function formatClockSkew(ms) {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) return '—';
  const rounded = Math.round(ms);
  const abs = Math.abs(rounded);
  const sign = rounded > 0 ? '+' : rounded < 0 ? '−' : '';
  if (abs < 1000) return `${sign}${abs} ms`;
  const secs = Math.round(abs / 1000);
  if (secs < 60) return `${sign}${secs} s`;
  const mins = Math.floor(secs / 60);
  const rem = secs % 60;
  return rem > 0 ? `${sign}${mins} min ${rem} s` : `${sign}${mins} min`;
}

/**
 * Formatea una duración en milisegundos.
 * @param {number | null | undefined} ms
 * @returns {string}
 */
export function formatDuration(ms) {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) return '—';
  if (ms < 1000) return `${Math.round(ms)} ms`;
  return `${(ms / 1000).toFixed(1).replace('.', ',')} s`;
}

/**
 * Formatea un número entero con separadores locales.
 * @param {number} n
 * @returns {string}
 */
export function formatNumber(n) {
  return new Intl.NumberFormat('es').format(n);
}
