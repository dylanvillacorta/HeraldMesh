const NODE_ID_RE = /^[a-z0-9](?:[a-z0-9-]{0,30}[a-z0-9])?$/;
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const IPV4_RE = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/;

/**
 * @param {string} hostname
 * @returns {boolean}
 */
export function isLocalOrPrivateHost(hostname) {
  const host = hostname.toLowerCase().replace(/^\[|\]$/g, '');
  if (!host) return false;
  if (host === 'localhost' || host === '::1') return true;
  if (host.startsWith('fc') || host.startsWith('fd') || host.startsWith('fe80:')) return true;
  if (!host.includes('.') && !host.includes(':')) return true;

  const ipv4 = host.match(IPV4_RE);
  if (ipv4) {
    const a = Number(ipv4[1]);
    const b = Number(ipv4[2]);
    if (a === 127 || a === 10) return true;
    if (a === 172 && b >= 16 && b <= 31) return true;
    if (a === 192 && b === 168) return true;
    if (a === 169 && b === 254) return true;
  }
  return false;
}

/**
 * Normaliza un código inicial de 8 caracteres al formato XXXX-XXXX.
 * @param {string} value
 * @returns {string}
 */
export function normalizeSetupCode(value) {
  const compact = String(value ?? '')
    .trim()
    .toUpperCase()
    .replace(/-/g, '');
  if (compact.length === 8) {
    return `${compact.slice(0, 4)}-${compact.slice(4)}`;
  }
  return String(value ?? '').trim().toUpperCase();
}

/**
 * @param {string} value
 * @returns {string | null}
 */
export function validateSetupCode(value) {
  const clean = String(value ?? '').trim().toUpperCase();
  if (!clean) return 'Escribe el código de configuración que aparece en el log.';
  const compact = clean.replace(/-/g, '');
  if (!/^[A-Z0-9]{8}$/.test(compact)) {
    return 'El código debe tener 8 caracteres en formato XXXX-XXXX.';
  }
  return null;
}

/**
 * @param {string} value
 * @returns {string | null}
 */
export function validateUsername(value) {
  const clean = String(value ?? '').trim();
  if (!clean) return 'Escribe un nombre de usuario.';
  if (clean.length < 2 || clean.length > 64) {
    return 'El usuario debe tener entre 2 y 64 caracteres.';
  }
  return null;
}

/**
 * @param {string} value
 * @returns {string | null}
 */
export function validatePassword(value) {
  const raw = String(value ?? '');
  if (!raw) return 'Escribe una contraseña.';
  if (raw.length < 12) return 'La contraseña debe tener al menos 12 caracteres.';
  if (raw.length > 128) return 'La contraseña no puede superar los 128 caracteres.';
  return null;
}

/**
 * @param {string} value
 * @returns {string | null}
 */
export function validateNodeId(value) {
  const clean = String(value ?? '').trim();
  if (!clean) return 'Escribe el nombre del nodo (por ejemplo, n1).';
  if (!NODE_ID_RE.test(clean)) {
    return 'Usa de 1 a 32 caracteres: letras minúsculas, números y guiones, sin empezar ni terminar con guion.';
  }
  return null;
}

/**
 * Valida la dirección pública de un nodo según la regla N2.
 * @param {string} value
 * @param {boolean} [required]
 * @returns {string | null}
 */
export function validateNodeUrl(value, required = false) {
  const clean = String(value ?? '').trim();
  if (!clean) {
    return required ? 'Indica la dirección pública del nodo (por ejemplo, https://n2.tudominio.com).' : null;
  }

  /** @type {URL} */
  let parsed;
  try {
    parsed = new URL(clean);
  } catch {
    return 'La dirección no es válida. Usa un formato como https://n1.tudominio.com.';
  }

  if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
    return 'La dirección debe empezar con https:// (o http:// solo en red local).';
  }
  if (parsed.username || parsed.password) {
    return 'La dirección no debe incluir usuario ni contraseña.';
  }
  if ((parsed.pathname && parsed.pathname !== '/') || parsed.search || parsed.hash) {
    return 'La dirección no debe incluir ruta, consulta ni fragmento.';
  }
  if (parsed.protocol === 'http:' && !isLocalOrPrivateHost(parsed.hostname)) {
    return 'Usa https:// para direcciones públicas. Solo se permite http:// hacia localhost, IP privada o un nombre sin puntos.';
  }
  return null;
}

/**
 * @param {string} value
 * @returns {string | null}
 */
export function validateInviteCode(value) {
  const clean = String(value ?? '').trim();
  if (!clean) return 'Pega el código de invitación que te dio el nodo existente.';
  if (!clean.startsWith('hm1_')) {
    return 'El código de invitación debe empezar por hm1_.';
  }
  return null;
}

/**
 * @param {string} value
 * @returns {string | null}
 */
export function validateClientName(value) {
  const clean = String(value ?? '').trim();
  if (!clean) return 'Escribe un nombre para el cliente.';
  if (clean.length > 80) return 'El nombre no puede superar los 80 caracteres.';
  return null;
}

/**
 * @param {string | number} value
 * @returns {string | null}
 */
export function validateRateLimit(value) {
  const num = Number(value);
  if (!Number.isInteger(num) || num < 1 || num > 6000) {
    return 'El límite debe ser un número entero entre 1 y 6000 mensajes por minuto.';
  }
  return null;
}

/**
 * @param {string} value
 * @returns {string | null}
 */
export function validateCategory(value) {
  const raw = String(value ?? '');
  if (raw !== raw.trim()) {
    return 'La categoría no puede tener espacios al inicio ni al final.';
  }
  if (raw.length > 64) {
    return 'La categoría no puede superar los 64 caracteres.';
  }
  return null;
}

/**
 * @param {string | number} value
 * @returns {string | null}
 */
export function validateHistoryDays(value) {
  const num = Number(value);
  if (!Number.isInteger(num) || num < 1 || num > 365) {
    return 'El historial debe ser un número entero entre 1 y 365 días.';
  }
  return null;
}

/**
 * Separa y limpia una lista de correos electrónicos.
 * @param {string} raw
 * @returns {string[]}
 */
export function parseRecipientList(raw) {
  return String(raw ?? '')
    .split(/[\n,;]+/)
    .map((item) => item.trim())
    .filter(Boolean);
}

/**
 * Valida un destino (Telegram o correo).
 * @param {Object} input
 * @param {string} input.name
 * @param {'telegram' | 'email'} input.type
 * @param {Record<string, any>} input.config
 * @param {Record<string, string>} input.secrets
 * @param {boolean} [isEdit]
 * @param {{ hasExistingPassword?: boolean }} [options]
 * @returns {Record<string, string>}
 */
export function validateDestination(input, isEdit = false, options = {}) {
  /** @type {Record<string, string>} */
  const errors = {};
  const name = String(input.name ?? '').trim();
  if (!name) {
    errors.name = 'Escribe un nombre para identificar este destino.';
  } else if (name.length > 80) {
    errors.name = 'El nombre no puede superar los 80 caracteres.';
  }

  if (input.type === 'telegram') {
    const chatId = String(input.config?.chat_id ?? '').trim();
    if (!chatId) {
      errors['config.chat_id'] = 'Indica el ID del chat, @canal o <chat>:<tema>.';
    }
    const botToken = String(input.secrets?.bot_token ?? '').trim();
    if (!isEdit && !botToken) {
      errors['secrets.bot_token'] = 'Escribe el token del bot entregado por @BotFather.';
    }
  } else if (input.type === 'email') {
    const host = String(input.config?.host ?? '').trim();
    if (!host) {
      errors['config.host'] = 'Indica el servidor SMTP (por ejemplo, smtp.ejemplo.com).';
    }

    const port = Number(input.config?.port);
    if (!Number.isInteger(port) || port < 1 || port > 65535) {
      errors['config.port'] = 'El puerto debe ser un número entero entre 1 y 65535.';
    }

    const security = input.config?.security;
    if (!['tls', 'starttls', 'none'].includes(security)) {
      errors['config.security'] = 'Elige un tipo de cifrado válido.';
    }

    const username = String(input.config?.username ?? '').trim();
    const password = String(input.secrets?.password ?? '');
    const hasPassword = Boolean(password) || (isEdit && Boolean(options.hasExistingPassword));
    if (security === 'none' && (username || hasPassword) && host && host.toLowerCase() !== 'localhost' && host !== '127.0.0.1') {
      errors['config.security'] = 'No se permiten credenciales sin cifrado fuera de localhost. Usa TLS o STARTTLS.';
    }

    const from = String(input.config?.from ?? '').trim();
    if (!from) {
      errors['config.from'] = 'Indica la dirección del remitente.';
    } else if (!EMAIL_RE.test(from)) {
      errors['config.from'] = 'La dirección del remitente no parece válida.';
    }

    const toList = Array.isArray(input.config?.to) ? input.config.to : parseRecipientList(input.config?.to);
    if (toList.length === 0) {
      errors['config.to'] = 'Añade al menos un destinatario.';
    } else if (toList.length > 20) {
      errors['config.to'] = 'Puedes añadir como máximo 20 destinatarios por destino.';
    } else if (toList.some((addr) => !EMAIL_RE.test(addr))) {
      errors['config.to'] = 'Revisa los correos de destino: alguno no tiene un formato válido.';
    }
  }

  return errors;
}
