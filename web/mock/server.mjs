import http from 'node:http';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const DEFAULT_DIST_DIR = path.resolve(__dirname, '../dist');

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.json': 'application/json; charset=utf-8',
  '.woff2': 'font/woff2',
  '.txt': 'text/plain; charset=utf-8',
};

const NODE_ID_RE = /^[a-z0-9](?:[a-z0-9-]{0,30}[a-z0-9])?$/;
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const IPV4_RE = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/;

function isLocalOrPrivateHost(hostname) {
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

function isoOffset(msOffset) {
  return new Date(Date.now() + msOffset).toISOString();
}

function randomHex(bytes = 8) {
  return crypto.randomBytes(bytes).toString('hex');
}

function randomTokenSecret() {
  return `nt_${crypto.randomBytes(32).toString('base64url')}`;
}

function randomInviteCode(url, inviter, nodeId) {
  const payload = {
    u: url,
    i: inviter,
    n: nodeId,
    s: crypto.randomBytes(32).toString('base64url'),
  };
  return `hm1_${Buffer.from(JSON.stringify(payload)).toString('base64url')}`;
}

function createSeedState({ unconfigured = false, autoLogin = false } = {}) {
  const now = 0;
  const setupCode = 'ABCD-EFGH';
  const adminUser = 'admin';
  const adminPass = 'heraldmesh-demo-2026';

  if (unconfigured) {
    return {
      configured: false,
      setupCode,
      admin: { username: '', password: '' },
      self: 'n1',
      epoch: 1,
      key_id: 'a1b2c3d4e5f60718',
      state: 'ok',
      sessions: new Set(),
      clients: [],
      destinations: [],
      routes: [],
      messages: [],
      nodes: [],
      invites: [],
      conflicts: [],
      warnings: [],
      rotation: null,
      queue: { owned: 0, copies: 0, capacity: 10000 },
      disk: { ok: true, read_only: false, error: null },
      settings: { history_days: 30 },
    };
  }

  const sessions = new Set();
  if (autoLogin) {
    sessions.add('demo-session');
  }

  const clients = [
    {
      id: 'cl_01servidores0001',
      name: 'Servidores de producción',
      enabled: true,
      updated_at: isoOffset(-2 * 3600_000),
      updated_by: 'n1',
      tokens: [
        {
          id: 'tk_01prod0000000001',
          client_id: 'cl_01servidores0001',
          prefix: 'nt_AbCd',
          rate_limit: 60,
          enabled: true,
          updated_at: isoOffset(-2 * 3600_000),
          updated_by: 'n1',
        },
        {
          id: 'tk_01pausado0000002',
          client_id: 'cl_01servidores0001',
          prefix: 'nt_PqRs',
          rate_limit: 120,
          enabled: false,
          updated_at: isoOffset(-24 * 3600_000),
          updated_by: 'n2',
        },
      ],
    },
    {
      id: 'cl_02respaldos00002',
      name: 'Respaldos nocturnos y tareas automatizadas con nombre especialmente largo para probar ajuste',
      enabled: true,
      updated_at: isoOffset(-6 * 3600_000),
      updated_by: 'n1',
      tokens: [
        {
          id: 'tk_02sinrutas000003',
          client_id: 'cl_02respaldos00002',
          prefix: 'nt_XyZ9',
          rate_limit: 30,
          enabled: true,
          updated_at: isoOffset(-45 * 60_000),
          updated_by: 'n1',
        },
      ],
    },
    {
      id: 'cl_03heredado000003',
      name: 'Sistema heredado (deshabilitado)',
      enabled: false,
      updated_at: isoOffset(-5 * 86400_000),
      updated_by: 'n2',
      tokens: [
        {
          id: 'tk_03old00000000004',
          client_id: 'cl_03heredado000003',
          prefix: 'nt_Old1',
          rate_limit: 15,
          enabled: true,
          updated_at: isoOffset(-5 * 86400_000),
          updated_by: 'n2',
        },
      ],
    },
  ];

  const destinations = [
    {
      id: 'ds_01telegram000001',
      name: 'Guardia en Telegram',
      type: 'telegram',
      enabled: true,
      updated_at: isoOffset(-3 * 3600_000),
      updated_by: 'n1',
      config: { chat_id: '-1001928374650' },
      secrets: { bot_token: { set: true, hint: 'x9Zk' } },
    },
    {
      id: 'ds_02correo00000002',
      name: 'Equipo de operaciones (correo)',
      type: 'email',
      enabled: true,
      updated_at: isoOffset(-2 * 86400_000),
      updated_by: 'n2',
      config: {
        host: 'smtp.ejemplo.com',
        port: 587,
        security: 'starttls',
        username: 'alertas@ejemplo.com',
        from: 'alertas@ejemplo.com',
        from_name: 'HeraldMesh',
        to: ['ops@ejemplo.com', 'guardia@ejemplo.com'],
      },
      secrets: { password: { set: true, hint: null } },
    },
    {
      id: 'ds_03canaldeshab003',
      name: 'Canal de pruebas (deshabilitado)',
      type: 'telegram',
      enabled: false,
      updated_at: isoOffset(-7 * 86400_000),
      updated_by: 'n1',
      config: { chat_id: '@pruebas_heraldmesh' },
      secrets: { bot_token: { set: true, hint: '7mQa' } },
    },
  ];

  const routes = [
    {
      id: 'rt_01def_tg',
      token_id: 'tk_01prod0000000001',
      category: '',
      destination_id: 'ds_01telegram000001',
    },
    {
      id: 'rt_02alert_tg',
      token_id: 'tk_01prod0000000001',
      category: 'alertas',
      destination_id: 'ds_01telegram000001',
    },
    {
      id: 'rt_03alert_em',
      token_id: 'tk_01prod0000000001',
      category: 'alertas',
      destination_id: 'ds_02correo00000002',
    },
    {
      id: 'rt_04resumen_em',
      token_id: 'tk_01prod0000000001',
      category: 'resumen-diario',
      destination_id: 'ds_02correo00000002',
    },
  ];

  const messages = [
    {
      id: 'msg_01failed0000000000000000000001',
      created_at: isoOffset(-4 * 60_000),
      expires_at: isoOffset(23 * 3600_000 + 56 * 60_000),
      token_id: 'tk_01prod0000000001',
      token_prefix: 'nt_AbCd',
      client_id: 'cl_01servidores0001',
      client_name: 'Servidores de producción',
      category: 'alertas',
      title: 'Falló el respaldo nocturno en srv-db-01',
      message:
        'El trabajo de copia completa terminó con código 2 después de 14 min.\nÚltimo error: espacio insuficiente en /mnt/backups.\n<script>alert("no-ejecutar")</script> Revisa el volumen y vuelve a lanzar la tarea.',
      status: 'failed',
      owner: 'n1',
      turn: 1,
      deliveries: [
        {
          destination_id: 'ds_01telegram000001',
          destination_name: 'Guardia en Telegram',
          type: 'telegram',
          status: 'failed',
          attempts: 1,
          next_at: null,
          last_error: 'Telegram rechazó el envío (401 Unauthorized): el token del bot fue revocado o es inválido.',
          updated_at: isoOffset(-3 * 60_000),
        },
        {
          destination_id: 'ds_02correo00000002',
          destination_name: 'Equipo de operaciones (correo)',
          type: 'email',
          status: 'failed',
          attempts: 3,
          next_at: null,
          last_error: 'SMTP 535 Authentication credentials invalid.',
          updated_at: isoOffset(-2 * 60_000),
        },
      ],
    },
    {
      id: 'msg_02partial000000000000000000002',
      created_at: isoOffset(-18 * 60_000),
      expires_at: isoOffset(23 * 3600_000 + 42 * 60_000),
      token_id: 'tk_01prod0000000001',
      token_prefix: 'nt_AbCd',
      client_id: 'cl_01servidores0001',
      client_name: 'Servidores de producción',
      category: 'alertas',
      title: 'Certificado TLS próximo a vencer en api-publica-eu-west-1.interna.ejemplo.com',
      message:
        'El certificado vence en 6 días. La renovación automática no pudo completar el desafío DNS-01 en el último intento.',
      status: 'partial',
      owner: 'n2',
      turn: 0,
      deliveries: [
        {
          destination_id: 'ds_01telegram000001',
          destination_name: 'Guardia en Telegram',
          type: 'telegram',
          status: 'sent',
          attempts: 1,
          next_at: null,
          last_error: null,
          updated_at: isoOffset(-17 * 60_000),
        },
        {
          destination_id: 'ds_02correo00000002',
          destination_name: 'Equipo de operaciones (correo)',
          type: 'email',
          status: 'failed',
          attempts: 2,
          next_at: null,
          last_error: 'SMTP 550 5.1.1 destinatario guardia@ejemplo.com rechazado por el servidor remoto.',
          updated_at: isoOffset(-16 * 60_000),
        },
      ],
    },
    {
      id: 'msg_03pending000000000000000000003',
      created_at: isoOffset(-90_000),
      expires_at: isoOffset(24 * 3600_000 - 90_000),
      token_id: 'tk_01prod0000000001',
      token_prefix: 'nt_AbCd',
      client_id: 'cl_01servidores0001',
      client_name: 'Servidores de producción',
      category: 'alertas',
      title: 'Alta latencia en base de datos principal',
      message: 'El p95 de consultas superó los 850 ms durante los últimos 5 minutos en cluster-prod-01.',
      status: 'pending',
      owner: 'n1',
      turn: 0,
      deliveries: [
        {
          destination_id: 'ds_01telegram000001',
          destination_name: 'Guardia en Telegram',
          type: 'telegram',
          status: 'sent',
          attempts: 1,
          next_at: null,
          last_error: null,
          updated_at: isoOffset(-80_000),
        },
        {
          destination_id: 'ds_02correo00000002',
          destination_name: 'Equipo de operaciones (correo)',
          type: 'email',
          status: 'pending',
          attempts: 2,
          next_at: isoOffset(45_000),
          last_error: 'Timeout al conectar con smtp.ejemplo.com:587 tras 15 s.',
          updated_at: isoOffset(-20_000),
        },
      ],
    },
    {
      id: 'msg_04long000000000000000000000004',
      created_at: isoOffset(-3 * 3600_000),
      expires_at: isoOffset(21 * 3600_000),
      token_id: 'tk_01prod0000000001',
      token_prefix: 'nt_AbCd',
      client_id: 'cl_01servidores0001',
      client_name: 'Servidores de producción',
      category: '',
      title:
        'Resumen_extremadamente_largo_sin_espacios_para_comprobar_que_el_panel_no_se_desborda_ni_en_360px_ni_en_1280px_0123456789abcdef',
      message:
        'Informe detallado del servicio:\n\n' +
        'Línea de prueba sin espacios: https://ejemplo.com/rutas/muy/largas/con/identificadores/1234567890abcdefghijklmnopqrstuvwxyz0123456789\n\n' +
        'Todo funcionó dentro de los márgenes esperados en los tres nodos.',
      status: 'sent',
      owner: 'n1',
      turn: 0,
      deliveries: [
        {
          destination_id: 'ds_01telegram000001',
          destination_name: 'Guardia en Telegram',
          type: 'telegram',
          status: 'sent',
          attempts: 1,
          next_at: null,
          last_error: null,
          updated_at: isoOffset(-3 * 3600_000 + 4000),
        },
      ],
    },
    {
      id: 'msg_05sent000000000000000000000005',
      created_at: isoOffset(-8 * 3600_000),
      expires_at: isoOffset(16 * 3600_000),
      token_id: 'tk_01prod0000000001',
      token_prefix: 'nt_AbCd',
      client_id: 'cl_01servidores0001',
      client_name: 'Servidores de producción',
      category: 'resumen-diario',
      title: 'Resumen diario completado',
      message: '0 incidentes graves. 142 mensajes entregados en las últimas 24 horas.',
      status: 'sent',
      owner: 'n2',
      turn: 0,
      deliveries: [
        {
          destination_id: 'ds_02correo00000002',
          destination_name: 'Equipo de operaciones (correo)',
          type: 'email',
          status: 'sent',
          attempts: 1,
          next_at: null,
          last_error: null,
          updated_at: isoOffset(-8 * 3600_000 + 3000),
        },
      ],
    },
  ];

  // Agregar mensajes adicionales para probar paginación ("Cargar más")
  for (let i = 6; i <= 58; i++) {
    const num = String(i).padStart(2, '0');
    messages.push({
      id: `msg_${num}hist0000000000000000000000${num}`,
      created_at: isoOffset(-(10 + i) * 3600_000),
      expires_at: isoOffset((24 - i) * 3600_000),
      token_id: 'tk_01prod0000000001',
      token_prefix: 'nt_AbCd',
      client_id: 'cl_01servidores0001',
      client_name: 'Servidores de producción',
      category: i % 3 === 0 ? 'alertas' : '',
      title: `Verificación automática #${i}`,
      message: `Control periódico completado correctamente en el ciclo ${i}.`,
      status: 'sent',
      owner: i % 2 === 0 ? 'n1' : 'n2',
      turn: 0,
      deliveries: [
        {
          destination_id: 'ds_01telegram000001',
          destination_name: 'Guardia en Telegram',
          type: 'telegram',
          status: 'sent',
          attempts: 1,
          next_at: null,
          last_error: null,
          updated_at: isoOffset(-(10 + i) * 3600_000 + 2000),
        },
      ],
    });
  }

  return {
    configured: true,
    setupCode,
    admin: { username: adminUser, password: adminPass },
    self: 'n1',
    epoch: 2,
    key_id: '7f9e2d4c8b1a0365',
    state: 'ok',
    sessions,
    clients,
    destinations,
    routes,
    messages,
    nodes: [
      {
        id: 'n1',
        url: 'https://n1.ejemplo.com',
        enabled: true,
        self: true,
        status: 'ok',
        last_ok_at: null,
        last_error: null,
        clock_skew_ms: 0,
        config_in_sync: true,
      },
      {
        id: 'n2',
        url: 'https://n2.ejemplo.com',
        enabled: true,
        self: false,
        status: 'ok',
        last_ok_at: isoOffset(-25_000),
        last_error: null,
        clock_skew_ms: 42_500,
        config_in_sync: false,
      },
      {
        id: 'n3',
        url: 'https://n3.ejemplo.com',
        enabled: true,
        self: false,
        status: 'unauthorized',
        last_ok_at: isoOffset(-3 * 3600_000),
        last_error: 'El nodo respondió 404 en /sync pero /health sí responde. Puede requerir volver a unirse.',
        clock_skew_ms: -71_000,
        config_in_sync: false,
      },
    ],
    invites: [
      {
        node_id: 'n4',
        url: 'https://n4.ejemplo.com',
        expires_at: isoOffset(14 * 60_000 + 20_000),
      },
    ],
    conflicts: [
      {
        id: 'cf_01clientname0001',
        kind: 'client',
        record_id: 'cl_01servidores0001',
        name: 'Servidores de producción',
        winner_node: 'n2',
        winner_version: 4,
        loser_node: 'n1',
        loser_version: 4,
        discarded: { name: 'Servidores principales' },
        detected_at: isoOffset(-55 * 60_000),
      },
    ],
    warnings: [
      {
        code: 'node_unauthorized',
        severity: 'critical',
        node_id: 'n3',
        message: 'El nodo n3 rechaza la sincronización mientras responde en /health. Revisa su reloj o vuelve a unirlo.',
      },
      {
        code: 'clock_skew',
        severity: 'warning',
        node_id: 'n2',
        message: 'El reloj de n2 está adelantado unos 43 s respecto a n1. Activa NTP para evitar rechazos.',
      },
    ],
    rotation: {
      epoch: 2,
      pending: [],
      failed: ['n3'],
    },
    queue: { owned: 1, copies: 3, capacity: 10000 },
    disk: { ok: true, read_only: false, error: null },
    settings: { history_days: 30 },
    _now: now,
  };
}

function sendJson(res, status, body, extraHeaders = {}) {
  const data = JSON.stringify(body);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
    'X-Frame-Options': 'DENY',
    'Referrer-Policy': 'no-referrer',
    ...extraHeaders,
  });
  res.end(data);
}

function sendError(res, status, code, message, field = null, extraHeaders = {}) {
  sendJson(res, status, { error: { code, message, field } }, extraHeaders);
}

function sendNoContent(res, extraHeaders = {}) {
  res.writeHead(204, {
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
    'X-Frame-Options': 'DENY',
    'Referrer-Policy': 'no-referrer',
    ...extraHeaders,
  });
  res.end();
}

function parseCookies(header) {
  /** @type {Record<string, string>} */
  const out = {};
  if (!header) return out;
  for (const part of header.split(';')) {
    const idx = part.indexOf('=');
    if (idx === -1) continue;
    const key = part.slice(0, idx).trim();
    const val = part.slice(idx + 1).trim();
    out[key] = decodeURIComponent(val);
  }
  return out;
}

async function readJson(req) {
  const chunks = [];
  for await (const chunk of req) {
    chunks.push(chunk);
  }
  const raw = Buffer.concat(chunks).toString('utf8').trim();
  if (!raw) return {};
  return JSON.parse(raw);
}

function sanitizeMessageSummary(msg) {
  const { message: _omitted, ...rest } = msg;
  return rest;
}

function checkSession(req, state) {
  const cookies = parseCookies(req.headers.cookie);
  const sid = cookies.hm_session;
  return Boolean(sid && state.sessions.has(sid));
}

function makeSessionCookie(sid) {
  return `hm_session=${encodeURIComponent(sid)}; HttpOnly; SameSite=Strict; Path=/`;
}

function clearSessionCookie() {
  return 'hm_session=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0';
}

function validateUrl(url) {
  try {
    const parsed = new URL(url);
    if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') return false;
    if (parsed.username || parsed.password || parsed.search || parsed.hash) return false;
    if (parsed.pathname && parsed.pathname !== '/') return false;
    if (parsed.protocol === 'http:' && !isLocalOrPrivateHost(parsed.hostname)) return false;
    return true;
  } catch {
    return false;
  }
}

function validateDestinationConfig(type, config, secrets, existingHasPassword = false) {
  if (type === 'telegram') {
    const chatId = String(config?.chat_id ?? '').trim();
    if (!chatId) {
      return { field: 'config.chat_id', message: 'El ID del chat o canal es obligatorio.' };
    }
    return null;
  }
  const host = String(config?.host ?? '').trim();
  if (!host) {
    return { field: 'config.host', message: 'El servidor SMTP es obligatorio.' };
  }
  const port = Number(config?.port);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    return { field: 'config.port', message: 'El puerto debe estar entre 1 y 65535.' };
  }
  const security = config?.security;
  if (!['tls', 'starttls', 'none'].includes(security)) {
    return { field: 'config.security', message: 'Tipo de cifrado inválido.' };
  }
  const username = String(config?.username ?? '').trim();
  const hasPassword = Boolean(secrets?.password) || existingHasPassword;
  if (security === 'none' && (username || hasPassword) && host.toLowerCase() !== 'localhost' && host !== '127.0.0.1') {
    return { field: 'config.security', message: 'No se permiten credenciales sin cifrado fuera de localhost.' };
  }
  const from = String(config?.from ?? '').trim();
  if (!EMAIL_RE.test(from)) {
    return { field: 'config.from', message: 'Remitente inválido.' };
  }
  const toList = Array.isArray(config?.to) ? config.to : [];
  if (toList.length === 0 || toList.length > 20 || toList.some((addr) => !EMAIL_RE.test(String(addr)))) {
    return { field: 'config.to', message: 'Indica entre 1 y 20 destinatarios válidos.' };
  }
  return null;
}

export function createMockServer(options = {}) {
  const unconfigured = Boolean(options.unconfigured);
  const autoLogin = Boolean(options.autoLogin);
  const distDir = options.distDir ?? DEFAULT_DIST_DIR;
  const state = createSeedState({ unconfigured, autoLogin });

  async function handleApi(req, res, urlObj) {
    const pathname = urlObj.pathname;
    const method = req.method ?? 'GET';

    // Setup
    if (pathname === '/api/setup' && method === 'GET') {
      return sendJson(res, 200, { configured: state.configured });
    }

    if (pathname === '/api/setup' && method === 'POST') {
      if (state.configured) {
        return sendError(res, 409, 'already_configured', 'Este nodo ya está configurado.');
      }
      let body;
      try {
        body = await readJson(req);
      } catch {
        return sendError(res, 400, 'invalid_json', 'El cuerpo no es un JSON válido.');
      }
      const code = String(body.code ?? '').trim().toUpperCase();
      if (code !== state.setupCode) {
        return sendError(res, 401, 'invalid_setup_code', 'El código del log no es válido.', 'code');
      }

      if (body.mode === 'create') {
        const username = String(body.username ?? '').trim();
        const password = String(body.password ?? '');
        const nodeId = String(body.node_id ?? '').trim();
        const nodeUrl = body.url ? String(body.url).trim() : null;

        if (!username) return sendError(res, 422, 'validation', 'Escribe un usuario.', 'username');
        if (password.length < 12 || password.length > 128) {
          return sendError(res, 422, 'validation', 'La contraseña debe tener entre 12 y 128 caracteres.', 'password');
        }
        if (!NODE_ID_RE.test(nodeId)) {
          return sendError(res, 422, 'validation', 'Nombre de nodo inválido.', 'node_id');
        }
        if (nodeUrl && !validateUrl(nodeUrl)) {
          return sendError(res, 422, 'validation', 'Dirección pública inválida.', 'url');
        }

        state.configured = true;
        state.self = nodeId;
        state.admin = { username, password };
        state.nodes = [
          {
            id: nodeId,
            url: nodeUrl,
            enabled: true,
            self: true,
            status: 'ok',
            last_ok_at: null,
            last_error: null,
            clock_skew_ms: 0,
            config_in_sync: true,
          },
        ];
        if (!nodeUrl) {
          state.warnings = [
            {
              code: 'no_public_url',
              severity: 'warning',
              node_id: nodeId,
              message: 'Este nodo no tiene dirección pública; no podrá invitar a otros hasta configurarla.',
            },
          ];
        }
        const sid = randomHex(16);
        state.sessions.add(sid);
        const keyContent = JSON.stringify(
          {
            format: 1,
            epoch: 1,
            rotated_by: nodeId,
            key: crypto.randomBytes(32).toString('base64'),
            previous: null,
          },
          null,
          2
        );
        return sendJson(
          res,
          201,
          {
            node_id: nodeId,
            username,
            key_file: { name: `heraldmesh-${nodeId}-cluster.key`, content: keyContent },
          },
          { 'Set-Cookie': makeSessionCookie(sid) }
        );
      }

      if (body.mode === 'join') {
        const invite = String(body.invite ?? '').trim();
        if (!invite.startsWith('hm1_')) {
          return sendError(res, 422, 'invalid_invite', 'El código de invitación no es válido.', 'invite');
        }
        state.configured = true;
        state.self = 'n2';
        state.admin = { username: 'admin', password: 'heraldmesh-demo-2026' };
        state.nodes = [
          {
            id: 'n1',
            url: 'https://n1.ejemplo.com',
            enabled: true,
            self: false,
            status: 'ok',
            last_ok_at: isoOffset(-5_000),
            last_error: null,
            clock_skew_ms: 120,
            config_in_sync: true,
          },
          {
            id: 'n2',
            url: 'https://n2.ejemplo.com',
            enabled: true,
            self: true,
            status: 'ok',
            last_ok_at: null,
            last_error: null,
            clock_skew_ms: 0,
            config_in_sync: true,
          },
        ];
        return sendJson(res, 200, { node_id: 'n2', nodes: ['n1', 'n2'] });
      }

      return sendError(res, 422, 'validation', 'Modo de configuración inválido.', 'mode');
    }

    // Login
    if (pathname === '/api/login' && method === 'POST') {
      if (!state.configured) {
        return sendError(res, 409, 'not_configured', 'Completa primero el asistente inicial.');
      }
      let body;
      try {
        body = await readJson(req);
      } catch {
        return sendError(res, 400, 'invalid_json', 'El cuerpo no es un JSON válido.');
      }
      if (body.username !== state.admin.username || body.password !== state.admin.password) {
        return sendError(res, 401, 'invalid_credentials', 'Usuario o contraseña incorrectos.');
      }
      const sid = randomHex(16);
      state.sessions.add(sid);
      return sendJson(
        res,
        200,
        { username: state.admin.username, node_id: state.self },
        { 'Set-Cookie': makeSessionCookie(sid) }
      );
    }

    // Rutas protegidas
    if (!state.configured) {
      return sendError(res, 409, 'not_configured', 'Completa primero el asistente inicial.');
    }
    if (!checkSession(req, state)) {
      return sendError(res, 401, 'unauthorized', 'Debes iniciar sesión para continuar.');
    }

    if (pathname === '/api/session' && method === 'GET') {
      return sendJson(res, 200, { username: state.admin.username, node_id: state.self });
    }

    if (pathname === '/api/logout' && method === 'POST') {
      const cookies = parseCookies(req.headers.cookie);
      if (cookies.hm_session) state.sessions.delete(cookies.hm_session);
      return sendNoContent(res, { 'Set-Cookie': clearSessionCookie() });
    }

    // Clientes y tokens
    if (pathname === '/api/clients' && method === 'GET') {
      const sorted = [...state.clients].sort((a, b) => a.name.localeCompare(b.name, 'es'));
      return sendJson(res, 200, { clients: sorted });
    }

    if (pathname === '/api/clients' && method === 'POST') {
      const body = await readJson(req).catch(() => null);
      if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
      const name = String(body.name ?? '').trim();
      if (!name || name.length > 80) {
        return sendError(res, 422, 'validation', 'El nombre debe tener entre 1 y 80 caracteres.', 'name');
      }
      const client = {
        id: `cl_${randomHex(8)}`,
        name,
        enabled: true,
        updated_at: isoOffset(0),
        updated_by: state.self,
        tokens: [],
      };
      state.clients.push(client);
      return sendJson(res, 201, client);
    }

    const clientMatch = pathname.match(/^\/api\/clients\/([^/]+)$/);
    if (clientMatch) {
      const client = state.clients.find((c) => c.id === clientMatch[1]);
      if (!client) return sendError(res, 404, 'not_found', 'Cliente no encontrado.');
      if (method === 'GET') return sendJson(res, 200, client);
      if (method === 'PATCH') {
        const body = await readJson(req).catch(() => null);
        if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
        if (body.name !== undefined) {
          const name = String(body.name).trim();
          if (!name || name.length > 80) {
            return sendError(res, 422, 'validation', 'El nombre debe tener entre 1 y 80 caracteres.', 'name');
          }
          client.name = name;
        }
        if (body.enabled !== undefined) client.enabled = Boolean(body.enabled);
        client.updated_at = isoOffset(0);
        client.updated_by = state.self;
        return sendJson(res, 200, client);
      }
      if (method === 'DELETE') {
        const tokenIds = new Set(client.tokens.map((t) => t.id));
        state.routes = state.routes.filter((r) => !tokenIds.has(r.token_id));
        state.clients = state.clients.filter((c) => c.id !== client.id);
        return sendNoContent(res);
      }
    }

    const tokensMatch = pathname.match(/^\/api\/clients\/([^/]+)\/tokens$/);
    if (tokensMatch) {
      const client = state.clients.find((c) => c.id === tokensMatch[1]);
      if (!client) return sendError(res, 404, 'not_found', 'Cliente no encontrado.');
      if (method === 'GET') return sendJson(res, 200, { tokens: client.tokens });
      if (method === 'POST') {
        const body = await readJson(req).catch(() => null);
        if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
        const rateLimit = body.rate_limit === undefined ? 60 : Number(body.rate_limit);
        if (!Number.isInteger(rateLimit) || rateLimit < 1 || rateLimit > 6000) {
          return sendError(res, 422, 'validation', 'El límite debe estar entre 1 y 6000.', 'rate_limit');
        }
        const secret = randomTokenSecret();
        const token = {
          id: `tk_${randomHex(8)}`,
          client_id: client.id,
          prefix: secret.slice(0, 7),
          rate_limit: rateLimit,
          enabled: true,
          updated_at: isoOffset(0),
          updated_by: state.self,
        };
        client.tokens.push(token);
        return sendJson(res, 201, { token, secret });
      }
    }

    const tokenMatch = pathname.match(/^\/api\/clients\/([^/]+)\/tokens\/([^/]+)$/);
    if (tokenMatch) {
      const client = state.clients.find((c) => c.id === tokenMatch[1]);
      if (!client) return sendError(res, 404, 'not_found', 'Cliente no encontrado.');
      const token = client.tokens.find((t) => t.id === tokenMatch[2]);
      if (!token) return sendError(res, 404, 'not_found', 'Token no encontrado.');
      if (method === 'PATCH') {
        const body = await readJson(req).catch(() => null);
        if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
        if (body.rate_limit !== undefined) {
          const rateLimit = Number(body.rate_limit);
          if (!Number.isInteger(rateLimit) || rateLimit < 1 || rateLimit > 6000) {
            return sendError(res, 422, 'validation', 'El límite debe estar entre 1 y 6000.', 'rate_limit');
          }
          token.rate_limit = rateLimit;
        }
        if (body.enabled !== undefined) token.enabled = Boolean(body.enabled);
        token.updated_at = isoOffset(0);
        token.updated_by = state.self;
        return sendJson(res, 200, token);
      }
      if (method === 'DELETE') {
        client.tokens = client.tokens.filter((t) => t.id !== token.id);
        state.routes = state.routes.filter((r) => r.token_id !== token.id);
        return sendNoContent(res);
      }
    }

    // Destinos
    if (pathname === '/api/destinations' && method === 'GET') {
      return sendJson(res, 200, { destinations: state.destinations });
    }

    if (pathname === '/api/destinations' && method === 'POST') {
      const body = await readJson(req).catch(() => null);
      if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
      const name = String(body.name ?? '').trim();
      if (!name || name.length > 80) {
        return sendError(res, 422, 'validation', 'El nombre debe tener entre 1 y 80 caracteres.', 'name');
      }
      if (body.type !== 'telegram' && body.type !== 'email') {
        return sendError(res, 422, 'validation', 'Tipo de destino inválido.', 'type');
      }
      const cfgErr = validateDestinationConfig(body.type, body.config, body.secrets, false);
      if (cfgErr) {
        return sendError(res, 422, 'validation', cfgErr.message, cfgErr.field);
      }
      if (body.type === 'telegram') {
        const botToken = String(body.secrets?.bot_token ?? '').trim();
        if (!botToken) {
          return sendError(res, 422, 'validation', 'El token del bot es obligatorio.', 'secrets.bot_token');
        }
        const dest = {
          id: `ds_${randomHex(8)}`,
          name,
          type: 'telegram',
          enabled: true,
          updated_at: isoOffset(0),
          updated_by: state.self,
          config: { chat_id: String(body.config?.chat_id ?? '').trim() },
          secrets: { bot_token: { set: true, hint: botToken.slice(-4) } },
        };
        state.destinations.push(dest);
        return sendJson(res, 201, dest);
      }
      const from = String(body.config?.from ?? '').trim();
      const dest = {
        id: `ds_${randomHex(8)}`,
        name,
        type: 'email',
        enabled: true,
        updated_at: isoOffset(0),
        updated_by: state.self,
        config: {
          host: String(body.config?.host ?? '').trim(),
          port: Number(body.config?.port ?? 587),
          security: body.config?.security ?? 'starttls',
          username: String(body.config?.username ?? ''),
          from,
          from_name: String(body.config?.from_name ?? ''),
          to: Array.isArray(body.config?.to) ? body.config.to : [],
        },
        secrets: {
          password: { set: Boolean(body.secrets?.password), hint: null },
        },
      };
      state.destinations.push(dest);
      return sendJson(res, 201, dest);
    }

    const destTestMatch = pathname.match(/^\/api\/destinations\/([^/]+)\/test$/);
    if (destTestMatch && method === 'POST') {
      const dest = state.destinations.find((d) => d.id === destTestMatch[1]);
      if (!dest) return sendError(res, 404, 'not_found', 'Destino no encontrado.');
      if (!dest.enabled) {
        return sendJson(res, 200, {
          ok: false,
          duration_ms: 48,
          error: 'El destino está deshabilitado. Habilítalo para enviar una prueba.',
          kind: 'permanent',
        });
      }
      return sendJson(res, 200, {
        ok: true,
        duration_ms: 212,
        error: null,
        kind: null,
      });
    }

    const destMatch = pathname.match(/^\/api\/destinations\/([^/]+)$/);
    if (destMatch) {
      const dest = state.destinations.find((d) => d.id === destMatch[1]);
      if (!dest) return sendError(res, 404, 'not_found', 'Destino no encontrado.');
      if (method === 'GET') return sendJson(res, 200, dest);
      if (method === 'PATCH') {
        const body = await readJson(req).catch(() => null);
        if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
        if (body.name !== undefined) {
          const name = String(body.name).trim();
          if (!name || name.length > 80) {
            return sendError(res, 422, 'validation', 'El nombre debe tener entre 1 y 80 caracteres.', 'name');
          }
          dest.name = name;
        }
        if (body.config !== undefined) {
          const existingHasPass = dest.type === 'email' && Boolean(dest.secrets?.password?.set);
          const cfgErr = validateDestinationConfig(dest.type, body.config, body.secrets, existingHasPass);
          if (cfgErr) {
            return sendError(res, 422, 'validation', cfgErr.message, cfgErr.field);
          }
          dest.config = body.config;
        }
        if (body.enabled !== undefined) dest.enabled = Boolean(body.enabled);
        if (body.secrets) {
          if (dest.type === 'telegram' && body.secrets.bot_token) {
            dest.secrets.bot_token = { set: true, hint: String(body.secrets.bot_token).slice(-4) };
          }
          if (dest.type === 'email' && body.secrets.password) {
            dest.secrets.password = { set: true, hint: null };
          }
        }
        dest.updated_at = isoOffset(0);
        dest.updated_by = state.self;
        return sendJson(res, 200, dest);
      }
      if (method === 'DELETE') {
        state.destinations = state.destinations.filter((d) => d.id !== dest.id);
        state.routes = state.routes.filter((r) => r.destination_id !== dest.id);
        return sendNoContent(res);
      }
    }

    // Rutas
    if (pathname === '/api/routes' && method === 'GET') {
      return sendJson(res, 200, { routes: state.routes });
    }

    if (pathname === '/api/routes' && method === 'PUT') {
      const body = await readJson(req).catch(() => null);
      if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
      const tokenId = String(body.token_id ?? '');
      const tokenExists = state.clients.some((c) => c.tokens.some((t) => t.id === tokenId));
      if (!tokenExists) {
        return sendError(res, 404, 'not_found', 'Token no encontrado.', 'token_id');
      }
      const category = String(body.category ?? '');
      if (category !== category.trim() || category.length > 64) {
        return sendError(res, 422, 'validation', 'Categoría inválida.', 'category');
      }
      const rawDestIds = Array.isArray(body.destination_ids) ? body.destination_ids : [];
      const destIds = Array.from(new Set(rawDestIds));
      for (const destId of destIds) {
        if (!state.destinations.some((d) => d.id === destId)) {
          return sendError(res, 404, 'not_found', `Destino ${destId} no encontrado.`, 'destination_ids');
        }
      }
      state.routes = state.routes.filter(
        (r) => !(r.token_id === tokenId && r.category === category)
      );
      const created = destIds.map((destId) => ({
        id: `rt_${randomHex(6)}`,
        token_id: tokenId,
        category,
        destination_id: destId,
      }));
      state.routes.push(...created);
      return sendJson(res, 200, { routes: created });
    }

    const routeMatch = pathname.match(/^\/api\/routes\/([^/]+)$/);
    if (routeMatch && method === 'DELETE') {
      state.routes = state.routes.filter((r) => r.id !== routeMatch[1]);
      return sendNoContent(res);
    }

    // Mensajes
    if (pathname === '/api/messages' && method === 'GET') {
      const status = urlObj.searchParams.get('status') ?? '';
      const clientId = urlObj.searchParams.get('client_id') ?? '';
      const destId = urlObj.searchParams.get('destination_id') ?? '';
      const category = urlObj.searchParams.get('category') ?? '';
      const before = urlObj.searchParams.get('before') ?? '';
      const limitRaw = Number(urlObj.searchParams.get('limit') ?? '50');
      const limit = Number.isInteger(limitRaw) && limitRaw >= 1 && limitRaw <= 200 ? limitRaw : 50;

      let filtered = [...state.messages].sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at));
      if (status) filtered = filtered.filter((m) => m.status === status);
      if (clientId) filtered = filtered.filter((m) => m.client_id === clientId);
      if (destId) filtered = filtered.filter((m) => m.deliveries.some((d) => d.destination_id === destId));
      if (category) filtered = filtered.filter((m) => m.category === category);
      if (before) {
        const idx = filtered.findIndex((m) => m.id === before);
        if (idx >= 0) filtered = filtered.slice(idx + 1);
      }

      const page = filtered.slice(0, limit);
      const next = filtered.length > limit ? page[page.length - 1].id : null;
      return sendJson(res, 200, {
        messages: page.map(sanitizeMessageSummary),
        next,
      });
    }

    const msgRetryMatch = pathname.match(/^\/api\/messages\/([^/]+)\/retry$/);
    if (msgRetryMatch && method === 'POST') {
      const msg = state.messages.find((m) => m.id === msgRetryMatch[1]);
      if (!msg) return sendError(res, 404, 'not_found', 'Mensaje no encontrado.');
      const failed = msg.deliveries.filter((d) => d.status === 'failed');
      if (failed.length === 0) {
        return sendError(res, 409, 'nothing_to_retry', 'No hay destinos fallidos para reintentar.');
      }
      msg.turn += 1;
      msg.expires_at = isoOffset(24 * 3600_000);
      for (const d of failed) {
        d.status = 'pending';
        d.attempts = 0;
        d.next_at = isoOffset(5_000);
        d.updated_at = isoOffset(0);
      }
      msg.status = 'pending';
      return sendJson(res, 202, sanitizeMessageSummary(msg));
    }

    const msgMatch = pathname.match(/^\/api\/messages\/([^/]+)$/);
    if (msgMatch && method === 'GET') {
      const msg = state.messages.find((m) => m.id === msgMatch[1]);
      if (!msg) return sendError(res, 404, 'not_found', 'Mensaje no encontrado.');
      return sendJson(res, 200, msg);
    }

    // Clúster
    if (pathname === '/api/cluster' && method === 'GET') {
      return sendJson(res, 200, {
        self: state.self,
        epoch: state.epoch,
        key_id: state.key_id,
        state: state.state,
        nodes: state.nodes,
        invites: state.invites,
        conflicts: state.conflicts,
        warnings: state.warnings,
        rotation: state.rotation,
        queue: state.queue,
        disk: state.disk,
        settings: state.settings,
      });
    }

    if (pathname === '/api/cluster/nodes' && method === 'POST') {
      const body = await readJson(req).catch(() => null);
      if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
      const selfNode = state.nodes.find((n) => n.self);
      if (!selfNode?.url) {
        return sendError(res, 409, 'public_url_required', 'Este nodo necesita dirección pública antes de invitar.');
      }
      const nodeId = String(body.id ?? '').trim();
      const nodeUrl = String(body.url ?? '').trim();
      const rejoin = Boolean(body.rejoin);
      if (!NODE_ID_RE.test(nodeId)) {
        return sendError(res, 422, 'validation', 'Nombre de nodo inválido.', 'id');
      }
      if (!validateUrl(nodeUrl)) {
        return sendError(res, 422, 'validation', 'Dirección pública inválida.', 'url');
      }
      const existing = state.nodes.find((n) => n.id === nodeId);
      if (existing && !rejoin) {
        return sendError(res, 409, 'node_exists', 'Ya existe un nodo con ese nombre. Marca readmisión si quieres volver a unirlo.');
      }
      const expiresAt = isoOffset(15 * 60_000);
      const code = randomInviteCode(selfNode.url, state.self, nodeId);
      state.invites = state.invites.filter((i) => i.node_id !== nodeId);
      state.invites.push({ node_id: nodeId, url: nodeUrl, expires_at: expiresAt });
      return sendJson(res, 201, { node_id: nodeId, url: nodeUrl, code, expires_at: expiresAt });
    }

    const nodeMatch = pathname.match(/^\/api\/cluster\/nodes\/([^/]+)$/);
    if (nodeMatch) {
      const node = state.nodes.find((n) => n.id === nodeMatch[1]);
      if (!node) return sendError(res, 404, 'not_found', 'Nodo no encontrado.');
      if (method === 'PATCH') {
        const body = await readJson(req).catch(() => null);
        if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
        if (body.url !== undefined) {
          if (body.url && !validateUrl(String(body.url))) {
            return sendError(res, 422, 'validation', 'Dirección pública inválida.', 'url');
          }
          node.url = body.url ? String(body.url).trim() : null;
          if (node.self && node.url) {
            state.warnings = state.warnings.filter((w) => w.code !== 'no_public_url');
          }
        }
        if (body.enabled !== undefined) {
          node.enabled = Boolean(body.enabled);
          if (node.self && state.state !== 'removed') {
            state.state = node.enabled ? 'ok' : 'disabled';
          }
        }
        return sendJson(res, 200, node);
      }
      if (method === 'DELETE') {
        if (node.self) {
          return sendError(res, 409, 'cannot_remove_self', 'Un nodo no puede quitarse a sí mismo.');
        }
        state.nodes = state.nodes.filter((n) => n.id !== node.id);
        state.epoch += 1;
        state.rotation = {
          epoch: state.epoch,
          pending: state.nodes.filter((n) => !n.self).map((n) => n.id),
          failed: [],
        };
        return sendJson(res, 200, { rotation: state.rotation });
      }
    }

    const invMatch = pathname.match(/^\/api\/cluster\/invites\/([^/]+)$/);
    if (invMatch && method === 'DELETE') {
      state.invites = state.invites.filter((i) => i.node_id !== invMatch[1]);
      return sendNoContent(res);
    }

    const confMatch = pathname.match(/^\/api\/cluster\/conflicts\/([^/]+)$/);
    if (confMatch && method === 'DELETE') {
      state.conflicts = state.conflicts.filter((c) => c.id !== confMatch[1]);
      return sendNoContent(res);
    }

    if (pathname === '/api/cluster/rejoin' && method === 'POST') {
      const body = await readJson(req).catch(() => null);
      if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
      if (!String(body.invite ?? '').startsWith('hm1_')) {
        return sendError(res, 422, 'invalid_invite', 'El código de invitación debe empezar por hm1_.', 'invite');
      }
      state.warnings = state.warnings.filter(
        (w) => w.code !== 'rejoin_required' && w.code !== 'node_unauthorized'
      );
      state.rotation = null;
      return sendJson(res, 200, {
        node_id: state.self,
        nodes: state.nodes.map((n) => n.id),
      });
    }

    if (pathname === '/api/cluster/settings' && method === 'PUT') {
      const body = await readJson(req).catch(() => null);
      if (!body) return sendError(res, 400, 'invalid_json', 'JSON inválido.');
      const days = Number(body.history_days);
      if (!Number.isInteger(days) || days < 1 || days > 365) {
        return sendError(res, 422, 'validation', 'Debe estar entre 1 y 365 días.', 'history_days');
      }
      state.settings.history_days = days;
      return sendJson(res, 200, { history_days: days });
    }

    return sendError(res, 404, 'not_found', 'Ruta de API no encontrada.');
  }

  function serveStatic(req, res, urlObj) {
    if (!fs.existsSync(distDir)) {
      res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Mock de HeraldMesh activo. Ejecuta npm run build en web/ para servir el panel compilado.');
      return;
    }

    const reqPath = decodeURIComponent(urlObj.pathname);
    let filePath = path.resolve(distDir, `.${reqPath}`);
    if (!filePath.startsWith(distDir)) {
      res.writeHead(403);
      res.end('Forbidden');
      return;
    }

    if (!fs.existsSync(filePath) || fs.statSync(filePath).isDirectory()) {
      filePath = path.join(distDir, 'index.html');
    }

    const ext = path.extname(filePath).toLowerCase();
    const contentType = MIME_TYPES[ext] ?? 'application/octet-stream';
    res.writeHead(200, {
      'Content-Type': contentType,
      'Content-Security-Policy': "default-src 'self'",
      'X-Content-Type-Options': 'nosniff',
      'X-Frame-Options': 'DENY',
      'Referrer-Policy': 'no-referrer',
    });
    fs.createReadStream(filePath).pipe(res);
  }

  const server = http.createServer(async (req, res) => {
    const urlObj = new URL(req.url ?? '/', `http://${req.headers.host ?? '127.0.0.1'}`);
    try {
      if (urlObj.pathname === '/api' || urlObj.pathname.startsWith('/api/')) {
        await handleApi(req, res, urlObj);
      } else {
        serveStatic(req, res, urlObj);
      }
    } catch (err) {
      console.error(err);
      if (!res.headersSent) {
        sendError(res, 500, 'internal', 'Error interno en el servidor mock.');
      }
    }
  });

  return { server, state };
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  const args = process.argv.slice(2);
  const unconfigured = args.includes('--unconfigured') || process.env.MOCK_UNCONFIGURED === '1';
  const autoLogin = args.includes('--auto-login') || process.env.MOCK_AUTO_LOGIN === '1';
  const port = Number(process.env.MOCK_PORT ?? process.env.PORT ?? 18081);
  const host = process.env.MOCK_HOST ?? '127.0.0.1';

  const { server, state } = createMockServer({ unconfigured, autoLogin });
  server.listen(port, host, () => {
    console.log(`Mock de HeraldMesh escuchando en http://${host}:${port}`);
    if (unconfigured) {
      console.log(`Modo: sin configurar. Código inicial: ${state.setupCode}`);
    } else {
      console.log(`Modo: configurado. Usuario: ${state.admin.username} / Contraseña: ${state.admin.password}`);
      if (autoLogin) {
        console.log('Sesión automática activada (--auto-login).');
      }
    }
  });
}
