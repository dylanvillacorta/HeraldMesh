import test from 'node:test';
import assert from 'node:assert/strict';
import { ApiError, createApiClient } from '../src/lib/api.js';

function jsonResponse(status, body, headers = {}) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json', ...headers },
  });
}

test('api: 401 en ruta protegida dispara onUnauthorized', async () => {
  let unauthorizedCalls = 0;
  const api = createApiClient({
    fetchImpl: async () =>
      jsonResponse(401, {
        error: { code: 'unauthorized', message: 'Sin sesión.', field: null },
      }),
    onUnauthorized: () => {
      unauthorizedCalls += 1;
    },
  });

  await assert.rejects(
    () => api.get('/api/clients'),
    (err) => err instanceof ApiError && err.status === 401 && err.code === 'unauthorized'
  );
  assert.equal(unauthorizedCalls, 1);
});

test('api: 401 en /api/login no dispara onUnauthorized', async () => {
  let unauthorizedCalls = 0;
  const api = createApiClient({
    fetchImpl: async () =>
      jsonResponse(401, {
        error: { code: 'invalid_credentials', message: 'Credenciales incorrectas.', field: null },
      }),
    onUnauthorized: () => {
      unauthorizedCalls += 1;
    },
  });

  await assert.rejects(
    () => api.post('/api/login', { username: 'a', password: 'b' }),
    (err) => err instanceof ApiError && err.status === 401 && err.code === 'invalid_credentials'
  );
  assert.equal(unauthorizedCalls, 0);
});

test('api: propaga field en error 422 de validación', async () => {
  const api = createApiClient({
    fetchImpl: async () =>
      jsonResponse(422, {
        error: { code: 'validation', message: 'Dirección inválida.', field: 'url' },
      }),
  });

  await assert.rejects(
    () => api.post('/api/cluster/nodes', { id: 'n2', url: 'http://mal.com' }),
    (err) => err instanceof ApiError && err.status === 422 && err.field === 'url'
  );
});

test('api: trata error de red y avisa a onNetworkError', async () => {
  let netErrors = 0;
  let recovered = 0;
  let shouldFail = true;

  const api = createApiClient({
    fetchImpl: async () => {
      if (shouldFail) throw new TypeError('fetch failed');
      return jsonResponse(200, { ok: true });
    },
    onNetworkError: () => {
      netErrors += 1;
    },
    onNetworkRecovered: () => {
      recovered += 1;
    },
  });

  await assert.rejects(
    () => api.get('/api/cluster'),
    (err) => err instanceof ApiError && err.isNetworkError === true && err.status === 0
  );
  assert.equal(netErrors, 1);

  shouldFail = false;
  const res = await api.get('/api/cluster');
  assert.deepEqual(res, { ok: true });
  assert.equal(recovered, 1);
});

test('api: 409 not_configured dispara onNotConfigured', async () => {
  let calls = 0;
  const api = createApiClient({
    fetchImpl: async () =>
      jsonResponse(409, {
        error: { code: 'not_configured', message: 'Sin configurar.', field: null },
      }),
    onNotConfigured: () => {
      calls += 1;
    },
  });

  await assert.rejects(() => api.get('/api/messages'));
  assert.equal(calls, 1);
});

test('api: lee Retry-After en 429 y maneja 204', async () => {
  const api = createApiClient({
    fetchImpl: async (url) => {
      if (url === '/api/login') {
        return jsonResponse(429, { error: { code: 'rate_limited', message: 'Espera.', field: null } }, { 'retry-after': '42' });
      }
      return new Response(null, { status: 204 });
    },
  });

  await assert.rejects(
    () => api.post('/api/login', {}),
    (err) => err instanceof ApiError && err.status === 429 && err.retryAfter === 42
  );
  assert.equal(await api.post('/api/logout'), null);
});
