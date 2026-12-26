import test from 'node:test';
import assert from 'node:assert/strict';
import { createMockServer } from '../mock/server.mjs';

async function start(options = {}) {
  const { server, state } = createMockServer(options);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const addr = server.address();
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  return {
    baseUrl,
    state,
    close: () => new Promise((resolve) => server.close(resolve)),
  };
}

test('mock: flujo sin configurar hasta crear clúster', async () => {
  const srv = await start({ unconfigured: true });
  try {
    const setupRes = await fetch(`${srv.baseUrl}/api/setup`);
    assert.equal(setupRes.status, 200);
    assert.deepEqual(await setupRes.json(), { configured: false });

    const protectedRes = await fetch(`${srv.baseUrl}/api/clients`);
    assert.equal(protectedRes.status, 409);
    const errBody = await protectedRes.json();
    assert.equal(errBody.error.code, 'not_configured');

    const badCode = await fetch(`${srv.baseUrl}/api/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ code: 'MALO-0000', mode: 'create' }),
    });
    assert.equal(badCode.status, 401);
    assert.equal((await badCode.json()).error.field, 'code');

    const okCreate = await fetch(`${srv.baseUrl}/api/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        code: srv.state.setupCode,
        mode: 'create',
        username: 'dylan',
        password: 'clave-super-segura-123',
        node_id: 'n1',
        url: 'https://n1.ejemplo.com',
      }),
    });
    assert.equal(okCreate.status, 201);
    const created = await okCreate.json();
    assert.equal(created.node_id, 'n1');
    assert.ok(created.key_file.name.endsWith('.key'));
    assert.ok(okCreate.headers.get('set-cookie')?.includes('hm_session='));
  } finally {
    await srv.close();
  }
});

test('mock: cumple contratos de clientes, destinos, rutas, mensajes y clúster', async () => {
  const srv = await start({ unconfigured: false });
  try {
    const unauth = await fetch(`${srv.baseUrl}/api/messages`);
    assert.equal(unauth.status, 401);

    const loginRes = await fetch(`${srv.baseUrl}/api/login`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        username: srv.state.admin.username,
        password: srv.state.admin.password,
      }),
    });
    assert.equal(loginRes.status, 200);
    const cookie = loginRes.headers.get('set-cookie').split(';')[0];
    const authHeaders = { cookie, 'content-type': 'application/json' };

    const clientsRes = await fetch(`${srv.baseUrl}/api/clients`, { headers: authHeaders });
    assert.equal(clientsRes.status, 200);
    const clientsBody = await clientsRes.json();
    assert.ok(Array.isArray(clientsBody.clients) && clientsBody.clients.length >= 2);

    const createToken = await fetch(
      `${srv.baseUrl}/api/clients/${clientsBody.clients[0].id}/tokens`,
      { method: 'POST', headers: authHeaders, body: JSON.stringify({ rate_limit: 90 }) }
    );
    assert.equal(createToken.status, 201);
    const tokenBody = await createToken.json();
    assert.ok(tokenBody.secret.startsWith('nt_'));
    assert.equal(tokenBody.token.prefix, tokenBody.secret.slice(0, 7));

    const destsRes = await fetch(`${srv.baseUrl}/api/destinations`, { headers: authHeaders });
    const destsBody = await destsRes.json();
    assert.ok(destsBody.destinations.length >= 2);

    const testRes = await fetch(
      `${srv.baseUrl}/api/destinations/${destsBody.destinations[0].id}/test`,
      { method: 'POST', headers: authHeaders }
    );
    assert.equal(testRes.status, 200);
    assert.equal((await testRes.json()).ok, true);

    const routesRes = await fetch(`${srv.baseUrl}/api/routes`, { headers: authHeaders });
    assert.equal(routesRes.status, 200);

    const msgsRes = await fetch(`${srv.baseUrl}/api/messages?limit=5`, { headers: authHeaders });
    const msgsBody = await msgsRes.json();
    assert.equal(msgsBody.messages.length, 5);
    assert.ok(msgsBody.next);
    assert.equal(msgsBody.messages[0].message, undefined);

    const failedMsg = msgsBody.messages.find((m) => m.status === 'failed');
    assert.ok(failedMsg);
    const detailRes = await fetch(`${srv.baseUrl}/api/messages/${failedMsg.id}`, {
      headers: authHeaders,
    });
    assert.equal(detailRes.status, 200);
    assert.ok(typeof (await detailRes.json()).message === 'string');

    const retryRes = await fetch(`${srv.baseUrl}/api/messages/${failedMsg.id}/retry`, {
      method: 'POST',
      headers: authHeaders,
    });
    assert.equal(retryRes.status, 202);

    const clusterRes = await fetch(`${srv.baseUrl}/api/cluster`, { headers: authHeaders });
    const clusterBody = await clusterRes.json();
    assert.equal(clusterBody.self, 'n1');
    assert.ok(Array.isArray(clusterBody.nodes));
    assert.ok(Array.isArray(clusterBody.warnings));
    assert.ok(Array.isArray(clusterBody.conflicts));

    const settingsRes = await fetch(`${srv.baseUrl}/api/cluster/settings`, {
      method: 'PUT',
      headers: authHeaders,
      body: JSON.stringify({ history_days: 45 }),
    });
    assert.equal(settingsRes.status, 200);
    assert.equal((await settingsRes.json()).history_days, 45);
  } finally {
    await srv.close();
  }
});
