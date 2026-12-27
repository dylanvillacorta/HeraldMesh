import test from "node:test";
import assert from "node:assert/strict";
import worker from "../src/index.js";

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function makeRequest({
  url = "https://notifier.tudominio.com/notify",
  method = "POST",
  headers = { Authorization: "Bearer nt_test" },
  body = JSON.stringify({ title: "Alerta", message: "Prueba" }),
} = {}) {
  const init = { method, headers };
  if (method !== "GET" && method !== "HEAD") {
    init.body = body;
  }
  return new Request(url, init);
}

function withStubs(t, fetchImpl, randomValue = 0) {
  const origFetch = globalThis.fetch;
  const origRandom = Math.random;
  globalThis.fetch = fetchImpl;
  Math.random = () => randomValue;
  t.after(() => {
    globalThis.fetch = origFetch;
    Math.random = origRandom;
  });
}

test("rechaza método o ruta equivocados con 404 sin llamar a nodos", async (t) => {
  let calls = 0;
  withStubs(t, async () => {
    calls++;
    return new Response("ok", { status: 200 });
  });

  const cases = [
    { method: "GET", url: "https://notifier.tudominio.com/notify" },
    { method: "PUT", url: "https://notifier.tudominio.com/notify" },
    { method: "POST", url: "https://notifier.tudominio.com/" },
    { method: "POST", url: "https://notifier.tudominio.com/sync" },
    { method: "GET", url: "https://notifier.tudominio.com/health" },
    { method: "POST", url: "https://notifier.tudominio.com/api/setup" },
    { method: "POST", url: "https://notifier.tudominio.com/notify/extra" },
  ];

  for (const c of cases) {
    const res = await worker.fetch(makeRequest(c));
    assert.equal(res.status, 404, `${c.method} ${c.url}`);
  }
  assert.equal(calls, 0);
});

test("si el primer nodo está caído, reintenta en el segundo y devuelve 200", async (t) => {
  const seen = [];
  withStubs(t, async (url, init) => {
    seen.push({ url, headers: init.headers });
    if (seen.length === 1) {
      throw new TypeError("connection refused");
    }
    return new Response(JSON.stringify({ status: "sent" }), { status: 200 });
  }, 0);

  const res = await worker.fetch(makeRequest({
    headers: { Authorization: "Bearer nt_abc", "Idempotency-Key": "clave-1" },
  }));
  assert.equal(res.status, 200);
  assert.equal(seen.length, 2);
  assert.notEqual(seen[0].url, seen[1].url);
  assert.equal(seen[0].headers["Idempotency-Key"], "clave-1");
  assert.equal(seen[1].headers["Idempotency-Key"], "clave-1");
  assert.equal(seen[0].headers["Authorization"], "Bearer nt_abc");
  assert.equal(seen[1].headers["Authorization"], "Bearer nt_abc");
});

test("si todos los nodos están caídos, devuelve 503", async (t) => {
  let calls = 0;
  withStubs(t, async () => {
    calls++;
    throw new Error("timeout");
  }, 0);

  const res = await worker.fetch(makeRequest());
  assert.equal(res.status, 503);
  assert.equal(calls, 2);
});

test("si el primer nodo responde 503, reintenta en el segundo", async (t) => {
  const seen = [];
  let cancelled = false;
  withStubs(t, async (url, init) => {
    seen.push({ url, body: new TextDecoder().decode(init.body) });
    if (seen.length === 1) {
      const stream = new ReadableStream({
        cancel() {
          cancelled = true;
        },
      });
      return new Response(stream, { status: 503 });
    }
    return new Response(JSON.stringify({ status: "accepted" }), { status: 202 });
  }, 0);

  const payload = JSON.stringify({ message: "hola" });
  const res = await worker.fetch(makeRequest({ body: payload }));
  assert.equal(res.status, 202);
  assert.equal(seen.length, 2);
  assert.equal(seen[0].body, payload);
  assert.equal(seen[1].body, payload);
  assert.equal(cancelled, true);
});

test("si todos los nodos responden 503, devuelve 503", async (t) => {
  let calls = 0;
  withStubs(t, async () => {
    calls++;
    return new Response(JSON.stringify({ error: "unavailable" }), { status: 503 });
  }, 0);

  const res = await worker.fetch(makeRequest());
  assert.equal(res.status, 503);
  assert.equal(calls, 2);
});

test("401 en un nodo y éxito en otro devuelve el éxito del segundo", async (t) => {
  const seen = [];
  withStubs(t, async (url) => {
    seen.push(url);
    if (seen.length === 1) {
      return new Response(JSON.stringify({ error: "unauthorized" }), { status: 401 });
    }
    return new Response(JSON.stringify({ status: "sent" }), { status: 200 });
  }, 0);

  const res = await worker.fetch(makeRequest());
  assert.equal(res.status, 200);
  assert.equal(seen.length, 2);
  assert.notEqual(seen[0], seen[1]);
});

test("401 en todos los nodos devuelve 401", async (t) => {
  let calls = 0;
  withStubs(t, async () => {
    calls++;
    return new Response(JSON.stringify({ error: "unauthorized" }), { status: 401 });
  }, 0);

  const res = await worker.fetch(makeRequest());
  assert.equal(res.status, 401);
  assert.equal(calls, 2);
});

test("401 en un nodo y nodo caído en el otro devuelve 401", async (t) => {
  let calls = 0;
  withStubs(t, async () => {
    calls++;
    if (calls === 1) {
      return new Response(null, { status: 401 });
    }
    throw new Error("network down");
  }, 0);

  const res = await worker.fetch(makeRequest());
  assert.equal(res.status, 401);
  assert.equal(calls, 2);
});

test("429 se devuelve inmediatamente conservando Retry-After sin reintentar otro nodo", async (t) => {
  let calls = 0;
  withStubs(t, async () => {
    calls++;
    return new Response(JSON.stringify({ error: "rate_limited" }), {
      status: 429,
      headers: { "Retry-After": "12", "Content-Type": "application/json" },
    });
  }, 0);

  const res = await worker.fetch(makeRequest());
  assert.equal(res.status, 429);
  assert.equal(res.headers.get("Retry-After"), "12");
  assert.equal(calls, 1);
});

test("genera Idempotency-Key UUID cuando falta y usa la misma clave en ambos intentos", async (t) => {
  const keys = [];
  withStubs(t, async (_url, init) => {
    keys.push(init.headers["Idempotency-Key"]);
    if (keys.length === 1) {
      return new Response(null, { status: 503 });
    }
    return new Response(JSON.stringify({ status: "sent" }), { status: 200 });
  }, 0.99);

  const res = await worker.fetch(makeRequest({
    headers: { Authorization: "Bearer nt_xyz" },
  }));
  assert.equal(res.status, 200);
  assert.equal(keys.length, 2);
  assert.match(keys[0], UUID_RE);
  assert.equal(keys[0], keys[1]);
});

test("si falta Authorization envía cadena vacía", async (t) => {
  let authHeader = null;
  withStubs(t, async (_url, init) => {
    authHeader = init.headers["Authorization"];
    return new Response(null, { status: 401 });
  }, 0);

  const res = await worker.fetch(makeRequest({ headers: {} }));
  assert.equal(res.status, 401);
  assert.equal(authHeader, "");
});

test("reintenta en el siguiente nodo ante 500, 502 y 504 y cancela el cuerpo", async (t) => {
  for (const code of [500, 502, 504]) {
    const seen = [];
    let cancelled = false;
    withStubs(t, async (url) => {
      seen.push(url);
      if (seen.length === 1) {
        const stream = new ReadableStream({
          cancel() {
            cancelled = true;
          },
        });
        return new Response(stream, { status: code });
      }
      return new Response(JSON.stringify({ status: "sent" }), { status: 200 });
    }, 0);

    const res = await worker.fetch(makeRequest());
    assert.equal(res.status, 200, `status ${code}`);
    assert.equal(seen.length, 2, `reintento para ${code}`);
    assert.equal(cancelled, true, `body cancelado para ${code}`);
  }
});

test("401 cancela el cuerpo de la respuesta antes de probar el siguiente nodo", async (t) => {
  let calls = 0;
  let cancelled = false;
  withStubs(t, async () => {
    calls++;
    if (calls === 1) {
      const stream = new ReadableStream({
        cancel() {
          cancelled = true;
        },
      });
      return new Response(stream, { status: 401 });
    }
    return new Response(JSON.stringify({ status: "sent" }), { status: 200 });
  }, 0);

  const res = await worker.fetch(makeRequest());
  assert.equal(res.status, 200);
  assert.equal(calls, 2);
  assert.equal(cancelled, true);
});

test("devuelve sin reintentar otros códigos menores a 500 distintos de 401 (400 y 422)", async (t) => {
  for (const code of [400, 422]) {
    let calls = 0;
    withStubs(t, async () => {
      calls++;
      return new Response(JSON.stringify({ error: "client_error" }), { status: code });
    }, 0);

    const res = await worker.fetch(makeRequest());
    assert.equal(res.status, code);
    assert.equal(calls, 1, `no debe reintentar para ${code}`);
  }
});

test("envía método POST, Content-Type JSON y señal de timeout al nodo", async (t) => {
  let captured = null;
  withStubs(t, async (url, init) => {
    captured = { url, init };
    return new Response(JSON.stringify({ status: "sent" }), { status: 200 });
  }, 0);

  const res = await worker.fetch(makeRequest({
    headers: { Authorization: "Bearer nt_sig", "Content-Type": "text/plain" },
  }));
  assert.equal(res.status, 200);
  assert.equal(captured.init.method, "POST");
  assert.equal(captured.init.headers["Content-Type"], "application/json");
  assert.ok(captured.init.signal instanceof AbortSignal);
  assert.equal(captured.init.signal.aborted, false);
});

test("la observabilidad está activada sin registrar cabeceras", async () => {
  const { readFile } = await import("node:fs/promises");
  const text = await readFile(new URL("../wrangler.jsonc", import.meta.url), "utf8");
  const config = JSON.parse(text.replace(/^\s*\/\/.*$/gm, ""));
  assert.equal(config.observability.enabled, true);
  assert.equal(config.observability.logs.invocation_logs, false);
  assert.equal(config.workers_dev, false);
  assert.equal(config.preview_urls, false);
  assert.equal(config.routes[0].custom_domain, true);
});
